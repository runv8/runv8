package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/criruntime"
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/launchsvc"
	"github.com/runv8/runv8/internal/manager"
	"github.com/runv8/runv8/internal/podcgroup"
	"github.com/runv8/runv8/internal/supervisor"
	"github.com/runv8/runv8/internal/timing"
	"golang.org/x/sys/unix"
)

const (
	defaultRuntimeDir = "/run/runv8"
	// The defaults of the values a config file sets: the memory of a shared Host,
	// what a Host takes besides its containers' heaps, the heap of a container and
	// the RSS of a Host at which no further container is admitted.
	defaultHostMemoryMaxBytes         = uint64(16 << 30)
	defaultHostOverheadBytes          = uint64(128 << 20)
	defaultContainerHeapBytes         = uint64(64 << 20)
	defaultRSSAdmissionThresholdBytes = uint64(5 << 30)
	// The limits of one Workers call.
	defaultFetchResponseBodyBytes  = uint64(8 << 20)
	defaultFetchRequestsPerCall    = uint64(50)
	defaultFetchConcurrentRequests = uint64(6)
	defaultMaxTimers               = uint64(10000)
	// File bindings and their rejection messages.
	defaultBindingFileBytes           = uint64(1 << 20)
	defaultBindingNameBytes           = uint64(128)
	defaultBindingKeyBytes            = uint64(1024)
	defaultBindingVolumeBytes         = uint64(unix.NAME_MAX)
	defaultBindingConcurrentReads     = uint64(4)
	defaultBindingCopyChunkBytes      = uint64(32 << 10)
	defaultBindingReadOverhead        = uint64(4 << 10)
	defaultBindingReadRetries         = uint64(1)
	defaultBindingDiagnosticNameBytes = uint64(160)
	// Concurrent activations per Gateway listener.
	defaultMaxActivations = 32
	// Where the kubelet keeps the Pods' volumes (its --root-dir).
	defaultKubeletRoot = "/var/lib/kubelet"
	maxPolicyBytes     = 64 << 10
)

type managerOptions struct {
	gateway bool
	// dedicated (--dedicated): this Manager takes only the Pods of the
	// dedicated handler (api.DedicatedRuntimeHandler), each on a Host of its
	// own in its Pod's cgroup, and serves them from a runtime directory of its own.
	dedicated          bool
	runtimeDir         string
	managerSocket      string
	supervisorCgroup   string
	supervisorCgroupFD int
	cgroupDriver       string
	cgroupRoot         string
	policyFile         string
	hostExecutable     string
	hostUser           *hostpool.HostUser
	// dedicatedHostUser is whether this Manager takes dedicated Pods, whose
	// Hosts run as dynamic users (--dedicated-host-user=dynamic); hostUser is
	// only the shared Hosts'. Without the option it takes none.
	dedicatedHostUser hostpool.DedicatedUser
	// dedicatedHostIDs says that --dedicated-host-user gave UID:GID, which
	// turns dedicated Pods on as dynamic does and names no user.
	dedicatedHostIDs bool
	// bundleRoots are trusted roots of startup bundles besides the runtime
	// directory (--bundle-roots, comma-separated), such as CRI-O's storage.
	bundleRoots []string
	// stdioRoots are trusted roots of the stdio FIFOs a container runtime
	// creates (--stdio-roots, comma-separated), such as CRI-O's runtime root.
	stdioRoots  []string
	rootfsRoots []string
	// placementDir is the directory of a Gateway's placement Manager
	// (RUNV8_GATEWAY_PLACEMENT_DIR, checked), "" for another Manager.
	placementDir string
	// crioExitsDir is CRI-O's exits directory (--crio-exits-dir), "" elsewhere.
	crioExitsDir string
	// keptNames are the names, besides the Manager's own, that a start keeps
	// in the runtime directory for what the container runtime needs.
	keptNames             []string
	deadDeleteTimeout     time.Duration
	abandonedSandboxAfter time.Duration
	hostStartupBudget     time.Duration
	workerCount           uint16
	managerReady          bool
	placement             bool
	gatewayScope          string
	// debug, logPath and logFormat are the log options: --debug,
	// --log=<path>, --log-format=json.
	debug   bool
	logPath string
	// configFile is --config-file, "" without it.
	configFile string
	// configContent is the content of the config file, or of its copy, that the
	// values in force were judged from. settleSettings puts it in.
	configContent []byte
	// hostMemoryArg is --host-memory-max-bytes as written, nil without it.
	hostMemoryArg *uint64
	// The values a config file sets. applySettings puts in the ones in force;
	// before it they are the defaults.
	hostMemoryMaxBytes         uint64
	hostOverheadBytes          uint64
	containerHeapBytes         uint64
	rssAdmissionThresholdBytes uint64
	fetchResponseBodyBytes     uint64
	fetchRequestsPerCall       uint64
	fetchConcurrentRequests    uint64
	maxTimers                  uint64
	managerResponseBytes       uint64
	maxLaunchConnections       uint64
	maxActivations             uint64
	kubeletRoot                string
	times                      timing.Times

	bindingFileBytes           uint64
	bindingNameBytes           uint64
	bindingKeyBytes            uint64
	bindingVolumeBytes         uint64
	bindingConcurrentReads     uint64
	bindingCopyChunkBytes      uint64
	bindingReadOverhead        uint64
	bindingReadRetries         uint64
	bindingDiagnosticNameBytes uint64
	// The effective copy buffer and road request size are derived in settleSettings.
	bindingEffectiveCopyChunkBytes int
	bindingRoadRequestBytes        int
}

// errNoLongerSupported marks an option or policy value the Manager refuses
// because the mode it selected was removed.
var errNoLongerSupported = errors.New("is no longer supported")

// errRuntimeDirTooLong marks a --runtime-dir under which the task service
// socket of a sandbox with a 64-character ID does not fit; the start failure
// then gives maxRuntimeDirBytes as the limit.
var errRuntimeDirTooLong = errors.New("too long for the task service socket of a 64-character ID")

// errReservedName marks a configured path at a name that is written over.
var errReservedName = errors.New("a name runv8 itself uses")

// errDynamicHostUser refuses a --host-user whose UID or GID systemd may also
// give to a unit with a dynamic user: the two processes could then signal each
// other.
var errDynamicHostUser = errors.New("a shared Host takes an ID of its own")

// errPlacementHostMemory refuses a placement Manager a --host-memory-max-bytes
// other than the default.
var errPlacementHostMemory = errors.New("a placement Manager takes only the default: it starts no Host and hands a Gateway no Host memory")

// parseHostMemory reads the value of --host-memory-max-bytes. It refuses a
// placement Manager any but the default: that is about the argument alone, not
// what a config file says.
func parseHostMemory(value string, placement bool) (uint64, error) {
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, &managerOptionError{option: "--host-memory-max-bytes", cause: fmt.Errorf("--host-memory-max-bytes must be a number of bytes: %w: %w", manager.ErrInvalidConfig, err)}
	}
	// Judged on the number as written, before it is cut to whole pages.
	if placement && parsed != defaultHostMemoryMaxBytes {
		return 0, &managerOptionError{option: "--host-memory-max-bytes", cause: fmt.Errorf("--host-memory-max-bytes: %w", errPlacementHostMemory)}
	}
	return parsed, nil
}

// defaultManagerOptions are the options of a command line that says nothing.
func defaultManagerOptions() managerOptions {
	return managerOptions{
		runtimeDir:                 defaultRuntimeDir,
		cgroupDriver:               "systemd",
		gatewayScope:               "node",
		cgroupRoot:                 "kubepods.slice",
		hostMemoryMaxBytes:         defaultHostMemoryMaxBytes,
		hostOverheadBytes:          defaultHostOverheadBytes,
		containerHeapBytes:         defaultContainerHeapBytes,
		rssAdmissionThresholdBytes: defaultRSSAdmissionThresholdBytes,
		fetchResponseBodyBytes:     defaultFetchResponseBodyBytes,
		fetchRequestsPerCall:       defaultFetchRequestsPerCall,
		fetchConcurrentRequests:    defaultFetchConcurrentRequests,
		maxTimers:                  defaultMaxTimers,
		bindingFileBytes:           defaultBindingFileBytes,
		bindingNameBytes:           defaultBindingNameBytes,
		bindingKeyBytes:            defaultBindingKeyBytes,
		bindingVolumeBytes:         defaultBindingVolumeBytes,
		bindingConcurrentReads:     defaultBindingConcurrentReads,
		bindingCopyChunkBytes:      defaultBindingCopyChunkBytes,
		bindingReadOverhead:        defaultBindingReadOverhead,
		bindingReadRetries:         defaultBindingReadRetries,
		bindingDiagnosticNameBytes: defaultBindingDiagnosticNameBytes,
		managerResponseBytes:       uint64(manager.DefaultManagerResponseBytes),
		maxLaunchConnections:       launchsvc.DefaultMaxLaunchConnections,
		maxActivations:             defaultMaxActivations,
		kubeletRoot:                defaultKubeletRoot,
		times:                      timing.Default(),
		workerCount:                defaultWorkerCount(),
		deadDeleteTimeout:          4 * time.Second,
		abandonedSandboxAfter:      time.Hour,
		hostStartupBudget:          supervisor.MaxStartupTimeout,
	}
}

// maxRuntimeDirBytes is the longest --runtime-dir under which the task service
// socket of a sandbox whose ID has 64 characters fits in a socket address. The
// runtimes runv8 supports, containerd and CRI-O, make sandbox IDs of that
// length, so under a longer directory not one sandbox could be created: the
// start is refused.
var maxRuntimeDirBytes = api.TaskServiceSocketPathMaxBytes - len(api.TaskServiceSocketPath("/", strings.Repeat("a", 64)))

// The caller retains the parser error. Startup diagnostics encode only the
// option, through the diagnostic schema's closed vocabulary.
type managerOptionError struct {
	option string
	cause  error
}

func (e *managerOptionError) Error() string { return e.cause.Error() }
func (e *managerOptionError) Unwrap() error { return e.cause }

func refusedManagerOption(option string, cause error) (managerOptions, error) {
	return managerOptions{}, &managerOptionError{option: option, cause: cause}
}

func parseArgs(args []string) (managerOptions, error) {
	options := defaultManagerOptions()
	values := make(map[string]string)
	seen := make(map[string]bool)
	for index := 0; index < len(args); index++ {
		arg := args[index]
		if arg == "--placement" {
			if seen[arg] {
				return refusedManagerOption(arg, errors.New("duplicate --placement"))
			}
			seen[arg] = true
			options.placement = true
			continue
		}
		if strings.HasPrefix(arg, "--placement=") {
			return refusedManagerOption("--placement", errors.New("--placement takes no value"))
		}
		if arg == "--gateway" {
			if seen[arg] {
				return refusedManagerOption(arg, errors.New("duplicate --gateway"))
			}
			seen[arg] = true
			options.gateway = true
			continue
		}
		if strings.HasPrefix(arg, "--gateway=") {
			return refusedManagerOption("--gateway", errors.New("--gateway takes no value"))
		}
		if arg == "--dedicated" {
			if seen[arg] {
				return refusedManagerOption(arg, errors.New("duplicate --dedicated"))
			}
			seen[arg] = true
			options.dedicated = true
			continue
		}
		if strings.HasPrefix(arg, "--dedicated=") {
			return refusedManagerOption("--dedicated", errors.New("--dedicated takes no value"))
		}
		if arg == "--recover-only" {
			return refusedManagerOption("--recover-only", fmt.Errorf("--recover-only %w", errNoLongerSupported))
		}
		if arg == "--debug" {
			if seen[arg] {
				return refusedManagerOption("--debug", errors.New("duplicate --debug"))
			}
			seen[arg] = true
			options.debug = true
			continue
		}
		if strings.HasPrefix(arg, "--debug=") {
			return refusedManagerOption("--debug", errors.New("--debug takes no value"))
		}
		if arg == "--manager-ready-fd=3" {
			if seen["--manager-ready-fd"] {
				return refusedManagerOption("--manager-ready-fd", errors.New("duplicate --manager-ready-fd"))
			}
			seen["--manager-ready-fd"] = true
			options.managerReady = true
			continue
		}
		if strings.HasPrefix(arg, "--manager-ready-fd") {
			name, _, _ := strings.Cut(arg, "=")
			return refusedManagerOption(name, errors.New("manager readiness is opt-in and only accepts --manager-ready-fd=3"))
		}
		if !strings.HasPrefix(arg, "--") {
			return refusedManagerOption("invalid", fmt.Errorf("unexpected positional argument %q", arg))
		}
		name, value, hasValue := strings.Cut(strings.TrimPrefix(arg, "--"), "=")
		if !hasValue {
			name = strings.TrimPrefix(arg, "--")
			if index+1 >= len(args) || strings.HasPrefix(args[index+1], "--") {
				return refusedManagerOption("--"+name, fmt.Errorf("missing value for --%s", name))
			}
			index++
			value = args[index]
		}
		flag := "--" + name
		if seen[flag] {
			return refusedManagerOption(flag, fmt.Errorf("duplicate %s", flag))
		}
		seen[flag] = true
		if value == "" && name == "crio-exits-dir" {
			continue // what the units pass where the runtime is not CRI-O
		}
		if value == "" || strings.IndexByte(value, 0) >= 0 {
			return refusedManagerOption(flag, fmt.Errorf("invalid empty or NUL value for %s", flag))
		}
		values[name] = value
	}
	if options.placement && options.gateway {
		return refusedManagerOption("--placement", errors.New("--placement and --gateway cannot be used together"))
	}
	if options.dedicated && (options.placement || options.gateway) {
		return refusedManagerOption("--dedicated", errors.New("--dedicated cannot be used with --placement or --gateway"))
	}
	if value, ok := values["supervisor-cgroup-fd"]; ok {
		fd, err := strconv.ParseUint(value, 10, 31) // Linux file descriptors are non-negative C ints.
		if err != nil || fd <= uint64(os.Stderr.Fd()) {
			return refusedManagerOption("--supervisor-cgroup-fd", errors.New("--supervisor-cgroup-fd must name an inherited directory descriptor beyond standard error"))
		}
		if options.placement || options.gateway {
			return refusedManagerOption("--supervisor-cgroup-fd", errors.New("--supervisor-cgroup-fd is only for single and dedicated Managers"))
		}
		options.supervisorCgroupFD = int(fd)
	}
	if _, ok := values["policy-file"]; ok && options.gateway {
		// A Gateway decides nothing: the placement Manager hands it the group of each Pod.
		return refusedManagerOption("--policy-file", errors.New("a Gateway reads no policy"))
	}
	if _, ok := values["config-file"]; ok && options.gateway {
		// What a Gateway runs with is what its placement Manager has judged.
		return refusedManagerOption("--config-file", errors.New("a Gateway reads no config file: it reads the copy that its placement Manager publishes"))
	}
	if options.dedicated && values["dedicated-host-user"] == "" {
		return refusedManagerOption("--dedicated-host-user", errors.New("--dedicated requires --dedicated-host-user"))
	}
	if value, ok := values["gateway-scope"]; ok {
		if !options.placement || (value != "node" && value != "group") {
			return refusedManagerOption("--gateway-scope", errors.New("gateway scope requires placement and must be node or group"))
		}
		options.gatewayScope = value
	}
	for name, target := range map[string]*string{
		"runtime-dir":               &options.runtimeDir,
		"manager-socket":            &options.managerSocket,
		"supervisor-cgroup-subtree": &options.supervisorCgroup,
		"cgroup-driver":             &options.cgroupDriver,
		"cgroup-root":               &options.cgroupRoot,
		"policy-file":               &options.policyFile,
		"host-executable":           &options.hostExecutable,
	} {
		if value, ok := values[name]; ok {
			*target = value
		}
	}
	if value, ok := values["host-memory-max-bytes"]; ok {
		parsed, err := parseHostMemory(value, options.placement)
		if err != nil {
			return managerOptions{}, err
		}
		options.hostMemoryArg = &parsed
	}
	if value, ok := values["config-file"]; ok {
		if !validManagerOptionPath(value) {
			return refusedManagerOption("--config-file", errors.New("--config-file must be a clean absolute path"))
		}
		options.configFile = value
	}
	if value, ok := values["host-user"]; ok {
		parsed, err := parseHostUser(value)
		if err != nil {
			return refusedManagerOption("--host-user", errors.New("--host-user must be UID:GID with positive decimal IDs"))
		}
		options.hostUser = parsed
	}
	if value, ok := values["dedicated-host-user"]; ok {
		if value != "dynamic" {
			if _, err := parseHostUser(value); err != nil {
				return refusedManagerOption("--dedicated-host-user", errors.New("--dedicated-host-user must be dynamic, or UID:GID with positive decimal IDs"))
			}
			options.dedicatedHostIDs = true
		}
		options.dedicatedHostUser = hostpool.DedicatedDynamic
	}
	if user := options.hostUser; user != nil {
		if id, value := "UID", user.UID; supervisor.IsDynamicID(value) || supervisor.IsDynamicID(user.GID) {
			if !supervisor.IsDynamicID(value) {
				id, value = "GID", user.GID
			}
			return refusedManagerOption("--host-user", fmt.Errorf("--host-user: %s %d is one of %d to %d, which systemd hands to dynamic users: %w",
				id, value, supervisor.DynamicIDMin, supervisor.DynamicIDMax, errDynamicHostUser))
		}
	}
	if value, ok := values["abandoned-sandbox-after"]; ok {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed <= 0 {
			return refusedManagerOption("--abandoned-sandbox-after", errors.New("--abandoned-sandbox-after must be greater than zero"))
		}
		options.abandonedSandboxAfter = parsed
	}
	if value, ok := values["dead-delete-timeout"]; ok {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed <= 0 || parsed > 4*time.Second {
			return refusedManagerOption("--dead-delete-timeout", errors.New("--dead-delete-timeout must be greater than zero and at most 4s"))
		}
		options.deadDeleteTimeout = parsed
	}
	if value, ok := values["host-startup-budget"]; ok {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed <= 0 || parsed > supervisor.MaxStartupTimeout {
			return refusedManagerOption("--host-startup-budget", fmt.Errorf("--host-startup-budget must be greater than zero and at most %s", supervisor.MaxStartupTimeout))
		}
		options.hostStartupBudget = parsed
	}
	if value, ok := values["worker-count"]; ok {
		parsed, err := strconv.ParseUint(value, 10, 16)
		if err != nil || parsed < 1 || parsed > hostpool.MaxHostWorkers {
			return refusedManagerOption("--worker-count", fmt.Errorf("--worker-count must be 1 to %d", hostpool.MaxHostWorkers))
		}
		options.workerCount = uint16(parsed)
	}
	if value, ok := values["log"]; ok {
		if !filepath.IsAbs(value) || filepath.Clean(value) != value {
			return refusedManagerOption("--log", errors.New("--log must be a clean absolute path"))
		}
		options.logPath = value
	}
	if value, ok := values["log-format"]; ok && value != "json" {
		return refusedManagerOption("--log-format", errors.New("--log-format accepts only json"))
	}
	if value, ok := values["bundle-roots"]; ok {
		for _, root := range strings.Split(value, ",") {
			if root == "" || root == "/" || !filepath.IsAbs(root) || filepath.Clean(root) != root || strings.IndexByte(root, 0) >= 0 {
				return refusedManagerOption("--bundle-roots", errors.New("--bundle-roots must be comma-separated clean absolute paths other than /"))
			}
			options.bundleRoots = append(options.bundleRoots, root)
		}
	}
	if value, ok := values["stdio-roots"]; ok {
		for _, root := range strings.Split(value, ",") {
			if root == "" || root == "/" || !filepath.IsAbs(root) || filepath.Clean(root) != root || strings.ContainsAny(root, "\x00:") {
				return refusedManagerOption("--stdio-roots", errors.New("--stdio-roots must be comma-separated clean absolute paths other than /"))
			}
			options.stdioRoots = append(options.stdioRoots, root)
		}
	}
	if value, ok := values["rootfs-roots"]; ok {
		for _, root := range strings.Split(value, ",") {
			if root == "" || !filepath.IsAbs(root) || filepath.Clean(root) != root || strings.ContainsAny(root, "\x00:\\") {
				return refusedManagerOption("--rootfs-roots", errors.New("--rootfs-roots must be comma-separated clean absolute paths"))
			}
			options.rootfsRoots = append(options.rootfsRoots, root)
		}
	}
	if value, ok := values["crio-exits-dir"]; ok {
		if err := criruntime.CheckExitsDir(value); err != nil {
			return refusedManagerOption("--crio-exits-dir", fmt.Errorf("--crio-exits-dir: %w", err))
		}
		options.crioExitsDir = value
		options.keptNames = append(options.keptNames, criruntime.MarkerDirectory)
	}
	for name := range values {
		switch name {
		case "gateway-scope", "runtime-dir", "manager-socket", "supervisor-cgroup-subtree", "supervisor-cgroup-fd", "cgroup-driver", "cgroup-root", "policy-file", "host-executable", "host-user", "dedicated-host-user", "host-memory-max-bytes", "worker-count", "log", "log-format", "bundle-roots", "stdio-roots", "rootfs-roots", "crio-exits-dir", "dead-delete-timeout", "abandoned-sandbox-after", "host-startup-budget", "config-file":
		default:
			return refusedManagerOption("--"+name, fmt.Errorf("unknown option --%s", name))
		}
	}
	if options.dedicated {
		// The runtime directory and the socket of the Manager of dedicated Pods are
		// fixed: the launcher dials them by these names, so a unit cannot move them.
		if value, ok := values["runtime-dir"]; ok && value != api.DedicatedRuntimeDir {
			return refusedManagerOption("--runtime-dir", fmt.Errorf("--dedicated runs in %s and takes no other --runtime-dir", api.DedicatedRuntimeDir))
		}
		options.runtimeDir = api.DedicatedRuntimeDir
		if value, ok := values["manager-socket"]; ok && value != filepath.Join(options.runtimeDir, "manager.sock") {
			return refusedManagerOption("--manager-socket", errors.New("--dedicated takes no other --manager-socket than manager.sock in its runtime directory"))
		}
	}
	if !validManagerOptionPath(options.runtimeDir) {
		return refusedManagerOption("--runtime-dir", errors.New("--runtime-dir must be a clean absolute path"))
	}
	// Task service sockets are made under --runtime-dir, and a Gateway's under the
	// placement Manager's, which judges that one.
	if !options.gateway && len(options.runtimeDir) > maxRuntimeDirBytes {
		return refusedManagerOption("--runtime-dir", fmt.Errorf("%w: --runtime-dir must be at most %d bytes", errRuntimeDirTooLong, maxRuntimeDirBytes))
	}
	if options.gateway && (options.runtimeDir == defaultRuntimeDir || pathWithin(options.runtimeDir, defaultRuntimeDir) || pathWithin(defaultRuntimeDir, options.runtimeDir)) {
		return refusedManagerOption("--runtime-dir", errors.New("gateway runtime must not overlap the shared runtime"))
	}
	// Directly in the runtime directory it would be one of the files the start
	// clears away; a placement Manager clears none. The open judges the directory
	// under its other names too (checkLogPlace).
	if options.logPath != "" && !options.placement && pathWithin(options.runtimeDir, options.logPath) {
		return refusedManagerOption("--log", fmt.Errorf("%w: --log must be outside --runtime-dir", errLogOptionRefused))
	}
	if options.managerSocket == "" {
		options.managerSocket = filepath.Join(options.runtimeDir, "manager.sock")
	}
	paths := map[string]string{
		"manager-socket": options.managerSocket,
	}
	if !options.gateway {
		paths["policy-file"] = options.policyFile
	}
	if !options.placement {
		paths["supervisor-cgroup-subtree"] = options.supervisorCgroup
		paths["host-executable"] = options.hostExecutable
	}
	for name, path := range paths {
		if !validManagerOptionPath(path) {
			return refusedManagerOption("--"+name, fmt.Errorf("--%s must be a clean absolute path", name))
		}
	}
	if socketWithin := pathWithin(options.runtimeDir, options.managerSocket); !socketWithin || !options.gateway && !pathWithin(options.runtimeDir, options.policyFile) {
		outside := "--manager-socket"
		if socketWithin {
			outside = "--policy-file"
		}
		return refusedManagerOption(outside, errors.New("manager socket and policy must be under --runtime-dir"))
	}
	for _, name := range []string{"manager-socket", "policy-file"} {
		path, ok := paths[name]
		if !ok {
			continue
		}
		relative, err := filepath.Rel(options.runtimeDir, path)
		top, _, _ := strings.Cut(relative, "/")
		if err != nil || reservedRuntimeName(top) {
			return refusedManagerOption("--"+name, fmt.Errorf("--%s must not use %s in --runtime-dir, %w", name, top, errReservedName))
		}
		// The directory it is in can be the runtime directory of another Manager,
		// and this one takes the writer lock of the socket's directory.
		if base := filepath.Base(path); reservedRuntimeName(base) {
			return refusedManagerOption("--"+name, fmt.Errorf("--%s must not be named %s, %w", name, base, errReservedName))
		}
		if prestartReplaces(path, name == "policy-file") {
			return refusedManagerOption("--"+name, fmt.Errorf("--%s must not be %s, %w: a unit's prestart replaces it", name, path, errReservedName))
		}
	}
	if policy, socket := options.policyFile, options.managerSocket; policy == socket || pathWithin(policy, socket) || pathWithin(socket, policy) {
		return refusedManagerOption("--policy-file", fmt.Errorf("--policy-file and --manager-socket must be different files, neither below the other: each is %w", errReservedName))
	}
	if err := podcgroup.ValidateConfig(options.cgroupDriver, options.cgroupRoot); err != nil {
		option := "--cgroup-root"
		if options.cgroupDriver != "systemd" && options.cgroupDriver != "cgroupfs" {
			option = "--cgroup-driver"
		}
		return refusedManagerOption(option, err)
	}
	if options.dedicated && options.cgroupDriver != "systemd" {
		// A dedicated Host is a transient systemd unit in the Pod's cgroup.
		return refusedManagerOption("--cgroup-driver", errors.New("--dedicated requires the systemd cgroup driver"))
	}
	// Judged here, before the log is opened: the --log path is judged against
	// this directory too.
	if options.gateway {
		root := os.Getenv(gatewayPlacementDirEnv)
		if err := checkGatewayPlacementRoot(options, root); err != nil {
			return managerOptions{}, err
		}
		options.placementDir = root
	}
	return options, nil
}

// parseHostUser reads UID:GID, both positive decimal IDs.
func parseHostUser(value string) (*hostpool.HostUser, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 2 {
		return nil, errors.New("not UID:GID")
	}
	ids := [2]int{}
	for i, part := range parts {
		for _, digit := range part {
			if digit < '0' || digit > '9' {
				return nil, errors.New("not decimal")
			}
		}
		id, err := strconv.ParseUint(part, 10, 32)
		if err != nil || id == 0 || id == 1<<32-1 {
			return nil, errors.New("ID out of range")
		}
		ids[i] = int(id)
	}
	return &hostpool.HostUser{UID: ids[0], GID: ids[1]}, nil
}

func validManagerOptionPath(path string) bool {
	return filepath.IsAbs(path) && filepath.Clean(path) == path && strings.IndexByte(path, 0) < 0
}

func managerReadinessRequested(args []string) bool {
	for _, arg := range args {
		if arg == "--manager-ready-fd" || strings.HasPrefix(arg, "--manager-ready-fd=") {
			return true
		}
	}
	return false
}

func pathWithin(root, path string) bool {
	relative, err := filepath.Rel(root, path)
	return err == nil && relative != "." && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

// managerPolicy is the policy file: version 1 and, optionally, group_by, the
// widest set of Pods that may share a Host: pod (default), namespace, node or
// image (manager.Decide). Any other key or value refuses the start and is named
// in the start failure (option).
type managerPolicy struct {
	groupBy string
}

// errInvalidPolicy marks every refusal of the policy file's contents.
var errInvalidPolicy = errors.New("invalid policy")

func parsePolicy(data []byte) (managerPolicy, error) {
	// Every refusal is an invalid configuration; one about a key names it as
	// the diag option, so the start failure says which key to fix.
	refuse := func(key string, cause error) (managerPolicy, error) {
		cause = fmt.Errorf("%w: %w", errInvalidPolicy, cause)
		if key == "" {
			return managerPolicy{}, cause
		}
		return managerPolicy{}, &managerOptionError{option: key, cause: cause}
	}
	// refuseKey names a key the file itself holds. A key that is not a lower-case
	// letter followed by up to 63 lower-case letters, digits or "_" (the empty key,
	// "GroupBy", "group-by", "--debug") is named "invalid".
	refuseKey := func(key string, cause error) (managerPolicy, error) {
		if !diag.ValidPolicyKey(key) {
			key = "invalid"
		}
		return refuse(key, cause)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var versionOne bool
	var groupBy string
	err := readJSONObject(decoder, func(key string) error {
		switch key {
		case "version":
			if err := readVersion(decoder); err != nil {
				return err
			}
			versionOne = true
		case "group_by":
			value, err := decoder.Token()
			text, isString := value.(string)
			if err != nil || !isString {
				return errors.New("group_by must be a string")
			}
			if !manager.ValidGroupBy(text) {
				return fmt.Errorf("unknown group_by %q", text)
			}
			groupBy = text
		default:
			return fmt.Errorf("unknown key %q", key)
		}
		return nil
	})
	var atKey *jsonKeyError
	if errors.As(err, &atKey) {
		return refuseKey(atKey.key, atKey.cause)
	}
	if err != nil {
		return refuse("", err)
	}
	if !versionOne {
		return refuse("version", errors.New("version 1 is required"))
	}
	if token, err := decoder.Token(); err != io.EOF || token != nil {
		return refuse("", errors.New("trailing data after the policy"))
	}
	return managerPolicy{groupBy: groupBy}, nil
}

// jsonKeyError is a refusal about one key of an object.
type jsonKeyError struct {
	key   string
	cause error
}

func (e *jsonKeyError) Error() string { return e.cause.Error() }
func (e *jsonKeyError) Unwrap() error { return e.cause }

// readJSONObject reads the object that comes next in decoder and calls field for
// each of its keys, which reads the key's value. A key written twice is refused.
// A refusal about a key is a *jsonKeyError.
func readJSONObject(decoder *json.Decoder, field func(key string) error) error {
	if err := expectJSONDelimiter(decoder, '{'); err != nil {
		return err
	}
	seen := make(map[string]bool)
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return fmt.Errorf("read key: %w", err)
		}
		key, ok := token.(string)
		if !ok {
			return errors.New("malformed key")
		}
		if seen[key] {
			return &jsonKeyError{key: key, cause: fmt.Errorf("duplicate key %q", key)}
		}
		seen[key] = true
		if err := field(key); err != nil {
			return &jsonKeyError{key: key, cause: err}
		}
	}
	return expectJSONDelimiter(decoder, '}')
}

// readVersion reads the value of "version", which is 1 in every file.
func readVersion(decoder *json.Decoder) error {
	value, err := decoder.Token()
	number, isNumber := value.(json.Number)
	if err != nil || !isNumber || number.String() != "1" {
		return errors.New("version must be integer 1")
	}
	return nil
}

func expectJSONDelimiter(decoder *json.Decoder, want json.Delim) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if delimiter, ok := token.(json.Delim); !ok || delimiter != want {
		return fmt.Errorf("expected JSON delimiter %q", want)
	}
	return nil
}

func readPolicyFile(runtimeDir, path string) (managerPolicy, error) {
	if !cleanAbsolutePath(runtimeDir) || !cleanAbsolutePath(path) || !pathWithin(runtimeDir, path) {
		return managerPolicy{}, errors.New("policy path must be a clean path below the runtime directory")
	}
	runtimeFD, err := openAbsoluteDirectoryNoFollow(runtimeDir)
	if err != nil {
		return managerPolicy{}, fmt.Errorf("open runtime directory without following symlinks: %w", err)
	}
	defer unix.Close(runtimeFD)
	if err := validatePrivateDirectoryFD(runtimeDir, runtimeFD); err != nil {
		return managerPolicy{}, err
	}
	relative, err := filepath.Rel(runtimeDir, path)
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return managerPolicy{}, errors.New("policy path escapes runtime directory")
	}
	parentFD := runtimeFD
	if relativeParent := filepath.Dir(relative); relativeParent != "." {
		parentFD, err = openPrivateDirectoryHierarchy(runtimeFD, runtimeDir, relativeParent)
		if err != nil {
			return managerPolicy{}, err
		}
		defer unix.Close(parentFD)
	}
	fd, err := unix.Openat(parentFD, filepath.Base(relative), unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return managerPolicy{}, fmt.Errorf("open policy relative to pinned directory without following symlinks: %w", err)
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	var metadata unix.Stat_t
	if err := unix.Fstat(fd, &metadata); err != nil {
		return managerPolicy{}, fmt.Errorf("stat policy: %w", err)
	}
	if metadata.Mode&unix.S_IFMT != unix.S_IFREG || metadata.Mode&0o7777 != 0o600 || metadata.Uid != uint32(os.Geteuid()) {
		return managerPolicy{}, fmt.Errorf("%w: policy must be an effective-UID-owned regular 0600 file", errInvalidPolicy)
	}
	return policyFromReader(file)
}

// policyFromReader is the whole judgement of a policy's content: its size limit and parsePolicy.
// The Manager's start (readPolicyFile) and --check-policy both make it here, so a policy that
// passes the check is not refused at start for its size or its content.
func policyFromReader(r io.Reader) (managerPolicy, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxPolicyBytes+1))
	if err != nil {
		return managerPolicy{}, fmt.Errorf("read policy: %w", err)
	}
	if len(data) > maxPolicyBytes {
		return managerPolicy{}, fmt.Errorf("%w: policy exceeds 64 KiB", errInvalidPolicy)
	}
	policy, err := parsePolicy(data)
	if err != nil {
		return managerPolicy{}, fmt.Errorf("parse policy: %w", err)
	}
	return policy, nil
}

// checkPolicyArgument takes --check-policy=FILE, which must be the only argument: requested says
// the flag is there, and err that it is not alone or names no file.
func checkPolicyArgument(args []string) (path string, requested bool, err error) {
	for _, arg := range args {
		if arg == "--check-policy" || strings.HasPrefix(arg, "--check-policy=") {
			requested = true
		}
	}
	if !requested {
		return "", false, nil
	}
	if len(args) != 1 || !strings.HasPrefix(args[0], "--check-policy=") || args[0] == "--check-policy=" {
		return "", true, errors.New("--check-policy=FILE takes one file and no other argument")
	}
	return strings.TrimPrefix(args[0], "--check-policy="), true, nil
}

// checkPolicyFile is the check a Manager's start makes of its policy, for the file at path (the
// one in /etc, before anything is installed). It starts nothing and touches no runtime
// directory, lock or journal. The owner and mode of the file are not judged: the copy the
// Manager reads is made 0600 by its prestart.
func checkPolicyFile(path string) error {
	// Opened without blocking and judged by what was opened: a FIFO is not waited for, and none of its
	// content is read; a device is refused too. A link is followed, as the prestart's copy follows it.
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return &os.PathError{Op: "open", Path: path, Err: err}
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	var metadata unix.Stat_t
	if err := unix.Fstat(fd, &metadata); err != nil {
		return fmt.Errorf("stat policy: %w", err)
	}
	if metadata.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("%w: policy must be a regular file", errInvalidPolicy)
	}
	_, err = policyFromReader(file)
	return err
}

func cleanAbsolutePath(path string) bool {
	return path != "" && filepath.IsAbs(path) && filepath.Clean(path) == path && strings.IndexByte(path, 0) < 0
}

// checkGatewayPlacementRoot checks a Gateway's RUNV8_GATEWAY_PLACEMENT_DIR (root). It needs one, a
// distinct absolute sibling of its runtime directory: the placement Manager records each Pod it hands
// over there, and a Gateway that could start without it could take Pods on its own. Any other role
// ignores the variable.
func checkGatewayPlacementRoot(options managerOptions, root string) error {
	if root == "" {
		return errors.New("gateway requires RUNV8_GATEWAY_PLACEMENT_DIR, the directory of the placement Manager's hand-overs")
	}
	if !cleanAbsolutePath(root) || root == "/" || root == options.runtimeDir || filepath.Dir(root) != filepath.Dir(options.runtimeDir) {
		return errors.New("gateway placement directory must be a distinct absolute sibling of the runtime directory")
	}
	return nil
}

func openAbsoluteDirectoryNoFollow(path string) (int, error) {
	fd, err := unix.Open(string(filepath.Separator), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return -1, err
	}
	for _, component := range strings.Split(strings.TrimPrefix(path, string(filepath.Separator)), string(filepath.Separator)) {
		if component == "" {
			continue
		}
		nextFD, err := unix.Openat(fd, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		if err != nil {
			_ = unix.Close(fd)
			return -1, err
		}
		_ = unix.Close(fd)
		fd = nextFD
	}
	return fd, nil
}

func openPrivateDirectoryHierarchy(runtimeFD int, runtimePath, relativePath string) (int, error) {
	currentFD := runtimeFD
	ownedFD := false
	currentPath := runtimePath
	for _, component := range strings.Split(relativePath, string(filepath.Separator)) {
		nextFD, err := unix.Openat(currentFD, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		if err != nil {
			if ownedFD {
				_ = unix.Close(currentFD)
			}
			return -1, fmt.Errorf("open private policy directory without following symlinks: %w", err)
		}
		currentPath = filepath.Join(currentPath, component)
		if err := validatePrivateDirectoryFD(currentPath, nextFD); err != nil {
			_ = unix.Close(nextFD)
			if ownedFD {
				_ = unix.Close(currentFD)
			}
			return -1, err
		}
		if ownedFD {
			_ = unix.Close(currentFD)
		}
		currentFD = nextFD
		ownedFD = true
	}
	return currentFD, nil
}

func validatePrivateDirectoryFD(path string, fd int) error {
	var metadata unix.Stat_t
	if err := unix.Fstat(fd, &metadata); err != nil {
		return fmt.Errorf("stat private directory %s: %w", path, err)
	}
	if metadata.Mode&unix.S_IFMT != unix.S_IFDIR || metadata.Mode&0o7777 != 0o700 || metadata.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%s must be an effective-UID-owned private 0700 directory", path)
	}
	return nil
}

// defaultWorkerCount is one Host worker per CPU the Manager may use.
func defaultWorkerCount() uint16 {
	return uint16(min(max(runtime.GOMAXPROCS(0), 1), hostpool.MaxHostWorkers))
}
