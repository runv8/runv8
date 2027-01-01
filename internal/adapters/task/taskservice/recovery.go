package taskservice

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	taskapi "github.com/containerd/containerd/api/runtime/task/v2"
	"github.com/containerd/ttrpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/records/placement"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

type socketIdentity struct {
	device uint64
	inode  uint64
}

func matchesTaskServiceSocket(record api.TaskServiceSocketRecord, address, sandboxID string) bool {
	return record.Address == address && record.Identity.Role == api.RoleTaskService && record.Identity.SubjectID == sandboxID
}

func matchesRetiringTaskServiceSocket(record api.TaskServiceSocketRecord, address, sandboxID string, bound socketIdentity, run rolerun.Identity) bool {
	return run.Validate() == nil && record.Identity.RunID == run.RunID && record.Identity.ManagerBootID == run.ManagerBootID &&
		(record.Retiring || record.ManagerRetires) && matchesTaskServiceSocket(record, address, sandboxID) && record.Device == bound.device && record.Inode == bound.inode
}

// LaunchResult holds the address and diagnostic facts from `start`.
type LaunchResult struct {
	Address string
	// TaskID and SandboxID are set once the launcher validates the bundle's identity.
	TaskID    string
	SandboxID string
	// Debug is the launcher's -debug; ServedLevel is the level of the managed
	// task service that serves ("" for INFO, "debug").
	Debug       bool
	ServedLevel string
	// Stages are the bootstrap stage times, logged at DEBUG.
	Stages []LaunchStage
}

// LaunchStage is one bootstrap stage and its duration.
type LaunchStage struct {
	Name     string
	Duration time.Duration
}

// LaunchError is a refused or failed `start`, with a stable reason and,
// for an option refusal, the option's name (never its value).
type LaunchError struct {
	Reason string
	Option string
	// Stage is the closed stage of a refusal whose reason the Manager
	// named (api.Stage*), or, for a start whose deadline passed, the call that
	// was not answered: "placement" (the placement Manager) or "bootstrap" (the
	// Manager or Gateway that serves the Pod). "" otherwise.
	Stage string
	// Refusal: Reason is a closed reason the Manager named.
	Refusal bool
	// Code is the API code of a refused bootstrap: the Manager's, or the
	// launcher's own for a Pod refused on its limits.
	Code string
	Err  error
}

func (e *LaunchError) Error() string { return e.Err.Error() }
func (e *LaunchError) Unwrap() error { return e.Err }

func launchError(reason string, err error) error {
	return &LaunchError{Reason: reason, Err: err}
}

// podLimitsLaunchError is the refusal of a Pod on its limits, with the code
// the Manager answers it with.
func podLimitsLaunchError(err error) error {
	if errors.Is(err, bundle.ErrPodLimitsUnknown) {
		return &LaunchError{Reason: "pod_limits_unknown", Code: api.CodeFailedPrecondition, Err: err}
	}
	var required bundle.PodLimitsRequired
	if errors.As(err, &required) {
		return &LaunchError{Reason: "pod_limits_required", Code: api.CodeInvalidArgument, Err: err}
	}
	return &LaunchError{Reason: "pod_limits_declared", Code: api.CodeInvalidArgument, Err: err}
}

// ManagedError is a managed task service's failure with the stage it failed in
// (args, bundle, register, bind, serve). The run's end record writes the stage
// of a failed start, never the text.
type ManagedError struct {
	Stage string
	Err   error
}

func (e *ManagedError) Error() string       { return e.Err.Error() }
func (e *ManagedError) Unwrap() error       { return e.Err }
func (e *ManagedError) FailedStage() string { return e.Stage }

func managedError(stage string, err error) error {
	var existing *ManagedError
	if errors.As(err, &existing) {
		return err
	}
	return &ManagedError{Stage: stage, Err: err}
}

// launchStartTimeout is how long after its beginning one `start` stops waiting
// for an answer, whoever is to give it: the placement Manager, then a Gateway,
// or one Manager. An address answered in time is published whatever the time.
// containerd puts no limit of its own on `start`: it kills the launcher, with
// nothing recorded, when the CRI request ends. kubelet gives that request 2
// minutes for a container and 4 for a sandbox by default, so this is below
// both, and the launcher can still say what it was waiting for.
const launchStartTimeout = 100 * time.Second

// BootstrapLaunch is Bootstrap with the launcher's level and stage times.
func BootstrapLaunch(ctx context.Context, args []string, bundleDir string) (LaunchResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return bootstrapLaunchWithin(ctx, launchStartTimeout, currentRoute(), args, bundleDir)
}

// bootstrapLaunchWithin is BootstrapLaunch over route, waiting for answers
// until one deadline, timeout from now. A request that was sent is not sent
// again because the deadline passed.
func bootstrapLaunchWithin(ctx context.Context, timeout time.Duration, route launcherRoute, args []string, bundleDir string) (LaunchResult, error) {
	wait, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var result LaunchResult
	stageStart := time.Now()
	stage := func(name string) {
		now := time.Now()
		result.Stages = append(result.Stages, LaunchStage{Name: name, Duration: now.Sub(stageStart)})
		stageStart = now
	}
	parsed, err := parseLauncherArgs(args, bundleDir)
	if err != nil {
		return result, err
	}
	if parsed.action != "start" {
		return result, launchError("invalid_argument", errors.New("bootstrap requires the start action"))
	}
	result.Debug = parsed.debug
	validatedBundle, err := normalizeBundlePath(parsed.bundleDir)
	if err != nil {
		return result, launchError("bundle_invalid", fmt.Errorf("normalize startup bundle: %w", err))
	}
	// The start checks config.json only: containerd mounts the rootfs later,
	// through Create; Create pins the module.
	loadConfig := bundle.LoadConfig
	dedicated := runtimeHandler() == api.DedicatedRuntimeHandler
	if dedicated {
		loadConfig = bundle.LoadDedicatedConfig
	}
	loaded, bundleFD, directoryIdentity, err := loadPinnedBundleWith(ctx, validatedBundle, loadConfig)
	if err != nil {
		return result, launchError("bundle_invalid", fmt.Errorf("validate startup bundle: %w", err))
	}
	defer bundleFD.Close()
	// The runtime starts the launcher once per container (shim v2): a sandbox
	// bundle's task ID is its sandbox ID; a container bundle names its
	// sandbox, whose running task service serves it.
	sandboxID := parsed.taskID
	switch loaded.ContainerType {
	case bundle.ContainerTypeSandbox:
		if loaded.SandboxID != parsed.taskID {
			return result, launchError("bundle_invalid", errors.New("startup bundle sandbox annotation does not match containerd task ID"))
		}
		// Whether a Pod declares the limits its handler takes is decided before
		// the Manager is asked, so the refusal and its reason are this start's
		// record, the CRI's error text. The Manager decides the same again at
		// bootstrap, and it alone decides whether a dedicated Pod's memory
		// limit is enough.
		if err := loaded.PodLimits.RefusalFor(dedicated); err != nil {
			result.TaskID, result.SandboxID = parsed.taskID, parsed.taskID
			return result, podLimitsLaunchError(err)
		}
	case bundle.ContainerTypeContainer:
		sandboxID = loaded.SandboxID
	default:
		return result, launchError("bundle_invalid", errors.New("startup bundle has an unsupported container type"))
	}
	result.TaskID, result.SandboxID = parsed.taskID, sandboxID
	runtimeDir, managerSocket := route.runtimeDir, route.managerSocket
	if err := validatePrivateDirectory(runtimeDir); err != nil {
		return result, launchError("manager_unreachable", fmt.Errorf("validate configured runtime root: %w", err))
	}
	var assignment placement.SandboxAssignment
	direct := false
	placementEnabled := route.placement
	if placementEnabled {
		var assignmentErr error
		assignment, assignmentErr = placement.LoadSandboxAssignment(filepath.Join(runtimeDir, "assignments"), runtimeDir, sandboxID)
		if assignmentErr != nil && !errors.Is(assignmentErr, os.ErrNotExist) {
			return result, launchError("manager_unreachable", fmt.Errorf("load sandbox assignment: %w", assignmentErr))
		}
		direct = assignmentErr == nil
	}
	stage("validate")
	var sent bool
	// asked is the stage of the last call: whose answer the launcher waits for.
	var asked string
	// earlier is the failed request that the last call follows, if any. It
	// stands when the deadline kept that call from being sent.
	var earlier struct {
		asked string
		err   error
	}
	call := func() (api.BootstrapEnsureTaskServiceResponse, error) {
		sent, earlier.err = false, nil
		asked = "bootstrap"
		if placementEnabled && !direct {
			asked = "placement"
		}
		if !direct {
			if err := validateManagerSocket(runtimeDir, managerSocket); err != nil {
				return api.BootstrapEnsureTaskServiceResponse{}, launchError("manager_unreachable", fmt.Errorf("validate configured manager socket: %w", err))
			}
			return bootstrapEnsureTaskService(wait, managerSocket, sandboxID, validatedBundle, parsed.debug, route.placement, "", "", nil, &sent)
		}
		if _, err := validateAssignmentSocket(runtimeDir, assignment); err != nil {
			return api.BootstrapEnsureTaskServiceResponse{}, err
		}
		identity := socketIdentity{device: assignment.SocketDev, inode: assignment.SocketIno}
		return bootstrapEnsureTaskService(wait, assignment.SocketPath, sandboxID, validatedBundle, parsed.debug, route.placement, assignment.AssignmentID, assignment.GatewayGeneration, &identity, &sent)
	}
	// callAfter is call after a request that failed with last.
	callAfter := func(last error) (api.BootstrapEnsureTaskServiceResponse, error) {
		lastAsked := asked
		response, err := call()
		earlier.asked, earlier.err = lastAsked, last
		return response, err
	}
	response, err := call()
	if placementEnabled && wait.Err() == nil && err != nil {
		if direct && (deleteDeadErrorCode(err) == api.CodeUnavailable ||
			errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED) ||
			(!sent && errors.Is(err, errBootstrapSocketChanged))) {
			direct = false
			response, err = callAfter(err)
			if err == nil && !response.Placed {
				err = errors.New("placement manager did not return a placement")
			}
		}
		if !direct && sent && wait.Err() == nil && err != nil && (deleteDeadErrorCode(err) == api.CodeUnavailable || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)) {
			// Without an assignment to go on with, the failure stays the
			// request's.
			if current, loadErr := placement.LoadSandboxAssignment(filepath.Join(runtimeDir, "assignments"), runtimeDir, sandboxID); loadErr == nil {
				assignment, direct = current, true
				response, err = callAfter(err)
			}
		}
	}
	if err == nil && response.Placed {
		assignment, err = placement.LoadSandboxAssignment(filepath.Join(runtimeDir, "assignments"), runtimeDir, sandboxID)
		if err != nil {
			return result, bootstrapRefusal(err)
		}
		direct = true
		response, err = call()
	}
	if err != nil {
		// The clock says whether the deadline has passed: a connection can
		// report it just before wait does.
		deadline, _ := wait.Deadline()
		late := !time.Now().Before(deadline)
		if late && !sent && earlier.err != nil {
			asked, err = earlier.asked, earlier.err
		}
		// An answer that was read says more than the deadline that passed
		// since.
		var coded *rpcCodeError
		if late && !errors.As(err, &coded) {
			if !errors.Is(err, context.DeadlineExceeded) {
				err = fmt.Errorf("%w: %w", context.DeadlineExceeded, err)
			}
			return result, &LaunchError{Reason: "deadline", Stage: asked, Code: api.CodeDeadlineExceeded, Err: fmt.Errorf("no answer to the %s call before the start's deadline: %w", asked, err)}
		}
		var launch *LaunchError
		if errors.As(err, &launch) {
			return result, err
		}
		return result, bootstrapRefusal(err)
	}
	stage("bootstrap")
	result.ServedLevel = response.LogLevel
	address := response.Address
	expectedAddress := api.TaskServiceSocketPath(runtimeDir, sandboxID)
	if len(expectedAddress) > api.TaskServiceSocketPathMaxBytes || address != expectedAddress {
		return result, launchError("address_mismatch", errors.New("manager returned an unexpected TaskService address"))
	}
	if placementEnabled && !direct {
		return result, launchError("bootstrap_refused", errors.New("gateway assignment is missing"))
	}
	var recheckBundle func() error
	if direct {
		assignmentsDir := filepath.Join(runtimeDir, "assignments")
		publication, err := placement.AcquireSandboxPublicationLock(ctx, assignmentsDir, runtimeDir, sandboxID)
		if err != nil {
			return result, launchError("publish_failed", fmt.Errorf("acquire publication lock: %w", err))
		}
		defer publication.Close()
		current, err := placement.LoadSandboxAssignment(assignmentsDir, runtimeDir, sandboxID)
		if err != nil {
			return result, launchError("publish_failed", fmt.Errorf("reload sandbox assignment: %w", err))
		}
		if current != assignment {
			return result, launchError("publish_failed", errors.New("sandbox assignment changed"))
		}
		gatewayID, err := validateAssignmentSocket(runtimeDir, assignment)
		if err != nil {
			return result, launchError("publish_failed", err)
		}
		if err := placement.VerifyGatewayInvocation(ctx, gatewayID, assignment.GatewayGeneration); err != nil {
			return result, launchError("publish_failed", fmt.Errorf("verify gateway invocation: %w", err))
		}
		recheckBundle = func() error {
			if err := verifyBundlePathIdentity(validatedBundle, directoryIdentity); err != nil {
				return err
			}
			current, err := bundle.LoadConfig(ctx, fmt.Sprintf("/proc/self/fd/%d", bundleFD.Fd()))
			if err != nil {
				return err
			}
			if current.Identity != loaded.Identity {
				return errors.New("startup bundle identity changed")
			}
			return nil
		}
		if err := recheckBundle(); err != nil {
			return result, launchError("publish_failed", fmt.Errorf("recheck startup bundle: %w", err))
		}
		if err := validateSocketDirectory(runtimeDir, filepath.Dir(address)); err != nil {
			return result, launchError("address_mismatch", err)
		}
		if err := verifyBootstrapSocket(address, socketIdentity{device: response.SocketDev, inode: response.SocketIno}); err != nil {
			return result, launchError("address_mismatch", err)
		}
		claim := placement.TaskClaim{
			Key:        placement.TaskClaimKey{SandboxID: sandboxID, TaskID: parsed.taskID, BundleDir: validatedBundle, Bundle: loaded.Identity},
			Assignment: assignment,
			GatewayID:  gatewayID,
		}
		if err := placement.StoreTaskClaim(assignmentsDir, runtimeDir, claim); err != nil {
			return result, launchError("publish_failed", fmt.Errorf("store task claim: %w", err))
		}
		if err := recheckBundle(); err != nil {
			return result, launchError("publish_failed", fmt.Errorf("recheck startup bundle: %w", err))
		}
		if err := placement.VerifyGatewayInvocation(ctx, gatewayID, assignment.GatewayGeneration); err != nil {
			return result, launchError("publish_failed", fmt.Errorf("recheck gateway invocation: %w", err))
		}
		if _, err := validateAssignmentSocket(runtimeDir, assignment); err != nil {
			return result, launchError("publish_failed", err)
		}
		if err := verifyBootstrapSocket(address, socketIdentity{device: response.SocketDev, inode: response.SocketIno}); err != nil {
			return result, launchError("address_mismatch", err)
		}
	}
	// containerd's dialer reads an address without a scheme as an abstract
	// socket, so the published address names the socket file explicitly.
	published := ttrpcAddress(address)
	if err := publishAddressPinned(bundleFD, validatedBundle, directoryIdentity, published); err != nil {
		return result, launchError("publish_failed", fmt.Errorf("publish manager-returned TaskService address: %w", err))
	}
	if recheckBundle != nil {
		if err := recheckBundle(); err != nil {
			return result, launchError("publish_failed", fmt.Errorf("recheck startup bundle: %w", err))
		}
	}
	stage("publish")
	result.Address = published
	return result, nil
}

// bootstrapRefusal is the launch error of a bootstrap the Manager did not
// answer with an address: the Manager's wire code and, when it named a closed
// reason (the Pod's cgroup, say), that reason and its stage, which are this
// start's one safe line for the CRI. An answer that only said INTERNAL stays
// bootstrap_refused. The error behind it is kept for errors.Is and errors.As
// only; the record never writes its text.
func bootstrapRefusal(err error) *LaunchError {
	refused := &LaunchError{Reason: "bootstrap_refused", Err: err}
	var coded *rpcCodeError
	if errors.As(err, &coded) {
		refused.Code = coded.code
	}
	if reason, stage := api.RefusalOf(err); reason != "" {
		refused.Reason, refused.Stage, refused.Refusal = reason, stage, true
	}
	return refused
}

var errBootstrapSocketChanged = errors.New("socket identity changed")

func verifyBootstrapSocket(path string, expected socketIdentity) error {
	if expected.inode == 0 {
		return errors.New("socket identity is missing")
	}
	actual, err := lstatSocket(path)
	if err != nil {
		return err
	}
	if actual != expected {
		return errBootstrapSocketChanged
	}
	return nil
}

// ttrpcAddress is the address of a TaskService socket file as containerd and
// CRI-O dial it.
func ttrpcAddress(socketPath string) string { return "unix://" + socketPath }

type launcherArgs struct {
	action    string
	taskID    string
	bundleDir string
	debug     bool
}

// knownLauncherOption returns the option's name when it is one the launcher
// knows, else "invalid": a refusal names the option, never a value.
func knownLauncherOption(arg string) string {
	switch arg {
	case "-namespace", "-id", "-address", "-publish-binary", "-bundle", "-debug":
		return arg
	}
	return "invalid"
}

func parseLauncherArgs(args []string, cwd string) (launcherArgs, error) {
	var parsed launcherArgs
	seen := make(map[string]bool)
	values := make(map[string]string)
	actionIndex := -1
	refuse := func(reason, option string, err error) (launcherArgs, error) {
		return launcherArgs{}, &LaunchError{Reason: reason, Option: option, Err: err}
	}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "start" || arg == "delete" {
			if actionIndex != -1 || i != len(args)-1 {
				return refuse("invalid_argument", arg, errors.New("containerd shim action must occur once at the end"))
			}
			actionIndex = i
			parsed.action = arg
			continue
		}
		if arg == "-debug" {
			// A flag without a value, as containerd and CRI-O pass it.
			if seen[arg] {
				return refuse("duplicate_option", arg, errors.New("duplicate containerd shim option -debug"))
			}
			seen[arg] = true
			parsed.debug = true
			continue
		}
		if !strings.HasPrefix(arg, "-") || i+1 >= len(args) || strings.HasPrefix(args[i+1], "-") {
			return refuse("invalid_argument", knownLauncherOption(arg), fmt.Errorf("invalid containerd shim argument %q", arg))
		}
		switch arg {
		case "-namespace", "-id", "-address", "-publish-binary", "-bundle":
		default:
			return refuse("unsupported_option", knownLauncherOption(arg), fmt.Errorf("unsupported containerd shim option %q", arg))
		}
		if seen[arg] {
			return refuse("duplicate_option", arg, fmt.Errorf("duplicate containerd shim option %q", arg))
		}
		seen[arg] = true
		values[arg] = args[i+1]
		i++
	}
	// CRI-O's VM runtime type may pass -address and -publish-binary empty or
	// not at all; runv8 publishes no events, so neither is used.
	if actionIndex == -1 || values["-namespace"] == "" || values["-id"] == "" {
		return refuse("missing_option", "", errors.New("containerd shim action requires namespace and id"))
	}
	if err := bundle.ValidateID(values["-id"]); err != nil {
		return refuse("invalid_argument", "-id", errors.New("invalid containerd sandbox ID"))
	}
	parsed.taskID = values["-id"]
	for option, value := range values {
		if !utf8.ValidString(value) || len(value) > 4096 || strings.ContainsAny(value, "\x00\r\n") {
			return refuse("invalid_argument", option, errors.New("invalid containerd shim option value"))
		}
		switch option {
		case "-address", "-publish-binary", "-bundle":
			if value != "" && (!filepath.IsAbs(value) || filepath.Clean(value) != value) {
				return refuse("invalid_argument", option, errors.New("containerd shim path option must be absolute and normalized"))
			}
		}
	}
	// The bundle option is shape-checked only; the CRI's cwd owns the bundle.
	parsed.bundleDir = cwd
	if parsed.bundleDir == "" {
		return refuse("bundle_invalid", "", errors.New("startup bundle path is missing"))
	}
	return parsed, nil
}

// TaskServiceConfig is one sandbox's TaskService inside the Manager.
type TaskServiceConfig struct {
	// Runner runs the TaskService and keeps its run in the Manager's table.
	Runner *rolerun.Runner
	// Registrar registers the TaskService with the Manager as the sandbox's
	// owner, under the identity of its run.
	Registrar  ManagerRegistrar
	SandboxID  string
	BundleDir  string // the trusted startup bundle, normalized
	RuntimeDir string
	Dedicated  bool
	// SocketRuntimeDir holds the published socket and sandbox rootfs probe.
	// An empty value uses RuntimeDir.
	SocketRuntimeDir string
	// PublicationRoot holds the shared assignment directory for a Gateway.
	PublicationRoot string
	// GatewayLeases guards the assignment and durable socket pin during bind.
	GatewayLeases *placement.GatewayLeases
	// Debug sends this sandbox's TaskService records at DEBUG; it never
	// reaches the Manager, the Hosts or another sandbox.
	Debug bool
	// StdioRoots and RootfsRoots are the Manager's trusted roots of stdio
	// FIFOs and of rootfs sources, besides RuntimeDir.
	StdioRoots  []string
	RootfsRoots []string
	// KubeletRoot is where the kubelet keeps the Pods' volumes, which the
	// bindings of an app are checked against.
	KubeletRoot string
	// BindingLimits applies to app Create requests.
	BindingLimits bundle.BindingLimits
}

// StartTaskService runs one sandbox's TaskService and returns its handle once
// the TaskService socket is served. A start that fails or is canceled returns
// its error when the attempt's context ends or the TaskService fails, without
// waiting for the TaskService: it may still be running, marked stopping, and
// stays in the Runner's table, where Stop or the Runner's shutdown gives its
// end. It registers nothing once the start was canceled.
func StartTaskService(ctx context.Context, cfg TaskServiceConfig) (*rolerun.Handle, error) {
	if cfg.Runner == nil {
		return nil, managedError("args", errors.New("task service has no runner"))
	}
	return cfg.Runner.Start(ctx, rolerun.RoleTaskService, cfg.SandboxID, func(runCtx context.Context, run rolerun.Identity, ready func()) error {
		// A start canceled before this body began registers and publishes
		// nothing: the run is already marked stopping and its context canceled.
		if err := runCtx.Err(); err != nil {
			return err
		}
		if canonical, err := normalizeBundlePath(cfg.BundleDir); err != nil || canonical != cfg.BundleDir {
			return managedError("bundle", errors.New("task service startup bundle must be normalized"))
		}
		service, err := newManagedService(cfg, run)
		if err != nil {
			return err
		}
		// The session ends with the TaskService however it ends; Close does not wait.
		defer func() { _ = service.manager.Close() }()
		return serveManagedService(runCtx, service, ready)
	})
}

// taskServiceListener is what one call of ttrpc's Serve is given: one
// connection of the TaskService's listener. Its first successful Accept is the
// listener's, and the next only says that the connection was accepted, so that
// Serve is called anew for each connection, under a context that names it. It
// leaves the underlying listener to the TaskService's retirement path,
// including when the ttrpc accept loop exits on its own.
type taskServiceListener struct {
	listener *net.UnixListener
	accepted *net.UnixConn // set once, before the connection is served
}

var errTaskServiceConnAccepted = errors.New("TaskService connection accepted")

func (l *taskServiceListener) Accept() (net.Conn, error) {
	if l.accepted != nil {
		return nil, errTaskServiceConnAccepted
	}
	conn, err := l.listener.AcceptUnix()
	if err != nil {
		return nil, err
	}
	l.accepted = conn
	return conn, nil
}

func (l *taskServiceListener) Addr() net.Addr { return l.listener.Addr() }

func (*taskServiceListener) Close() error { return nil }

type taskServiceConnKey struct{}

// taskServiceConn is the accepted connection of the call whose context ctx is,
// or nil when it is not known.
func taskServiceConn(ctx context.Context) *net.UnixConn {
	if served, ok := ctx.Value(taskServiceConnKey{}).(*taskServiceListener); ok {
		return served.accepted
	}
	return nil
}

// serveTaskService serves listener's connections, one Serve after the other,
// until a Serve ends for another reason than having accepted its connection.
// No Serve's context is cancelled here: the connection outlives the call.
func serveTaskService(ctx context.Context, server *ttrpc.Server, listener *net.UnixListener) error {
	for {
		one := &taskServiceListener{listener: listener}
		err := server.Serve(context.WithValue(ctx, taskServiceConnKey{}, one), one)
		if !errors.Is(err, errTaskServiceConnAccepted) {
			return err
		}
	}
}

func serveManagedService(ctx context.Context, service *Service, announceReady func()) error {
	// Registration took time: a start canceled meanwhile publishes no socket.
	if err := ctx.Err(); err != nil {
		_ = service.close()
		return managedError("bind", err)
	}
	listener, identity, err := service.bindTaskSocket(ctx)
	if err != nil {
		_ = service.close()
		return managedError("bind", err)
	}
	server, err := newManagedTaskServiceServer(service)
	if err != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), cleanupContextBudget)
		closeErr := closeTaskServiceListener(closeCtx, service, listener, nil)
		cancel()
		if closeErr == nil {
			_ = service.removeSocketIfSame(service.address, identity)
		}
		_ = service.close()
		return managedError("serve", errors.Join(err, closeErr))
	}
	serveResult := make(chan error, 1)
	go func() {
		serveResult <- serveTaskService(taskServiceLogContext(ctx, service), server, listener)
		close(serveResult)
	}()
	service.logReady()
	announceReady()
	if err := awaitManagedTaskService(ctx, service, listener, identity, server, serveResult); err != nil {
		return managedError("serve", err)
	}
	return nil
}

// awaitManagedTaskService waits until the managed TaskService ends: the
// caller's context, the loss of the Manager client, an authorized retirement
// of the task service's own socket, or the end of the serving. serveResult
// receives the one result of serveTaskService and is then closed. It returns
// only once serveResult is closed: the run of a TaskService does not end while
// its accepting goes on.
func awaitManagedTaskService(ctx context.Context, service *Service, listener *net.UnixListener, identity socketIdentity, server *ttrpc.Server, serveResult <-chan error) error {
	failed := endManagedTaskService(ctx, service, listener, identity, server, serveResult)
	// Every end closes the listener, so Serve returns. A retirement closes it
	// before ttrpc's Shutdown closes the server, so Serve may report that closed
	// listener from Accept instead of ErrServerClosed. That is the retirement,
	// not a failure. Nothing is left to read when the end came from Serve.
	for err := range serveResult {
		if err != nil && !errors.Is(err, ttrpc.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			failed = errors.Join(failed, err)
		}
	}
	return failed
}

// endManagedTaskService waits for what ends the managed TaskService and closes
// its listener and the service.
func endManagedTaskService(ctx context.Context, service *Service, listener *net.UnixListener, identity socketIdentity, server *ttrpc.Server, serveResult <-chan error) error {
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cleanupContextBudget)
		if err := closeTaskServiceListener(shutdownCtx, service, listener, nil); err != nil {
			cancel()
			_ = service.close()
			return err
		}
		if err := drainServer(shutdownCtx, server); err != nil {
			_ = server.Close()
		}
		cancel()
	case <-service.clientGone:
		if err := shutdownAfterManagerLoss(service, listener, server); err != nil {
			_ = service.close()
			return err
		}
	case <-service.retire:
		if err := retireOwnSocket(service, listener, identity, server); err != nil {
			closeCtx, cancel := context.WithTimeout(context.Background(), cleanupContextBudget)
			closeErr := closeTaskServiceListener(closeCtx, service, listener, nil)
			cancel()
			if closeErr == nil {
				_ = server.Close()
			}
			_ = service.close()
			return errors.Join(err, closeErr)
		}
		// Socket retirement is complete (either handed off to Manager or cleared
		// by this Task service). Manager may now close the IPC session during sandbox
		// cleanup before service.close() finishes tearing down TaskService
		// contacts.
		service.taskContacts.markManagerOwnedTeardown()
	case err := <-serveResult:
		closeCtx, cancel := context.WithTimeout(context.Background(), cleanupContextBudget)
		closeErr := closeTaskServiceListener(closeCtx, service, listener, nil)
		cancel()
		if closeErr == nil {
			_ = server.Close()
		}
		if closeErr != nil || err != nil && !errors.Is(err, ttrpc.ErrServerClosed) {
			_ = service.close()
			return errors.Join(err, closeErr)
		}
	}
	return service.close()
}

func closeTaskServiceListener(_ context.Context, service *Service, listener *net.UnixListener, record *api.TaskServiceSocketRecord) error {
	if service.publicationRoot == "" {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			return err
		}
		return nil
	}
	// A run cannot report its end while its listener remains reachable. Keep
	// responsibility even after its caller's cleanup deadline has passed.
	for {
		hold, err := service.acquirePublication(context.Background())
		if errors.Is(err, os.ErrNotExist) {
			// The sandbox was retired and its lock files and socket directory
			// with it: nothing is left to unlink.
			err = listener.Close()
			if errors.Is(err, net.ErrClosed) {
				err = nil
			}
			if err == nil {
				return nil
			}
		}
		if err == nil {
			if record != nil {
				err = service.unlinkRetiringSocket(*record)
			} else {
				_, err = removeSocketIfSameWithFiles(service.socketRuntimeDir, service.address, service.socket, socketOperations(service.socketFiles))
			}
			if err == nil {
				err = listener.Close()
				if errors.Is(err, net.ErrClosed) {
					err = nil
				}
			}
			hold.release()
		}
		if err == nil {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func shutdownAfterManagerLoss(service *Service, listener *net.UnixListener, server *ttrpc.Server) error {
	service.taskContacts.markManagerOwnedTeardown()
	ctx, cancel := context.WithTimeout(context.Background(), cleanupContextBudget)
	defer cancel()
	if err := closeTaskServiceListener(ctx, service, listener, nil); err != nil {
		return err
	}
	if err := drainServer(ctx, server); err != nil {
		_ = server.Close()
	}
	return nil
}

func newManagedTaskServiceServer(service *Service) (*ttrpc.Server, error) {
	if service == nil || service.manager == nil {
		return nil, errors.New("managed TaskService is missing")
	}
	service.mu.Lock()
	if service.taskContacts != nil || service.ctx != nil && service.ctx.Err() != nil {
		service.mu.Unlock()
		return nil, net.ErrClosed
	}
	contacts := newManagedTaskContacts(service.manager)
	contacts.service = service
	service.taskContacts = contacts
	service.mu.Unlock()
	var handshaker ttrpc.Handshaker = ttrpc.UnixSocketRequireSameUser()
	handshaker = taskContactHandshaker{inner: handshaker, contacts: contacts}
	server, err := ttrpc.NewServer(ttrpc.WithServerHandshaker(handshaker), ttrpc.WithUnaryServerInterceptor(service.observeTaskHandler))
	if err != nil {
		return nil, err
	}
	taskapi.RegisterTaskService(server, service)
	return server, nil
}

type bundleDirectoryIdentity struct {
	device uint64
	inode  uint64
}

// loadPinnedBundleWith pins the bundle directory and loads it with the given
// loader; bundle.LoadConfig checks config.json alone.
func loadPinnedBundleWith(ctx context.Context, bundleDir string, load func(context.Context, string) (bundle.Bundle, error)) (bundle.Bundle, *os.File, bundleDirectoryIdentity, error) {
	return loadPinnedBundleFD(ctx, bundleDir, func(ctx context.Context, fd int) (bundle.Bundle, error) {
		return load(ctx, fmt.Sprintf("/proc/self/fd/%d", fd))
	})
}

func loadPinnedBundleFD(ctx context.Context, bundleDir string, load func(context.Context, int) (bundle.Bundle, error)) (bundle.Bundle, *os.File, bundleDirectoryIdentity, error) {
	fd, err := syscall.Open(bundleDir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return bundle.Bundle{}, nil, bundleDirectoryIdentity{}, err
	}
	directory := os.NewFile(uintptr(fd), bundleDir)
	identity, err := bundleDirectoryIdentityForFD(fd)
	if err != nil {
		_ = directory.Close()
		return bundle.Bundle{}, nil, bundleDirectoryIdentity{}, err
	}
	loaded, err := load(ctx, fd)
	if err != nil {
		_ = directory.Close()
		return bundle.Bundle{}, nil, bundleDirectoryIdentity{}, err
	}
	if err := verifyBundlePathIdentity(bundleDir, identity); err != nil {
		_ = directory.Close()
		return bundle.Bundle{}, nil, bundleDirectoryIdentity{}, err
	}
	return loaded, directory, identity, nil
}

func bundleDirectoryIdentityForFD(fd int) (bundleDirectoryIdentity, error) {
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil || stat.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		return bundleDirectoryIdentity{}, errors.New("pinned bundle root is not a directory")
	}
	return bundleDirectoryIdentity{device: uint64(stat.Dev), inode: stat.Ino}, nil
}

func verifyBundlePathIdentity(path string, expected bundleDirectoryIdentity) error {
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("validated bundle path no longer names the pinned directory")
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || uint64(stat.Dev) != expected.device || stat.Ino != expected.inode {
		return errors.New("validated bundle path changed directory incarnation")
	}
	return nil
}

func (s *Service) bindTaskSocket(ctx context.Context) (*net.UnixListener, socketIdentity, error) {
	address := api.TaskServiceSocketPath(s.socketRuntimeDir, s.sandboxID)
	if len(address) > api.TaskServiceSocketPathMaxBytes {
		return nil, socketIdentity{}, errors.New("TaskService socket path exceeds Linux Unix-domain path limit")
	}
	if s.publicationRoot != "" {
		return s.bindGatewayTaskSocket(ctx, address)
	}
	if err := validateSocketDirectory(s.socketRuntimeDir, filepath.Dir(address)); err != nil {
		return nil, socketIdentity{}, err
	}
	if _, err := os.Lstat(address); err == nil {
		return nil, socketIdentity{}, errors.New("TaskService path already exists")
	} else if !os.IsNotExist(err) {
		return nil, socketIdentity{}, err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: address, Net: "unix"})
	if err != nil {
		return nil, socketIdentity{}, err
	}
	listener.SetUnlinkOnClose(false)
	if err := os.Chmod(address, 0o600); err != nil {
		_ = listener.Close()
		return nil, socketIdentity{}, err
	}
	identity, err := lstatSocket(address)
	if err != nil {
		_ = listener.Close()
		return nil, socketIdentity{}, err
	}
	s.address = address
	s.socket = identity
	if err := s.manager.PublishTaskServiceSocket(s.ctx, address, identity.device, identity.inode); err != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), cleanupContextBudget)
		closeErr := closeTaskServiceListener(closeCtx, s, listener, nil)
		cancel()
		if closeErr == nil && !errors.Is(err, api.ErrResultUnknown) {
			_ = s.removeSocketIfSame(address, identity)
		}
		return nil, socketIdentity{}, errors.Join(err, closeErr)
	}
	return listener, identity, nil
}

func retireOwnSocket(service *Service, listener *net.UnixListener, bound socketIdentity, server *ttrpc.Server) error {
	ctx, cancel, record, err := service.beginOwnSocketRetirement(context.Background(), bound)
	if err != nil {
		if isManagerTeardownError(err, false) {
			return shutdownAfterManagerLoss(service, listener, server)
		}
		return err
	}
	defer cancel()
	if !matchesRetiringTaskServiceSocket(record, service.address, service.sandboxID, bound, service.run) {
		return api.ErrProtocol
	}
	err = closeTaskServiceListener(ctx, service, listener, &record)
	if err != nil {
		return err
	}
	if !record.ManagerRetires && service.publicationRoot == "" {
		if err := service.unlinkRetiringSocket(record); err != nil {
			return err
		}
		if _, err := os.Lstat(service.address); !os.IsNotExist(err) {
			return errors.New("TaskService socket pathname still exists after retirement unlink")
		}
	}
	if record.ManagerRetires {
		service.taskContacts.markManagerOwnedTeardown()
	} else {
		if err := service.manager.ClearTaskServiceSocket(ctx, record); err != nil {
			if isManagerTeardownError(err, false) {
				return shutdownAfterManagerLoss(service, listener, server)
			}
			return err
		}
	}
	// The listener was closed above, and Serve is given it only behind a
	// taskServiceListener, so Shutdown has no error of closing it to report;
	// net.ErrClosed would only say again that it is closed. A drain that misses
	// the deadline fails.
	if err := drainServer(ctx, server); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

func validateSocketDirectory(runtimeDir, path string) error {
	fd, err := privatedir.Open(path, runtimeDir)
	if err != nil {
		return fmt.Errorf("TaskService directories must be real private 0700 directories owned by the task service user: %w", err)
	}
	return unix.Close(fd)
}

// validateAssignmentSocket checks that the assignment's socket is still the one
// it was made with, and names its Gateway instance.
func validateAssignmentSocket(runtimeDir string, assignment placement.SandboxAssignment) (instance string, err error) {
	instance, _, err = assignment.Gateway(runtimeDir)
	if err != nil {
		return "", err
	}
	root := filepath.Dir(assignment.SocketPath)
	if err := validateSocketDirectory(root, root); err != nil {
		return "", err
	}
	return instance, verifyBootstrapSocket(assignment.SocketPath, socketIdentity{device: assignment.SocketDev, inode: assignment.SocketIno})
}

func lstatSocket(path string) (socketIdentity, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return socketIdentity{}, err
	}
	if info.Mode()&os.ModeSocket == 0 {
		return socketIdentity{}, errors.New("TaskService path is not a Unix socket: not_socket")
	}
	if info.Mode().Perm() != 0o600 {
		return socketIdentity{}, errors.New("TaskService socket mode is not private 0600: not_private")
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || uint32(stat.Uid) != uint32(os.Geteuid()) {
		return socketIdentity{}, errors.New("TaskService socket lacks trusted Linux inode ownership metadata: not_private")
	}
	return socketIdentity{device: uint64(stat.Dev), inode: stat.Ino}, nil
}

// Report whether the unlink removed the endpoint. Absence is accepted on
// replay, where the caller can still clear the Manager's retained pin.
func removeSocketIfSameWithFiles(runtimeDir, path string, expected socketIdentity, files socketFileOperations) (bool, error) {
	directory := filepath.Dir(path)
	if expected.device == 0 || expected.inode == 0 {
		return false, errors.New("TaskService socket lacks a pinned inode identity: owner_unproven")
	}
	if path != api.TaskServiceSocketPath(runtimeDir, filepath.Base(directory)) {
		return false, errors.New("TaskService socket lacks an exact reserved path: not_reserved")
	}
	fd, err := privatedir.Open(directory, runtimeDir)
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer unix.Close(fd)
	var stat unix.Stat_t
	if err := files.Fstatat(fd, "task.sock", &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return false, nil
		}
		return false, err
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFSOCK {
		return false, errors.New("refusing TaskService socket unlink: not_socket")
	}
	if stat.Mode&0o7777 != 0o600 || stat.Uid != uint32(os.Geteuid()) {
		return false, errors.New("refusing TaskService socket unlink: not_private")
	}
	if uint64(stat.Dev) != expected.device {
		return false, errors.New("refusing TaskService socket unlink: device_mismatch")
	}
	if stat.Ino != expected.inode {
		return false, errors.New("refusing TaskService socket unlink: inode_mismatch")
	}
	err = files.Unlinkat(fd, "task.sock", 0)
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	return err == nil, err
}

func publishAddressPinned(directory *os.File, bundleDir string, expected bundleDirectoryIdentity, address string) error {
	if !strings.HasPrefix(address, "unix://") || !filepath.IsAbs(strings.TrimPrefix(address, "unix://")) || len(address) > 4096 || !utf8.ValidString(address) || strings.ContainsAny(address, "\x00\r\n") {
		return errors.New("invalid manager-returned address")
	}
	if directory == nil {
		return errors.New("bundle directory descriptor is missing")
	}
	dirFD := int(directory.Fd())
	actual, err := bundleDirectoryIdentityForFD(dirFD)
	if err != nil || actual != expected {
		return errors.New("bundle directory descriptor changed")
	}
	if err := verifyBundlePathIdentity(bundleDir, expected); err != nil {
		return err
	}
	if err := validateAddressTarget(dirFD); err != nil {
		return err
	}
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	temporary := ".address.tmp." + hex.EncodeToString(nonce[:])
	tempFD, err := syscall.Openat(dirFD, temporary, syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0o600)
	if err != nil {
		return err
	}
	var tempStat syscall.Stat_t
	if err := syscall.Fstat(tempFD, &tempStat); err != nil || tempStat.Mode&syscall.S_IFMT != syscall.S_IFREG {
		_ = syscall.Close(tempFD)
		return errors.New("temporary address file is not a regular file")
	}
	tempIdentity := bundleDirectoryIdentity{device: uint64(tempStat.Dev), inode: tempStat.Ino}
	ownedTemp := true
	defer func() {
		if ownedTemp {
			_ = unlinkOwnedBundleEntry(dirFD, temporary, tempIdentity)
		}
	}()
	temp := os.NewFile(uintptr(tempFD), temporary)
	defer func() { _ = temp.Close() }()
	content := []byte(address)
	for len(content) > 0 {
		n, writeErr := temp.Write(content)
		if n > 0 {
			content = content[n:]
		}
		if writeErr != nil {
			_ = temp.Close()
			return writeErr
		}
		if n == 0 {
			_ = temp.Close()
			return io.ErrShortWrite
		}
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return err
	}
	if err := verifyBundlePathIdentity(bundleDir, expected); err != nil {
		return err
	}
	if err := validateAddressTarget(dirFD); err != nil {
		return err
	}
	if err := verifyBundleEntryIdentity(dirFD, temporary, tempIdentity); err != nil {
		return err
	}
	if err := syscall.Renameat(dirFD, temporary, dirFD, "address"); err != nil {
		return err
	}
	ownedTemp = false
	if err := temp.Close(); err != nil {
		return err
	}
	if err := directory.Sync(); err != nil {
		return err
	}
	if err := verifyBundlePathIdentity(bundleDir, expected); err != nil {
		return err
	}
	return verifyPublishedAddress(dirFD, address)
}

// verifyPublishedAddress checks that "address" is a regular file holding
// address, whoever renamed it there: a sandbox's address is one value, and
// another publication of it may replace the file at any time.
func verifyPublishedAddress(dirFD int, address string) error {
	fd, err := syscall.Openat(dirFD, "address", syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), "address")
	defer file.Close()
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		return err
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return errors.New("published address is not a regular file")
	}
	content, err := io.ReadAll(io.LimitReader(file, int64(len(address))+1))
	if err != nil {
		return err
	}
	if string(content) != address {
		return errors.New("published address holds another value")
	}
	return nil
}

func verifyBundleEntryIdentity(dirFD int, name string, expected bundleDirectoryIdentity) error {
	fd, err := syscall.Openat(dirFD, name, syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		return err
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFREG || uint64(stat.Dev) != expected.device || stat.Ino != expected.inode {
		return errors.New("bundle entry no longer names the owned temporary inode")
	}
	return nil
}

func unlinkOwnedBundleEntry(dirFD int, name string, expected bundleDirectoryIdentity) error {
	fd, err := syscall.Openat(dirFD, name, syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err == syscall.ENOENT {
		return nil
	}
	if err != nil {
		return err
	}
	var stat syscall.Stat_t
	statErr := syscall.Fstat(fd, &stat)
	_ = syscall.Close(fd)
	if statErr != nil {
		return statErr
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFREG || uint64(stat.Dev) != expected.device || stat.Ino != expected.inode {
		return errors.New("temporary address path no longer names the owned inode")
	}
	return syscall.Unlinkat(dirFD, name)
}

func validateAddressTarget(dirFD int) error {
	fd, err := syscall.Openat(dirFD, "address", syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err == syscall.ENOENT {
		return nil
	}
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		return err
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return errors.New("existing address path is not a regular file")
	}
	return nil
}

// DeleteLaunch asks the Manager to reclaim the exact recorded bundle. It
// removes no runtime resource and publishes no address file. containerd's
// five-second cleanup budget also includes process startup and protobuf output.
func DeleteLaunch(ctx context.Context, args []string, directory string) (*taskapi.DeleteResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, 4500*time.Millisecond)
	defer cancel()
	parsed, err := parseLauncherArgs(args, directory)
	if err != nil {
		return nil, err
	}
	if parsed.action != "delete" {
		return nil, launchError("invalid_argument", errors.New("delete launcher requires the delete action"))
	}
	canonical, err := normalizeBundlePath(parsed.bundleDir)
	if err != nil {
		return nil, launchError("bundle_invalid", err)
	}
	loaded, pinned, _, err := loadPinnedBundleFD(ctx, canonical, func(ctx context.Context, fd int) (bundle.Bundle, error) {
		var stat syscall.Stat_t
		if err := syscall.Fstat(fd, &stat); err != nil {
			return bundle.Bundle{}, err
		}
		if stat.Uid != uint32(os.Geteuid()) || stat.Mode&0o022 != 0 {
			return bundle.Bundle{}, errors.New("delete bundle directory owner or mode refused")
		}
		loadConfig := bundle.LoadConfig
		if runtimeHandler() == api.DedicatedRuntimeHandler {
			loadConfig = bundle.LoadDedicatedConfig
		}
		return loadConfig(ctx, fmt.Sprintf("/proc/self/fd/%d", fd))
	})
	if err != nil {
		return nil, launchError("bundle_invalid", err)
	}
	defer pinned.Close()
	route := currentRoute()
	request := api.DeleteDeadRequest{SandboxID: loaded.SandboxID, TaskID: parsed.taskID, BundleDir: canonical, BundleIdentity: api.BundleIdentity{
		Directory: api.BundleFileIdentity(loaded.Identity.Directory), Config: api.BundleFileIdentity(loaded.Identity.Config), ConfigSHA256: loaded.Identity.ConfigSHA256,
	}}
	response, err := deleteDeadDuringRestart(ctx, route, request)
	if err != nil {
		return nil, err
	}
	if !response.Exit.Confirmed || response.Exit.ExitedAt.IsZero() || response.Exit.Code < 0 || response.SandboxPID < 0 || uint64(response.SandboxPID) > math.MaxUint32 {
		return nil, launchError("delete_response_invalid", api.ErrProtocol)
	}
	at := timestamppb.New(response.Exit.ExitedAt)
	if err := at.CheckValid(); err != nil {
		return nil, launchError("delete_response_invalid", api.ErrProtocol)
	}
	return &taskapi.DeleteResponse{Pid: uint32(response.SandboxPID), ExitStatus: uint32(response.Exit.Code), ExitedAt: at}, nil
}

// A normal Manager restart can outlast containerd's single cleanup invocation.
// Keep the same idempotent identity and the caller's original 4.5s budget; only
// retry an absent/refused socket, one whose queue is full (EAGAIN), an explicit
// UNAVAILABLE response, or a record that cannot be read now, whatever was
// answered before that. Otherwise unknown outcomes, other RPC refusals and
// malformed answers still fail closed.
func deleteDeadDuringRestart(ctx context.Context, route launcherRoute, request api.DeleteDeadRequest) (api.DeleteDeadResponse, error) {
	runtimeDir, socket := route.runtimeDir, route.managerSocket
	recorded := recordedTask{runtimeDir: runtimeDir, key: taskClaimKey(request)}
	var lastFailure error
	for {
		var response api.DeleteDeadResponse
		if err := ctx.Err(); err != nil {
			if lastFailure != nil {
				return response, errors.Join(lastFailure, err)
			}
			return response, launchError("manager_unreachable", err)
		}
		if err := validatePrivateDirectory(runtimeDir); err != nil {
			return response, launchError("manager_unreachable", err)
		}
		// Under placement every attempt chooses its route again: a result
		// recorded for the task, then the Gateway of its assignment if that one
		// answers, and otherwise the placement Manager at manager.sock.
		var retry, refused error
		attempt := request
		attempt.GatewayAssignmentID, attempt.GatewayGeneration = "", ""
		if route.placement {
			answer, done, err := placedDelete(ctx, request, &recorded)
			if errors.Is(err, errPlacedRetry) {
				retry = launchError("manager_unreachable", err)
			} else {
				refused = err
			}
			if done {
				return answer, nil
			}
		}
		if retry == nil && refused == nil {
			response, retry, refused = managerDelete(ctx, runtimeDir, socket, attempt)
		}
		if retry == nil && route.placement {
			// The result can have been recorded since the look above, and stands
			// before whatever was answered, or not, meanwhile.
			answer, done, err := recorded.result()
			if done {
				return answer, nil
			}
			if err != nil {
				retry = launchError("manager_unreachable", err)
			}
		}
		if retry == nil {
			return response, refused
		}
		lastFailure = retry
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return response, errors.Join(retry, ctx.Err())
		case <-timer.C:
		}
	}
}

// managerDelete asks the Manager at socket once. What it fails with is either to
// be tried again (retry) or not (refused).
func managerDelete(ctx context.Context, runtimeDir, socket string, request api.DeleteDeadRequest) (response api.DeleteDeadResponse, retry, refused error) {
	if err := validateManagerSocket(runtimeDir, socket); err != nil {
		failed := launchError("manager_unreachable", err)
		if errors.Is(err, os.ErrNotExist) {
			return response, failed, nil
		}
		return response, nil, failed
	}
	conn, err := dialManager(ctx, socket)
	if err != nil {
		failed := launchError("manager_unreachable", err)
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EAGAIN) {
			return response, failed, nil
		}
		return response, nil, failed
	}
	if err := callManagerOnce(ctx, conn, api.MethodDeleteDead, request, &response, nil); err != nil {
		failed := &LaunchError{Reason: "delete_refused", Err: err, Code: deleteDeadErrorCode(err)}
		if failed.Code == api.CodeUnavailable {
			return response, failed, nil
		}
		return response, nil, failed
	}
	return response, nil, nil
}

// errPlacedRetry asks for the same attempt again after a short wait.
var errPlacedRetry = errors.New("recorded delete result not readable")

// placedDelete is one attempt of a delete under placement, before the placement
// Manager is asked. A confirmed result already recorded for the task is the
// answer. Otherwise the task's own Gateway is asked, when the sandbox's current
// assignment is the task's, and only an answer from it ends the attempt: a
// socket that cannot be validated or reached, and an UNAVAILABLE answer, leave
// the attempt to the placement Manager. Any other refusal by the Gateway is the
// answer, unless a second look finds a recorded result.
func placedDelete(ctx context.Context, request api.DeleteDeadRequest, recorded *recordedTask) (api.DeleteDeadResponse, bool, error) {
	if answer, done, err := recorded.result(); done || err != nil {
		return answer, done, err
	}
	var response api.DeleteDeadResponse
	runtimeDir := recorded.runtimeDir
	assignment, err := placement.LoadSandboxAssignment(filepath.Join(runtimeDir, "assignments"), runtimeDir, request.SandboxID)
	if err != nil || !recorded.madeUnder(assignment) {
		return response, false, nil
	}
	if _, err := validateAssignmentSocket(runtimeDir, assignment); err != nil {
		return response, false, nil
	}
	conn, err := dialManager(ctx, assignment.SocketPath)
	if err != nil {
		return response, false, nil
	}
	if _, err := validateAssignmentSocket(runtimeDir, assignment); err != nil {
		conn.Close()
		return response, false, nil
	}
	attempt := request
	attempt.GatewayAssignmentID, attempt.GatewayGeneration = assignment.AssignmentID, assignment.GatewayGeneration
	err = callManagerOnce(ctx, conn, api.MethodDeleteDead, attempt, &response, nil)
	if err == nil {
		return response, true, nil
	}
	failed := &LaunchError{Reason: "delete_refused", Err: err, Code: deleteDeadErrorCode(err)}
	if failed.Code != api.CodeUnavailable {
		return api.DeleteDeadResponse{}, false, failed
	}
	return api.DeleteDeadResponse{}, false, nil
}

func taskClaimKey(request api.DeleteDeadRequest) placement.TaskClaimKey {
	return placement.TaskClaimKey{SandboxID: request.SandboxID, TaskID: request.TaskID, BundleDir: request.BundleDir, Bundle: bundle.Identity{
		Directory:    bundle.FileIdentity(request.BundleIdentity.Directory),
		Config:       bundle.FileIdentity(request.BundleIdentity.Config),
		ConfigSHA256: request.BundleIdentity.ConfigSHA256,
	}}
}

// recordedTask is what the records say of the task a delete launcher is for. The
// first assignment it sees is the task's to the end: the one the task's claim
// names, or without a claim the sandbox's current one. When the sandbox has been
// assigned anew since, the same bundle can have been claimed again, for another
// task.
type recordedTask struct {
	runtimeDir string
	key        placement.TaskClaimKey
	assignment placement.SandboxAssignment // zero until one is seen
}

// madeUnder reports whether assignment is the task's; the first one it is asked
// about is.
func (t *recordedTask) madeUnder(assignment placement.SandboxAssignment) bool {
	if t.assignment == (placement.SandboxAssignment{}) {
		t.assignment = assignment
	}
	return t.assignment == assignment
}

// result is the result recorded for the Delete of the task, if there is one; a
// file which is not a record counts as none. On errPlacedRetry one may be there
// that cannot be read now: the first one written stands, so nothing else may
// answer before it is read.
func (t *recordedTask) result() (api.DeleteDeadResponse, bool, error) {
	assignmentsDir := filepath.Join(t.runtimeDir, "assignments")
	var result placement.TaskDeleteResult
	claim, err := placement.LoadTaskClaim(assignmentsDir, t.runtimeDir, t.key)
	if err == nil {
		if !t.madeUnder(claim.Assignment) {
			return api.DeleteDeadResponse{}, false, nil
		}
		result, err = placement.LoadTaskDeleteResult(assignmentsDir, t.runtimeDir, claim)
	}
	switch {
	case err == nil:
		return api.DeleteDeadResponse{
			Exit:       api.Exit{Code: int32(result.ExitCode), ExitedAt: result.ExitedAt, Confirmed: true},
			SandboxPID: int(result.PID),
		}, true, nil
	case placement.NotTaskRecord(err):
		return api.DeleteDeadResponse{}, false, nil
	}
	return api.DeleteDeadResponse{}, false, errPlacedRetry
}

// Manager errors can keep their wire code with or without the client wrapper.
func deleteDeadErrorCode(err error) string {
	var coded *rpcCodeError
	if errors.As(err, &coded) {
		return coded.code
	}
	var remote api.RemoteError
	if errors.As(err, &remote) {
		return remote.Code
	}
	return ""
}
