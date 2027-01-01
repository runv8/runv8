//go:build linux && amd64

package wiring

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/runv8/runv8/internal/adapters/linux/egress"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/roles/manager"
	"github.com/runv8/runv8/internal/adapters/settings"
	"github.com/runv8/runv8/internal/adapters/settings/timing"
	"golang.org/x/sys/unix"
)

const installedConfigPath = settings.InstalledConfigPath

var errInvalidConfigFile = settings.ErrInvalidConfigFile

type configFile = settings.File

// changedSettings names the values a config file sets that are not at their
// defaults in options, comma separated, "" when all are.
func changedSettings(options managerOptions) string {
	defaults := defaultManagerOptions()
	var names []string
	for _, setting := range []struct {
		name             string
		value, byDefault uint64
	}{
		{"host.memory", options.hostMemoryMaxBytes, defaults.hostMemoryMaxBytes},
		{"host.overhead", options.hostOverheadBytes, defaults.hostOverheadBytes},
		{"container.heap", options.containerHeapBytes, defaults.containerHeapBytes},
		{"host.rss_admission_limit", options.rssAdmissionThresholdBytes, defaults.rssAdmissionThresholdBytes},
		{"fetch.response_body", options.fetchResponseBodyBytes, defaults.fetchResponseBodyBytes},
		{"fetch.requests_per_call", options.fetchRequestsPerCall, defaults.fetchRequestsPerCall},
		{"fetch.concurrent_requests_per_call", options.fetchConcurrentRequests, defaults.fetchConcurrentRequests},
		{"request.max_timers", options.maxTimers, defaults.maxTimers},
		{"bindings.file_bytes", options.bindingFileBytes, defaults.bindingFileBytes},
		{"bindings.name_bytes", options.bindingNameBytes, defaults.bindingNameBytes},
		{"bindings.key_bytes", options.bindingKeyBytes, defaults.bindingKeyBytes},
		{"bindings.volume_bytes", options.bindingVolumeBytes, defaults.bindingVolumeBytes},
		{"bindings.concurrent_reads", options.bindingConcurrentReads, defaults.bindingConcurrentReads},
		{"bindings.copy_chunk_bytes", options.bindingCopyChunkBytes, defaults.bindingCopyChunkBytes},
		{"bindings.read_overhead", options.bindingReadOverhead, defaults.bindingReadOverhead},
		{"bindings.read_retries", options.bindingReadRetries, defaults.bindingReadRetries},
		{"diagnostics.binding_name_bytes", options.bindingDiagnosticNameBytes, defaults.bindingDiagnosticNameBytes},
		{"http.manager_response_bytes", options.managerResponseBytes, defaults.managerResponseBytes},
		{"manager.max_launch_connections", options.maxLaunchConnections, defaults.maxLaunchConnections},
		{"placement.max_activations", options.maxActivations, defaults.maxActivations},
	} {
		if setting.value != setting.byDefault {
			names = append(names, setting.name)
		}
	}
	if options.kubeletRoot != defaults.kubeletRoot {
		names = append(names, "kubelet.root")
	}
	names = append(names, options.times.Changed()...)
	return strings.Join(names, ",")
}

// applyConfigValues puts the values the file writes into options. The Host memory is cut
// down to whole pages, as the kernel keeps memory.max, so that every use of it
// has the same value.
func applyConfigValues(f configFile, options *managerOptions) {
	if f.HostMemory != nil {
		options.hostMemoryMaxBytes = wholePages(*f.HostMemory)
	}
	if f.HostOverhead != nil {
		options.hostOverheadBytes = *f.HostOverhead
	}
	if f.ContainerHeap != nil {
		options.containerHeapBytes = *f.ContainerHeap
	}
	if f.RSSLimit != nil {
		options.rssAdmissionThresholdBytes = *f.RSSLimit
	}
	if f.FetchResponseBody != nil {
		options.fetchResponseBodyBytes = *f.FetchResponseBody
	}
	if f.FetchRequests != nil {
		options.fetchRequestsPerCall = *f.FetchRequests
	}
	if f.FetchConcurrentRequests != nil {
		options.fetchConcurrentRequests = *f.FetchConcurrentRequests
	}
	if f.MaxTimers != nil {
		options.maxTimers = *f.MaxTimers
	}
	if f.BindingFileBytes != nil {
		options.bindingFileBytes = *f.BindingFileBytes
	}
	if f.BindingNameBytes != nil {
		options.bindingNameBytes = *f.BindingNameBytes
	}
	if f.BindingKeyBytes != nil {
		options.bindingKeyBytes = *f.BindingKeyBytes
	}
	if f.BindingVolumeBytes != nil {
		options.bindingVolumeBytes = *f.BindingVolumeBytes
	}
	if f.BindingConcurrentReads != nil {
		options.bindingConcurrentReads = *f.BindingConcurrentReads
	}
	if f.BindingCopyChunkBytes != nil {
		options.bindingCopyChunkBytes = *f.BindingCopyChunkBytes
	}
	if f.BindingReadOverhead != nil {
		options.bindingReadOverhead = *f.BindingReadOverhead
	}
	if f.BindingReadRetries != nil {
		options.bindingReadRetries = *f.BindingReadRetries
	}
	if f.BindingDiagnosticNameBytes != nil {
		options.bindingDiagnosticNameBytes = *f.BindingDiagnosticNameBytes
	}
	if f.ManagerResponseBytes != nil {
		options.managerResponseBytes = *f.ManagerResponseBytes
	}
	if f.MaxLaunchConnections != nil {
		options.maxLaunchConnections = *f.MaxLaunchConnections
	}
	if f.MaxActivations != nil {
		options.maxActivations = *f.MaxActivations
	}
	if f.KubeletRoot != nil {
		options.kubeletRoot = *f.KubeletRoot
	}
	options.times = timing.With(f.Times)
}

// checkTimes judges the times in force: their ranges and how they go together.
func checkTimes(times timing.Times) error {
	err := times.Check()
	var refused *timing.Error
	if errors.As(err, &refused) {
		return &managerOptionError{option: refused.Setting, cause: fmt.Errorf("%w: %w", errInvalidConfigFile, err)}
	}
	return err
}

func wholePages(size uint64) uint64 { return size - size%uint64(os.Getpagesize()) }

// refusedConfigFile is the refusal of the config file at path: it names a key of
// the file, or else --config-file.
func refusedConfigFile(path string, err error) error {
	var option *managerOptionError
	if !errors.As(err, &option) {
		var fromFile *settings.OptionError
		if errors.As(err, &fromFile) {
			err = &managerOptionError{option: fromFile.Option, cause: err}
		} else {
			err = &managerOptionError{option: "--config-file", cause: err}
		}
	}
	return fmt.Errorf("config file %s: %w", path, err)
}

// applySettings reads the config file at options.configFile and judges it
// (settleSettings). It also returns the file as read.
func applySettings(options managerOptions, mustExist bool) (managerOptions, configFile, error) {
	var file configFile
	if options.configFile != "" {
		var err error
		file, err = settings.ReadFile(options.configFile, runtimeDirectories(options.runtimeDir), mustExist)
		if err != nil {
			return managerOptions{}, configFile{}, refusedConfigFile(options.configFile, err)
		}
	}
	settled, err := settleSettings(options, file, options.configFile)
	if err != nil {
		return managerOptions{}, configFile{}, err
	}
	return settled, file, nil
}

// settleSettings returns options with each value a config file can set as it is
// in force: the argument's or that of file, else the default. path is where file
// is from, "" for no file. It is the one judgement of those values, made by the
// start of every Manager and by --check-config: of the file and the arguments
// together, and of the file by itself.
func settleSettings(options managerOptions, file configFile, path string) (managerOptions, error) {
	refuse := func(err error) (managerOptions, error) {
		return managerOptions{}, err
	}
	alone := options
	alone.hostMemoryArg = nil
	applyConfigValues(file, &alone)
	merged := alone
	if argument := options.hostMemoryArg; argument != nil {
		if file.HostMemory != nil && *file.HostMemory != *argument {
			return refuse(&managerOptionError{option: "--host-memory-max-bytes", cause: fmt.Errorf("%w: --host-memory-max-bytes is %d and host.memory in %s is %d: write one of them, or the same value in both", errInvalidConfigFile, *argument, path, *file.HostMemory)})
		}
		merged.hostMemoryArg = argument
		merged.hostMemoryMaxBytes = wholePages(*argument)
	}
	if err := checkHostMemory(merged, file); err != nil {
		if path != "" {
			err = fmt.Errorf("with config file %s: %w", path, err)
		}
		return refuse(err)
	}
	// The file is also read where the arguments of this Manager are not.
	if path != "" {
		if err := checkHostMemory(alone, file); err != nil {
			return refuse(fmt.Errorf("config file %s does not pass without the arguments: write the value of --host-memory-max-bytes in it, as host.memory: %w", path, err))
		}
	}
	// Times, fetch room and binding limits have no argument overrides. A refusal
	// of any of these applies to the file as well as the merged settings.
	if err := checkTimes(merged.times); err != nil {
		return refuse(refusedConfigFile(path, err))
	}
	if err := settleBindingLimits(&merged); err != nil {
		return refuse(refusedConfigFile(path, err))
	}
	merged.configContent = file.Content()
	return merged, nil
}

// settleBindingLimits checks the room for one read and the Manager's per-road
// resources before any of the config file's numbers are narrowed.
func settleBindingLimits(options *managerOptions) error {
	refuse := func(option string, cause error) error {
		return &managerOptionError{option: option, cause: fmt.Errorf("%w: %s: %w", errInvalidConfigFile, option, cause)}
	}
	for _, setting := range []struct {
		name       string
		value, max uint64
	}{
		// Linux's NAME_MAX applies to path components. openat2 counts the
		// trailing NUL in PATH_MAX, and the F wire lengths are uint16.
		{"bindings.name_bytes", options.bindingNameBytes, min(unix.NAME_MAX, math.MaxUint16)},
		{"bindings.key_bytes", options.bindingKeyBytes, min(unix.PathMax-1, math.MaxUint16)},
		{"bindings.volume_bytes", options.bindingVolumeBytes, unix.NAME_MAX},
		{"diagnostics.binding_name_bytes", options.bindingDiagnosticNameBytes, diag.MaxLine},
	} {
		if setting.value == 0 || setting.value > setting.max {
			return refuse(setting.name, fmt.Errorf("want 1 to %d bytes, got %d", setting.max, setting.value))
		}
	}
	if err := options.podBindingLimits().CheckDiagnosticBytes(diag.MaxLine); err != nil {
		return &managerOptionError{option: "diagnostics.binding_name_bytes", cause: fmt.Errorf("%w: %w", errInvalidConfigFile, err)}
	}
	room := manager.MaxBindingReadBytes(options.fetchResponseBodyBytes)
	names := options.bindingNameBytes + options.bindingKeyBytes
	overhead := options.bindingReadOverhead
	if overhead < egress.FileRequestOverhead {
		return refuse("bindings.read_overhead", fmt.Errorf("want at least %d bytes for the fixed part of a read request, got %d", egress.FileRequestOverhead, overhead))
	}
	if names >= room || overhead >= room-names {
		return refuse("bindings.read_overhead", fmt.Errorf("the overhead, name and key must leave room for a positive file size within %d bytes", room))
	}
	maxFile := room - names - overhead
	file := options.bindingFileBytes
	if file == 0 || file > maxFile {
		return refuse("bindings.file_bytes", fmt.Errorf("want 1 to %d bytes with the configured fetch room, name, key and overhead, got %d", maxFile, file))
	}
	if options.bindingCopyChunkBytes == 0 {
		return refuse("bindings.copy_chunk_bytes", errors.New("want a positive byte size"))
	}
	// The fetch room bound also fits Rust's file buffer and V8's string
	// range. In Go, one extra byte detects growth beyond the stated size.
	maxCopy := file + 1
	chunk := min(options.bindingCopyChunkBytes, maxCopy)
	page := uint64(os.Getpagesize())
	copyPages := maxCopy + (page-maxCopy%page)%page
	// openBinding can hold the root, volume, source and memfd together.
	const fdsPerRead = 4
	reads := options.bindingConcurrentReads
	if reads > math.MaxInt64/fdsPerRead {
		return refuse("bindings.concurrent_reads", errors.New("too many file descriptors per road for a signed 64-bit count"))
	}
	if copyPages > math.MaxInt64-chunk || reads > math.MaxInt64/(copyPages+chunk) {
		return refuse("bindings.concurrent_reads", errors.New("the combined copy buffers per road exceed a signed 64-bit byte count"))
	}
	options.bindingEffectiveCopyChunkBytes = int(chunk)
	options.bindingRoadRequestBytes = egress.RoadRequestBytes(uint32(options.bindingNameBytes), uint32(options.bindingKeyBytes))
	return nil
}

func (options managerOptions) podBindingLimits() bundle.BindingLimits {
	return bundle.BindingLimits{
		NameBytes:           int(options.bindingNameBytes),
		VolumeBytes:         int(options.bindingVolumeBytes),
		DiagnosticNameBytes: int(options.bindingDiagnosticNameBytes),
	}
}

// CheckConfig checks the named file and prints the settings if --check-config was given.
func CheckConfig(args []string) (requested bool, err error) {
	options, requested, err := checkConfigArguments(args)
	if requested && err == nil {
		err = checkConfig(options, os.Stdout)
	}
	return requested, err
}

// checkConfigArguments takes --check-config=FILE and, besides it, only what
// changes the judgement of the file: the arguments that set a value a config
// file can set, and --placement. requested says --check-config is there.
func checkConfigArguments(args []string) (options managerOptions, requested bool, err error) {
	for _, arg := range args {
		if arg == "--check-config" || strings.HasPrefix(arg, "--check-config=") {
			requested = true
		}
	}
	if !requested {
		return managerOptions{}, false, nil
	}
	options = defaultManagerOptions()
	usage := errors.New("--check-config=FILE takes one file and, besides it, only --host-memory-max-bytes and --placement, each once")
	var memory *string
	for index := 0; index < len(args); index++ {
		name, value, hasValue := strings.Cut(args[index], "=")
		switch {
		case name == "--check-config" && value != "" && options.configFile == "":
			options.configFile = value
		case name == "--placement" && !hasValue && !options.placement:
			options.placement = true
		case name == "--host-memory-max-bytes" && memory == nil:
			if !hasValue {
				if index+1 == len(args) {
					return options, true, usage
				}
				index++
				value = args[index]
			}
			memory = &value
		default:
			return options, true, usage
		}
	}
	if memory != nil {
		parsed, err := parseHostMemory(*memory, options.placement)
		if err != nil {
			return options, true, err
		}
		options.hostMemoryArg = &parsed
	}
	return options, true, nil
}

// checkConfig judges the config file at options.configFile as a start would, and
// writes to out each value in force and where it is from. The file must be
// there. It starts nothing and touches no runtime directory, lock or journal.
func checkConfig(options managerOptions, out io.Writer) error {
	settled, file, err := applySettings(options, true)
	if err != nil {
		return err
	}
	table := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	row := func(name string, value uint64, from string) {
		fmt.Fprintf(table, "%s\t%d\t%s\n", name, value, from)
	}
	fmt.Fprint(table, "SETTING\tVALUE\tFROM\n")
	from := func(written bool) string {
		if written {
			return "file"
		}
		return "default"
	}
	memoryFrom, memoryWritten := from(file.HostMemory != nil), file.HostMemory
	if settled.hostMemoryArg != nil {
		memoryFrom, memoryWritten = "argument", settled.hostMemoryArg
		if file.HostMemory != nil {
			memoryFrom = "file and argument"
		}
	}
	if memoryWritten != nil && *memoryWritten != settled.hostMemoryMaxBytes {
		memoryFrom += ", cut to whole pages"
	}
	row("host.memory", settled.hostMemoryMaxBytes, memoryFrom)
	row("host.overhead", settled.hostOverheadBytes, from(file.HostOverhead != nil))
	row("container.heap", settled.containerHeapBytes, from(file.ContainerHeap != nil))
	row("host.rss_admission_limit", settled.rssAdmissionThresholdBytes, from(file.RSSLimit != nil))
	row("fetch.response_body", settled.fetchResponseBodyBytes, from(file.FetchResponseBody != nil))
	row("fetch.requests_per_call", settled.fetchRequestsPerCall, from(file.FetchRequests != nil))
	row("fetch.concurrent_requests_per_call", settled.fetchConcurrentRequests, from(file.FetchConcurrentRequests != nil))
	row("request.max_timers", settled.maxTimers, from(file.MaxTimers != nil))
	row("bindings.file_bytes", settled.bindingFileBytes, from(file.BindingFileBytes != nil))
	row("bindings.name_bytes", settled.bindingNameBytes, from(file.BindingNameBytes != nil))
	row("bindings.key_bytes", settled.bindingKeyBytes, from(file.BindingKeyBytes != nil))
	row("bindings.volume_bytes", settled.bindingVolumeBytes, from(file.BindingVolumeBytes != nil))
	row("bindings.concurrent_reads", settled.bindingConcurrentReads, from(file.BindingConcurrentReads != nil))
	row("bindings.copy_chunk_bytes", settled.bindingCopyChunkBytes, from(file.BindingCopyChunkBytes != nil))
	row("bindings.read_overhead", settled.bindingReadOverhead, from(file.BindingReadOverhead != nil))
	row("bindings.read_retries", settled.bindingReadRetries, from(file.BindingReadRetries != nil))
	row("diagnostics.binding_name_bytes", settled.bindingDiagnosticNameBytes, from(file.BindingDiagnosticNameBytes != nil))
	row("http.manager_response_bytes", settled.managerResponseBytes, from(file.ManagerResponseBytes != nil))
	row("manager.max_launch_connections", settled.maxLaunchConnections, from(file.MaxLaunchConnections != nil))
	row("placement.max_activations", settled.maxActivations, from(file.MaxActivations != nil))
	fmt.Fprintf(table, "kubelet.root\t%s\t%s\n", settled.kubeletRoot, from(file.KubeletRoot != nil))
	for index, setting := range timing.Settings {
		fmt.Fprintf(table, "%s\t%s\t%s\n", setting.Name, *setting.Of(&settled.times), from(file.Times[index] != nil))
	}
	row("RSS at which a shared Host takes no container", min(settled.rssAdmissionThresholdBytes, settled.hostMemoryMaxBytes-settled.containerHeapBytes),
		"formula: min(host.rss_admission_limit, host.memory - container.heap)")
	row("least memory limit of a dedicated Pod", manager.LeastHostMemory(budgetLimits(settled)),
		"formula: host.overhead + container.heap, in whole pages")
	row("effective binding copy chunk bytes", uint64(settled.bindingEffectiveCopyChunkBytes),
		"formula: min(bindings.copy_chunk_bytes, bindings.file_bytes + 1)")
	row("binding road request bytes", uint64(settled.bindingRoadRequestBytes),
		"formula: largest encoded fetch or binding request")
	return table.Flush()
}
