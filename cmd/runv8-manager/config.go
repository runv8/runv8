//go:build linux && amd64

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/egress"
	"github.com/runv8/runv8/internal/manager"
	"github.com/runv8/runv8/internal/timing"
	"golang.org/x/sys/unix"
)

// installedConfigPath is the config file the units name (--config-file).
const installedConfigPath = "/etc/runv8/config.json"

const maxConfigBytes = 64 << 10

// errInvalidConfigFile marks every refusal of the config file and of what it and
// the arguments say together.
var errInvalidConfigFile = errors.New("invalid config file")

// emptyConfig is the content of a config file that writes nothing: what a
// Manager publishes where it read no file.
const emptyConfig = `{"version":1}`

// configFile is what a config file sets; a nil value is one it does not write.
type configFile struct {
	hostMemory, hostOverhead, containerHeap, rssLimit *uint64
	fetchResponseBody, fetchRequests                  *uint64
	fetchConcurrentRequests, maxTimers                *uint64
	managerResponseBytes                              *uint64
	maxLaunchConnections, maxActivations              *uint64
	kubeletRoot                                       *string
	times                                             timing.Written

	bindingFileBytes, bindingNameBytes, bindingKeyBytes *uint64
	bindingVolumeBytes, bindingConcurrentReads          *uint64
	bindingCopyChunkBytes, bindingReadOverhead          *uint64
	bindingReadRetries, bindingDiagnosticNameBytes      *uint64

	// data is what was read of the file, nil where none was.
	data []byte
}

// content is the bytes that the values of f come from.
func (f configFile) content() []byte {
	if f.data == nil {
		return []byte(emptyConfig)
	}
	return f.data
}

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

// apply puts the values the file writes into options. The Host memory is cut
// down to whole pages, as the kernel keeps memory.max, so that every use of it
// has the same value.
func (f configFile) apply(options *managerOptions) {
	if f.hostMemory != nil {
		options.hostMemoryMaxBytes = wholePages(*f.hostMemory)
	}
	if f.hostOverhead != nil {
		options.hostOverheadBytes = *f.hostOverhead
	}
	if f.containerHeap != nil {
		options.containerHeapBytes = *f.containerHeap
	}
	if f.rssLimit != nil {
		options.rssAdmissionThresholdBytes = *f.rssLimit
	}
	if f.fetchResponseBody != nil {
		options.fetchResponseBodyBytes = *f.fetchResponseBody
	}
	if f.fetchRequests != nil {
		options.fetchRequestsPerCall = *f.fetchRequests
	}
	if f.fetchConcurrentRequests != nil {
		options.fetchConcurrentRequests = *f.fetchConcurrentRequests
	}
	if f.maxTimers != nil {
		options.maxTimers = *f.maxTimers
	}
	if f.bindingFileBytes != nil {
		options.bindingFileBytes = *f.bindingFileBytes
	}
	if f.bindingNameBytes != nil {
		options.bindingNameBytes = *f.bindingNameBytes
	}
	if f.bindingKeyBytes != nil {
		options.bindingKeyBytes = *f.bindingKeyBytes
	}
	if f.bindingVolumeBytes != nil {
		options.bindingVolumeBytes = *f.bindingVolumeBytes
	}
	if f.bindingConcurrentReads != nil {
		options.bindingConcurrentReads = *f.bindingConcurrentReads
	}
	if f.bindingCopyChunkBytes != nil {
		options.bindingCopyChunkBytes = *f.bindingCopyChunkBytes
	}
	if f.bindingReadOverhead != nil {
		options.bindingReadOverhead = *f.bindingReadOverhead
	}
	if f.bindingReadRetries != nil {
		options.bindingReadRetries = *f.bindingReadRetries
	}
	if f.bindingDiagnosticNameBytes != nil {
		options.bindingDiagnosticNameBytes = *f.bindingDiagnosticNameBytes
	}
	if f.managerResponseBytes != nil {
		options.managerResponseBytes = *f.managerResponseBytes
	}
	if f.maxLaunchConnections != nil {
		options.maxLaunchConnections = *f.maxLaunchConnections
	}
	if f.maxActivations != nil {
		options.maxActivations = *f.maxActivations
	}
	if f.kubeletRoot != nil {
		options.kubeletRoot = *f.kubeletRoot
	}
	options.times = timing.With(f.times)
}

// configValue is one key of the config file: how its value is read and, once
// read, put in its place.
type configValue struct {
	set func(any) error
}

// configInto is the configValue read by read and kept in into.
func configInto[T any](read func(any) (T, error), into **T) configValue {
	return configValue{func(value any) error {
		taken, err := read(value)
		if err != nil {
			return err
		}
		*into = &taken
		return nil
	}}
}

// directoryPath reads kubelet.root: the absolute path of a directory, written
// without ".", ".." or a repeated or trailing "/", and not "/" itself. It is
// compared with the paths the container runtime writes.
func directoryPath(value any) (string, error) {
	text, ok := value.(string)
	if !ok || !validManagerOptionPath(text) || text == "/" || !utf8.ValidString(text) {
		return "", errors.New("want a clean absolute path other than /")
	}
	return text, nil
}

// responseBodySize reads fetch.response_body: a size from 1 to what one
// container can take of the room of fetch() of a shared Host.
func responseBodySize(value any) (uint64, error) {
	size, err := byteSize(value)
	if err == nil && (size == 0 || size > manager.MaxFetchResponseBody) {
		err = fmt.Errorf("want 1 to %d bytes (%d MiB), not %d: the room of fetch() of a shared Host is 224 MiB, and a body that comes without a length can need twice this setting there", manager.MaxFetchResponseBody, manager.MaxFetchResponseBody>>20, size)
	}
	return size, err
}

// managerResponseSize accepts room for at least one full result, within the
// signed byte counts used by the Manager.
func managerResponseSize(value any) (uint64, error) {
	size, err := byteSize(value)
	if err == nil && (size < uint64(manager.MinManagerResponseBytes) || size > math.MaxInt64) {
		err = fmt.Errorf("want %d to %d bytes, not %d", manager.MinManagerResponseBytes, int64(math.MaxInt64), size)
	}
	return size, err
}

// countLimit reads a whole number from 1 that fits the 32 bits it is passed
// to the Host in.
func countLimit(value any) (uint64, error) {
	return positiveCount(value, math.MaxUint32)
}

// listenerLimit uses the config file's 32-bit count range and fits the int
// used for a channel's capacity.
func listenerLimit(value any) (uint64, error) {
	return positiveCount(value, min(math.MaxUint32, math.MaxInt))
}

func positiveCount(value any, max uint64) (uint64, error) {
	return wholeCount(value, 1, max)
}

func wholeCount(value any, first, last uint64) (uint64, error) {
	if number, ok := value.(json.Number); ok {
		if count, err := strconv.ParseUint(number.String(), 10, 64); err == nil && count >= first && count <= last {
			return count, nil
		}
	}
	return 0, fmt.Errorf("want a whole number from %d to %d", first, last)
}

func bindingRetryCount(value any) (uint64, error) {
	return wholeCount(value, 0, math.MaxUint32)
}

// timeValue reads a time: a string such as "30s", "1m30s" or "500ms", of whole
// milliseconds that fit the 32 bits it is passed on in.
func timeValue(value any) (time.Duration, error) {
	text, ok := value.(string)
	if !ok {
		return 0, errors.New(timing.WantText)
	}
	return timing.Parse(text)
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

// parseConfig reads the content of a config file: "version", which must be 1,
// and what it sets, each optional. Anything else is refused, and so are a key
// written twice and null. A size of 0 is read as 0.
func parseConfig(data []byte) (configFile, error) {
	var config configFile
	if len(bytes.TrimSpace(data)) == 0 {
		return config, fmt.Errorf("%w: the file is empty", errInvalidConfigFile)
	}
	// One JSON value and nothing after it.
	if !json.Valid(data) {
		return config, fmt.Errorf("%w: not one valid JSON value", errInvalidConfigFile)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	size := func(into **uint64) configValue { return configInto(byteSize, into) }
	// section reads the object of one group of keys.
	section := func(name string, values map[string]configValue) error {
		// The times of this object, besides values.
		for index, setting := range timing.Settings {
			if object, key, _ := strings.Cut(setting.Name, "."); object == name {
				values[key] = configInto(timeValue, &config.times[index])
			}
		}
		err := readJSONObject(decoder, func(key string) error {
			target, known := values[key]
			if !known {
				return errors.New("unknown key")
			}
			value, err := decoder.Token()
			if err != nil {
				return err
			}
			return target.set(value)
		})
		var atKey *jsonKeyError
		if errors.As(err, &atKey) {
			full := name + "." + atKey.key
			return &managerOptionError{option: full, cause: fmt.Errorf("%q: %w", full, atKey.cause)}
		}
		if err != nil {
			// The file is valid JSON: its value is of another kind.
			return fmt.Errorf("%q must be an object", name)
		}
		return nil
	}
	versionOne := false
	err := readJSONObject(decoder, func(key string) error {
		switch key {
		case "version":
			versionOne = true
			return readVersion(decoder)
		case "host":
			return section(key, map[string]configValue{"memory": size(&config.hostMemory), "overhead": size(&config.hostOverhead), "rss_admission_limit": size(&config.rssLimit)})
		case "container":
			return section(key, map[string]configValue{"heap": size(&config.containerHeap)})
		case "fetch":
			return section(key, map[string]configValue{
				"response_body":                configInto(responseBodySize, &config.fetchResponseBody),
				"requests_per_call":            configInto(countLimit, &config.fetchRequests),
				"concurrent_requests_per_call": configInto(countLimit, &config.fetchConcurrentRequests),
			})
		case "bindings":
			return section(key, map[string]configValue{
				"file_bytes":       size(&config.bindingFileBytes),
				"name_bytes":       size(&config.bindingNameBytes),
				"key_bytes":        size(&config.bindingKeyBytes),
				"volume_bytes":     size(&config.bindingVolumeBytes),
				"concurrent_reads": configInto(listenerLimit, &config.bindingConcurrentReads),
				"copy_chunk_bytes": size(&config.bindingCopyChunkBytes),
				"read_overhead":    size(&config.bindingReadOverhead),
				"read_retries":     configInto(bindingRetryCount, &config.bindingReadRetries),
			})
		case "diagnostics":
			return section(key, map[string]configValue{"binding_name_bytes": size(&config.bindingDiagnosticNameBytes)})
		case "kubelet":
			return section(key, map[string]configValue{"root": configInto(directoryPath, &config.kubeletRoot)})
		case "request":
			return section(key, map[string]configValue{"max_timers": configInto(countLimit, &config.maxTimers)})
		case "manager":
			return section(key, map[string]configValue{"max_launch_connections": configInto(listenerLimit, &config.maxLaunchConnections)})
		case "placement":
			return section(key, map[string]configValue{"max_activations": configInto(listenerLimit, &config.maxActivations)})
		case "http":
			return section(key, map[string]configValue{"manager_response_bytes": configInto(managerResponseSize, &config.managerResponseBytes)})
		case "transport":
			return section(key, map[string]configValue{})
		}
		return fmt.Errorf("unknown key %q", key)
	})
	if err != nil {
		// The innermost key at fault is the one to name.
		var inner *managerOptionError
		var atKey *jsonKeyError
		if !errors.As(err, &inner) && errors.As(err, &atKey) {
			err = &managerOptionError{option: atKey.key, cause: atKey.cause}
		}
		return configFile{}, fmt.Errorf("%w: %w", errInvalidConfigFile, err)
	}
	if !versionOne {
		return configFile{}, fmt.Errorf("%w: %w", errInvalidConfigFile, &managerOptionError{option: "version", cause: errors.New("version 1 is required")})
	}
	return config, nil
}

// byteSize reads a size: a whole number of bytes, or a string of a whole number
// followed by Ki, Mi or Gi.
func byteSize(value any) (uint64, error) {
	const want = "want a whole number of bytes, or one in a string with Ki, Mi or Gi"
	switch v := value.(type) {
	case json.Number:
		size, err := strconv.ParseUint(v.String(), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("%s, not %s", want, v)
		}
		return size, nil
	case string:
		for suffix, shift := range map[string]int{"Ki": 10, "Mi": 20, "Gi": 30} {
			digits, found := strings.CutSuffix(v, suffix)
			if !found {
				continue
			}
			count, err := strconv.ParseUint(digits, 10, 64)
			if err != nil || count > math.MaxUint64>>shift {
				break
			}
			return count << shift, nil
		}
		return 0, fmt.Errorf("%s, not %q", want, v)
	case nil:
		return 0, fmt.Errorf("%s, not null", want)
	}
	return 0, errors.New(want)
}

// checkConfigPlace refuses a config file in a runtime directory: a start of the
// Manager that runs there clears it, and a later one would find no file and run
// with the defaults. The directories are this Manager's and those the units give,
// so that --check-config, which names none, judges as a start does. The path is
// judged as written and by where its links lead.
func checkConfigPlace(options managerOptions) error {
	written, err := filepath.Abs(options.configFile)
	if err != nil {
		return err
	}
	// A path that leads to no file is judged as written alone: readConfigFile says
	// what is wrong with it.
	file, noFile := filepath.EvalSymlinks(written)
	for _, directory := range runtimeDirectories(options.runtimeDir) {
		inside := pathWithin(directory, written)
		if noFile == nil && !inside {
			resolved, err := filepath.EvalSymlinks(directory)
			inside = err == nil && pathWithin(resolved, file)
		}
		if inside {
			return fmt.Errorf("%w: it is in the runtime directory %s, which a start clears: keep it elsewhere, such as %s", errInvalidConfigFile, directory, installedConfigPath)
		}
	}
	return nil
}

// absentFromDirectory reports whether the directory of path is there and has
// nothing by the name of path. A directory that is not there, as behind a link
// that leads nowhere, or cannot be opened says nothing of the file: an error.
func absentFromDirectory(path string) (bool, error) {
	directory := filepath.Dir(path)
	fd, err := unix.Open(directory, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return false, &os.PathError{Op: "open", Path: directory, Err: err}
	}
	var metadata unix.Stat_t
	err = unix.Fstatat(fd, filepath.Base(path), &metadata, unix.AT_SYMLINK_NOFOLLOW)
	_ = unix.Close(fd)
	if errors.Is(err, unix.ENOENT) {
		return true, nil
	}
	if err != nil {
		return false, &os.PathError{Op: "fstatat", Path: path, Err: err}
	}
	return false, nil
}

// readConfigFile reads the config file at path: a regular file of root's that no
// one else can write. A link is followed, and the file it leads to is judged.
// Where the directory of path has nothing by its name, the file sets nothing,
// unless it must be there.
func readConfigFile(path string, mustExist bool) (configFile, error) {
	// Opened without blocking and judged by what was opened: a FIFO is not waited for.
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) && !mustExist {
		absent, unknown := absentFromDirectory(path)
		if unknown != nil {
			return configFile{}, fmt.Errorf("%w: whether there is one cannot be told: %w", errInvalidConfigFile, unknown)
		}
		if absent {
			return configFile{}, nil
		}
	}
	if err != nil {
		return configFile{}, &os.PathError{Op: "open", Path: path, Err: err}
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	return readOpenConfig(file, path)
}

// readOpenConfig is readConfigFile for the file already open, at path.
func readOpenConfig(file *os.File, path string) (configFile, error) {
	var metadata unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &metadata); err != nil {
		return configFile{}, &os.PathError{Op: "fstat", Path: path, Err: err}
	}
	if metadata.Mode&unix.S_IFMT != unix.S_IFREG || metadata.Uid != 0 || metadata.Mode&0o022 != 0 {
		return configFile{}, fmt.Errorf("%w: it must be a regular file owned by root that no one else can write", errInvalidConfigFile)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxConfigBytes+1))
	if err != nil {
		return configFile{}, err
	}
	if len(data) > maxConfigBytes {
		return configFile{}, fmt.Errorf("%w: it exceeds 64 KiB", errInvalidConfigFile)
	}
	config, err := parseConfig(data)
	if err != nil {
		return configFile{}, err
	}
	config.data = data
	return config, nil
}

// refusedConfigFile is the refusal of the config file at path: it names a key of
// the file, or else --config-file.
func refusedConfigFile(path string, err error) error {
	var option *managerOptionError
	if !errors.As(err, &option) {
		err = &managerOptionError{option: "--config-file", cause: err}
	}
	return fmt.Errorf("config file %s: %w", path, err)
}

// applySettings reads the config file at options.configFile and judges it
// (settleSettings). It also returns the file as read.
func applySettings(options managerOptions, mustExist bool) (managerOptions, configFile, error) {
	var file configFile
	if options.configFile != "" {
		err := checkConfigPlace(options)
		if err == nil {
			file, err = readConfigFile(options.configFile, mustExist)
		}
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
	file.apply(&alone)
	merged := alone
	if argument := options.hostMemoryArg; argument != nil {
		if file.hostMemory != nil && *file.hostMemory != *argument {
			return refuse(&managerOptionError{option: "--host-memory-max-bytes", cause: fmt.Errorf("%w: --host-memory-max-bytes is %d and host.memory in %s is %d: write one of them, or the same value in both", errInvalidConfigFile, *argument, path, *file.hostMemory)})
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
	merged.configContent = file.content()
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
	memoryFrom, memoryWritten := from(file.hostMemory != nil), file.hostMemory
	if settled.hostMemoryArg != nil {
		memoryFrom, memoryWritten = "argument", settled.hostMemoryArg
		if file.hostMemory != nil {
			memoryFrom = "file and argument"
		}
	}
	if memoryWritten != nil && *memoryWritten != settled.hostMemoryMaxBytes {
		memoryFrom += ", cut to whole pages"
	}
	row("host.memory", settled.hostMemoryMaxBytes, memoryFrom)
	row("host.overhead", settled.hostOverheadBytes, from(file.hostOverhead != nil))
	row("container.heap", settled.containerHeapBytes, from(file.containerHeap != nil))
	row("host.rss_admission_limit", settled.rssAdmissionThresholdBytes, from(file.rssLimit != nil))
	row("fetch.response_body", settled.fetchResponseBodyBytes, from(file.fetchResponseBody != nil))
	row("fetch.requests_per_call", settled.fetchRequestsPerCall, from(file.fetchRequests != nil))
	row("fetch.concurrent_requests_per_call", settled.fetchConcurrentRequests, from(file.fetchConcurrentRequests != nil))
	row("request.max_timers", settled.maxTimers, from(file.maxTimers != nil))
	row("bindings.file_bytes", settled.bindingFileBytes, from(file.bindingFileBytes != nil))
	row("bindings.name_bytes", settled.bindingNameBytes, from(file.bindingNameBytes != nil))
	row("bindings.key_bytes", settled.bindingKeyBytes, from(file.bindingKeyBytes != nil))
	row("bindings.volume_bytes", settled.bindingVolumeBytes, from(file.bindingVolumeBytes != nil))
	row("bindings.concurrent_reads", settled.bindingConcurrentReads, from(file.bindingConcurrentReads != nil))
	row("bindings.copy_chunk_bytes", settled.bindingCopyChunkBytes, from(file.bindingCopyChunkBytes != nil))
	row("bindings.read_overhead", settled.bindingReadOverhead, from(file.bindingReadOverhead != nil))
	row("bindings.read_retries", settled.bindingReadRetries, from(file.bindingReadRetries != nil))
	row("diagnostics.binding_name_bytes", settled.bindingDiagnosticNameBytes, from(file.bindingDiagnosticNameBytes != nil))
	row("http.manager_response_bytes", settled.managerResponseBytes, from(file.managerResponseBytes != nil))
	row("manager.max_launch_connections", settled.maxLaunchConnections, from(file.maxLaunchConnections != nil))
	row("placement.max_activations", settled.maxActivations, from(file.maxActivations != nil))
	fmt.Fprintf(table, "kubelet.root\t%s\t%s\n", settled.kubeletRoot, from(file.kubeletRoot != nil))
	for index, setting := range timing.Settings {
		fmt.Fprintf(table, "%s\t%s\t%s\n", setting.Name, *setting.Of(&settled.times), from(file.times[index] != nil))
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
