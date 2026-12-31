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

	"github.com/runv8/runv8/internal/manager"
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
	} {
		if setting.value != setting.byDefault {
			names = append(names, setting.name)
		}
	}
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
}

// configValue is one key of the config file: how its value is read and where it
// goes.
type configValue struct {
	read func(any) (uint64, error)
	into **uint64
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

// requestCount reads fetch.requests_per_call: a whole number from 1 that fits
// the 32 bits it is passed to the Host in.
func requestCount(value any) (uint64, error) {
	if number, ok := value.(json.Number); ok {
		if count, err := strconv.ParseUint(number.String(), 10, 32); err == nil && count > 0 {
			return count, nil
		}
	}
	return 0, fmt.Errorf("want a whole number from 1 to %d", uint32(math.MaxUint32))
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
	size := func(into **uint64) configValue { return configValue{byteSize, into} }
	// section reads the object of one group of keys.
	section := func(name string, values map[string]configValue) error {
		err := readJSONObject(decoder, func(key string) error {
			target, known := values[key]
			if !known {
				return errors.New("unknown key")
			}
			value, err := decoder.Token()
			if err != nil {
				return err
			}
			read, err := target.read(value)
			if err != nil {
				return err
			}
			*target.into = &read
			return nil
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
			return section(key, map[string]configValue{"response_body": {responseBodySize, &config.fetchResponseBody}, "requests_per_call": {requestCount, &config.fetchRequests}})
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
	merged.configContent = file.content()
	return merged, nil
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
	row("RSS at which a shared Host takes no container", min(settled.rssAdmissionThresholdBytes, settled.hostMemoryMaxBytes-settled.containerHeapBytes),
		"formula: min(host.rss_admission_limit, host.memory - container.heap)")
	row("least memory limit of a dedicated Pod", manager.LeastHostMemory(budgetLimits(settled)),
		"formula: host.overhead + container.heap, in whole pages")
	return table.Flush()
}
