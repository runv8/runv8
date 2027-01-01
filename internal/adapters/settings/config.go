//go:build linux && amd64

package settings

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
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/settings/timing"
	"github.com/runv8/runv8/internal/node/domain/hosts"
	"golang.org/x/sys/unix"
)

// InstalledConfigPath is the config file the units name (--config-file).
const InstalledConfigPath = "/etc/runv8/config.json"

const maxConfigBytes = 64 << 10

// ErrInvalidConfigFile marks every refusal of the config file and of what it and
// the arguments say together.
var ErrInvalidConfigFile = errors.New("invalid config file")

// emptyConfig is the content of a config file that writes nothing: what a
// Manager publishes where it read no file.
const emptyConfig = `{"version":1}`

// File is what a config file sets; a nil value is one it does not write.
type File struct {
	HostMemory, HostOverhead, ContainerHeap, RSSLimit *uint64
	FetchResponseBody, FetchRequests                  *uint64
	FetchConcurrentRequests, MaxTimers                *uint64
	ManagerResponseBytes                              *uint64
	MaxLaunchConnections, MaxActivations              *uint64
	KubeletRoot                                       *string
	Times                                             timing.Written

	BindingFileBytes, BindingNameBytes, BindingKeyBytes *uint64
	BindingVolumeBytes, BindingConcurrentReads          *uint64
	BindingCopyChunkBytes, BindingReadOverhead          *uint64
	BindingReadRetries, BindingDiagnosticNameBytes      *uint64

	// data is what was read of the file, nil where none was.
	data []byte
}

// Content is the bytes that the values of f come from.
func (f File) Content() []byte {
	if f.data == nil {
		return []byte(emptyConfig)
	}
	return f.data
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
	if !ok || !ValidPath(text) || text == "/" || !utf8.ValidString(text) {
		return "", errors.New("want a clean absolute path other than /")
	}
	return text, nil
}

// responseBodySize reads fetch.response_body: a size from 1 to what one
// container can take of the room of fetch() of a shared Host.
func responseBodySize(value any) (uint64, error) {
	size, err := byteSize(value)
	if err == nil && (size == 0 || size > hosts.MaxFetchResponseBody) {
		err = fmt.Errorf("want 1 to %d bytes (%d MiB), not %d: the room of fetch() of a shared Host is 224 MiB, and a body that comes without a length can need twice this setting there", hosts.MaxFetchResponseBody, hosts.MaxFetchResponseBody>>20, size)
	}
	return size, err
}

// managerResponseSize accepts room for at least one full result, within the
// signed byte counts used by the Manager.
func managerResponseSize(value any) (uint64, error) {
	const minManagerResponseBytes int64 = hostproto.MaxJSONBytes
	size, err := byteSize(value)
	if err == nil && (size < uint64(minManagerResponseBytes) || size > math.MaxInt64) {
		err = fmt.Errorf("want %d to %d bytes, not %d", minManagerResponseBytes, int64(math.MaxInt64), size)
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

// parseConfig reads the content of a config file: "version", which must be 1,
// and what it sets, each optional. Anything else is refused, and so are a key
// written twice and null. A size of 0 is read as 0.
func parseConfig(data []byte) (File, error) {
	var config File
	if len(bytes.TrimSpace(data)) == 0 {
		return config, fmt.Errorf("%w: the file is empty", ErrInvalidConfigFile)
	}
	// One JSON value and nothing after it.
	if !json.Valid(data) {
		return config, fmt.Errorf("%w: not one valid JSON value", ErrInvalidConfigFile)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	size := func(into **uint64) configValue { return configInto(byteSize, into) }
	// section reads the object of one group of keys.
	section := func(name string, values map[string]configValue) error {
		// The times of this object, besides values.
		for index, setting := range timing.Settings {
			if object, key, _ := strings.Cut(setting.Name, "."); object == name {
				values[key] = configInto(timeValue, &config.Times[index])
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
			return &OptionError{Option: full, Cause: fmt.Errorf("%q: %w", full, atKey.cause)}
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
			return section(key, map[string]configValue{"memory": size(&config.HostMemory), "overhead": size(&config.HostOverhead), "rss_admission_limit": size(&config.RSSLimit)})
		case "container":
			return section(key, map[string]configValue{"heap": size(&config.ContainerHeap)})
		case "fetch":
			return section(key, map[string]configValue{
				"response_body":                configInto(responseBodySize, &config.FetchResponseBody),
				"requests_per_call":            configInto(countLimit, &config.FetchRequests),
				"concurrent_requests_per_call": configInto(countLimit, &config.FetchConcurrentRequests),
			})
		case "bindings":
			return section(key, map[string]configValue{
				"file_bytes":       size(&config.BindingFileBytes),
				"name_bytes":       size(&config.BindingNameBytes),
				"key_bytes":        size(&config.BindingKeyBytes),
				"volume_bytes":     size(&config.BindingVolumeBytes),
				"concurrent_reads": configInto(listenerLimit, &config.BindingConcurrentReads),
				"copy_chunk_bytes": size(&config.BindingCopyChunkBytes),
				"read_overhead":    size(&config.BindingReadOverhead),
				"read_retries":     configInto(bindingRetryCount, &config.BindingReadRetries),
			})
		case "diagnostics":
			return section(key, map[string]configValue{"binding_name_bytes": size(&config.BindingDiagnosticNameBytes)})
		case "kubelet":
			return section(key, map[string]configValue{"root": configInto(directoryPath, &config.KubeletRoot)})
		case "request":
			return section(key, map[string]configValue{"max_timers": configInto(countLimit, &config.MaxTimers)})
		case "manager":
			return section(key, map[string]configValue{"max_launch_connections": configInto(listenerLimit, &config.MaxLaunchConnections)})
		case "placement":
			return section(key, map[string]configValue{"max_activations": configInto(listenerLimit, &config.MaxActivations)})
		case "http":
			return section(key, map[string]configValue{"manager_response_bytes": configInto(managerResponseSize, &config.ManagerResponseBytes)})
		case "transport":
			return section(key, map[string]configValue{})
		}
		return fmt.Errorf("unknown key %q", key)
	})
	if err != nil {
		// The innermost key at fault is the one to name.
		var inner *OptionError
		var atKey *jsonKeyError
		if !errors.As(err, &inner) && errors.As(err, &atKey) {
			err = &OptionError{Option: atKey.key, Cause: atKey.cause}
		}
		return File{}, fmt.Errorf("%w: %w", ErrInvalidConfigFile, err)
	}
	if !versionOne {
		return File{}, fmt.Errorf("%w: %w", ErrInvalidConfigFile, &OptionError{Option: "version", Cause: errors.New("version 1 is required")})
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

// checkLocation refuses a config file in a runtime directory because a start
// clears it. Both the written path and the symlink target must be outside.
func checkLocation(path string, runtimeDirs []string) error {
	written, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	// ReadFile reports errors about missing files after judging their written path.
	file, noFile := filepath.EvalSymlinks(written)
	for _, directory := range runtimeDirs {
		inside := PathWithin(directory, written)
		if noFile == nil && !inside {
			resolved, err := filepath.EvalSymlinks(directory)
			inside = err == nil && PathWithin(resolved, file)
		}
		if inside {
			return fmt.Errorf("%w: it is in the runtime directory %s, which a start clears: keep it elsewhere, such as %s", ErrInvalidConfigFile, directory, InstalledConfigPath)
		}
	}
	return nil
}

// ReadFile reads the root-owned config file outside runtimeDirs. It follows
// links and requires a regular file that only root can write. Where the directory
// of path has nothing by its name, the file sets nothing, unless it must exist.
func ReadFile(path string, runtimeDirs []string, mustExist bool) (File, error) {
	if err := checkLocation(path, runtimeDirs); err != nil {
		return File{}, err
	}
	// Opened without blocking and judged by what was opened: a FIFO is not waited for.
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) && !mustExist {
		absent, unknown := absentFromDirectory(path)
		if unknown != nil {
			return File{}, fmt.Errorf("%w: whether there is one cannot be told: %w", ErrInvalidConfigFile, unknown)
		}
		if absent {
			return File{}, nil
		}
	}
	if err != nil {
		return File{}, &os.PathError{Op: "open", Path: path, Err: err}
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	return readOpenConfig(file, path)
}

// readOpenConfig is ReadFile for the file already open, at path.
func readOpenConfig(file *os.File, path string) (File, error) {
	var metadata unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &metadata); err != nil {
		return File{}, &os.PathError{Op: "fstat", Path: path, Err: err}
	}
	if metadata.Mode&unix.S_IFMT != unix.S_IFREG || metadata.Uid != 0 || metadata.Mode&0o022 != 0 {
		return File{}, fmt.Errorf("%w: it must be a regular file owned by root that no one else can write", ErrInvalidConfigFile)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxConfigBytes+1))
	if err != nil {
		return File{}, err
	}
	if len(data) > maxConfigBytes {
		return File{}, fmt.Errorf("%w: it exceeds 64 KiB", ErrInvalidConfigFile)
	}
	config, err := parseConfig(data)
	if err != nil {
		return File{}, err
	}
	config.data = data
	return config, nil
}
