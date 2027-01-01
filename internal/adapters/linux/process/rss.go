package process

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

var ErrRSSUnavailable = errors.New("exact host RSS sample is unavailable")

// ErrSampledProcessGone identifies positive evidence of an exit or PID reuse.
var ErrSampledProcessGone = fmt.Errorf("the sampled Host process exited or was replaced: %w", ErrRSSUnavailable)

// ReadRSS reads resident bytes only if the expected process incarnation is
// visible on both sides of the read. The caller supplies its deadline check.
func ReadRSS(pid int, expectedStartTicks uint64, checkDeadline func() error) (uint64, error) {
	if err := checkDeadline(); err != nil {
		return 0, err
	}
	procDir := filepath.Join("/proc", strconv.Itoa(pid))
	first, err := readProcStartTicks(filepath.Join(procDir, "stat"))
	if err != nil {
		return 0, err
	}
	if first != expectedStartTicks {
		return 0, fmt.Errorf("PID start ticks changed before RSS read: %w", ErrSampledProcessGone)
	}
	if err := checkDeadline(); err != nil {
		return 0, err
	}
	statm, err := os.ReadFile(filepath.Join(procDir, "statm"))
	if err != nil {
		// A hidden or unreadable procfs entry looks like an absent process.
		return 0, fmt.Errorf("read process resident pages: %w: %v", ErrRSSUnavailable, err)
	}
	// A fault in data already read takes precedence over a passed deadline.
	residentBytes, err := parseProcStatmRSS(statm)
	if err != nil {
		return 0, err
	}
	if err := checkDeadline(); err != nil {
		return 0, err
	}
	second, err := readProcStartTicks(filepath.Join(procDir, "stat"))
	if err != nil {
		return 0, err
	}
	if second != expectedStartTicks || second != first {
		return 0, fmt.Errorf("PID exited or was reused during RSS read: %w", ErrSampledProcessGone)
	}
	if err := checkDeadline(); err != nil {
		return 0, err
	}
	return residentBytes, nil
}

// ReadStartTicks reads the start time of a process that is neither a zombie
// nor dead at the time of the read.
func ReadStartTicks(pid int) (uint64, error) {
	return readProcStartTicks(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
}

func readProcStartTicks(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		// A missing entry alone provides no proof of an exit.
		return 0, fmt.Errorf("read process start ticks: %w: %v", ErrRSSUnavailable, err)
	}
	closeParen := strings.LastIndexByte(string(data), ')')
	if closeParen < 0 || closeParen+1 >= len(data) {
		return 0, fmt.Errorf("malformed /proc stat record: %w", ErrRSSUnavailable)
	}
	fields := strings.Fields(string(data[closeParen+1:]))
	// In Linux /proc stat, the fields after comm start with field 3 (state).
	// The starttime is field 22.
	if len(fields) <= 19 || len(fields[0]) != 1 {
		return 0, fmt.Errorf("short or malformed /proc stat record: %w", ErrRSSUnavailable)
	}
	if fields[0] == "Z" || fields[0] == "X" || fields[0] == "x" {
		return 0, fmt.Errorf("process is already a zombie or dead: %w", ErrSampledProcessGone)
	}
	ticks, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil || ticks == 0 {
		return 0, fmt.Errorf("invalid /proc stat start ticks: %w", ErrRSSUnavailable)
	}
	return ticks, nil
}

func parseProcStatmRSS(data []byte) (uint64, error) {
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, fmt.Errorf("malformed /proc statm record: %w", ErrRSSUnavailable)
	}
	totalPages, totalErr := strconv.ParseUint(fields[0], 10, 64)
	residentPages, residentErr := strconv.ParseUint(fields[1], 10, 64)
	pageBytes := uint64(os.Getpagesize())
	if totalErr != nil || residentErr != nil || totalPages == 0 || residentPages == 0 || residentPages > totalPages ||
		pageBytes == 0 || residentPages > math.MaxUint64/pageBytes {
		return 0, fmt.Errorf("invalid /proc statm resident-page count: %w", ErrRSSUnavailable)
	}
	return residentPages * pageBytes, nil
}
