package manager

import (
	"fmt"
	"os"

	"github.com/runv8/runv8/internal/node/domain/hosts"
)

// LeastTaskHeapBytes is the least heap V8 holds an isolate to, 11 of its pages of
// 256 KiB: three young generation semi-spaces of 2 pages each, and an old
// generation of a page for each of V8's 5 growable paged spaces. The Host refuses
// a smaller heap too.
const LeastTaskHeapBytes = hosts.LeastTaskHeapBytes

// HostMemoryTooSmallError is CheckHostMemory's refusal of a Host memory of fewer
// than Least bytes, the Host's own cost and one task heap in whole pages.
type HostMemoryTooSmallError struct {
	Least uint64
	cause error
}

func (e *HostMemoryTooSmallError) Error() string { return e.cause.Error() }
func (e *HostMemoryTooSmallError) Unwrap() error { return e.cause }

// LeastHostMemory is the least memory, in whole pages, that holds the Host's own
// cost and one task heap. It is for limits of which CheckHostMemory knows that
// such a memory exists.
func LeastHostMemory(limits BudgetLimits) uint64 {
	return hosts.LeastMemory(limits.CommonHostCostBytes, limits.TaskHeapLimitBytes, uint64(os.Getpagesize()))
}

// CheckHostMemory says whether the Manager can run with these limits and with
// hostMemoryMax bytes, a whole number of pages, as the memory of a shared Host.
// Its error wraps ErrInvalidConfig and names the value that does not fit and
// what it does not fit. An RSS admission threshold above the Host memory is
// accepted: the admission of each Host lowers it to what that Host may hold
// (hostRSSThreshold).
func CheckHostMemory(hostMemoryMax uint64, limits BudgetLimits) error {
	refusal := hosts.CheckMemory(hostMemoryMax, limits.CommonHostCostBytes, limits.TaskHeapLimitBytes,
		limits.MaxTasksPerHost, limits.RSSAdmissionThresholdBytes, uint64(os.Getpagesize()))
	if refusal == nil {
		return nil
	}
	err := fmt.Errorf("%w: %s", ErrInvalidConfig, refusal.Reason)
	if refusal.Least != 0 {
		return &HostMemoryTooSmallError{Least: refusal.Least, cause: err}
	}
	return err
}
