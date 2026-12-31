package manager

import (
	"fmt"
	"math"
	"os"
)

// LeastTaskHeapBytes is the least heap V8 holds an isolate to, 11 of its pages of
// 256 KiB: three young generation semi-spaces of 2 pages each, and an old
// generation of a page for each of V8's 5 growable paged spaces. The Host refuses
// a smaller heap too.
const LeastTaskHeapBytes = uint64(11 * 256 << 10)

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
	page := uint64(os.Getpagesize())
	return (limits.CommonHostCostBytes + limits.TaskHeapLimitBytes + page - 1) / page * page
}

// CheckHostMemory says whether the Manager can run with these limits and with
// hostMemoryMax bytes, a whole number of pages, as the memory of a shared Host.
// Its error wraps ErrInvalidConfig and names the value that does not fit and
// what it does not fit. An RSS admission threshold above the Host memory is
// accepted: the admission of each Host lowers it to what that Host may hold
// (hostRSSThreshold).
func CheckHostMemory(hostMemoryMax uint64, limits BudgetLimits) error {
	refuse := func(format string, values ...any) error {
		return fmt.Errorf("%w: "+format, append([]any{ErrInvalidConfig}, values...)...)
	}
	host, heap := limits.CommonHostCostBytes, limits.TaskHeapLimitBytes
	for _, set := range []struct {
		name  string
		value uint64
	}{
		{"the Host's own cost", host},
		{"the task heap", heap},
		{"the most tasks of a Host", uint64(limits.MaxTasksPerHost)},
		{"the RSS admission threshold", limits.RSSAdmissionThresholdBytes},
	} {
		if set.value == 0 {
			return refuse("%s must be greater than zero", set.name)
		}
	}
	if heap < LeastTaskHeapBytes {
		return refuse("the task heap (%d bytes) is less than %d bytes, the least V8 holds a heap to", heap, LeastTaskHeapBytes)
	}
	// The kernel keeps memory.max as a number of pages within a signed 64-bit
	// size, and from the last such page on it reads back as "max".
	page := uint64(os.Getpagesize())
	if hostMemoryMax%page != 0 {
		return refuse("the Host memory (%d bytes) is not a whole number of pages of %d bytes", hostMemoryMax, page)
	}
	unlimited := uint64(math.MaxInt64) / page * page
	if hostMemoryMax >= unlimited {
		return refuse("the Host memory (%d bytes in whole pages) must be less than %d bytes to be a limit of a cgroup's memory.max", hostMemoryMax, unlimited)
	}
	// Judged by subtraction: the sum of two values no Host memory holds is not made.
	if largest := unlimited - page; host > largest || heap > largest-host {
		return refuse("the Host's own cost (%d bytes) and one task heap (%d bytes) are more than the largest Host memory (%d bytes)", host, heap, largest)
	}
	least := LeastHostMemory(limits)
	if hostMemoryMax < least {
		return &HostMemoryTooSmallError{Least: least, cause: refuse("the Host's own cost (%d bytes) and one task heap (%d bytes) take a Host memory of at least %d bytes, and it is %d bytes in whole pages", host, heap, least, hostMemoryMax)}
	}
	return nil
}
