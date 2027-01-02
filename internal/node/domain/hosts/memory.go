package hosts

import (
	"fmt"
	"math"
)

// LeastTaskHeapBytes is the least heap V8 holds an isolate to, 11 of its pages of
// 256 KiB: three young generation semi-spaces of 2 pages each, and an old
// generation of a page for each of V8's 5 growable paged spaces. The Host refuses
// a smaller heap too.
const LeastTaskHeapBytes = uint64(11 * 256 << 10)

// LeastMemory rounds the Host's own cost and one task heap up to whole pages.
// It is for limits for which CheckMemory establishes that such a memory exists.
func LeastMemory(host, heap, page uint64) uint64 {
	return (host + heap + page - 1) / page * page
}

// MemoryRefusal describes a Host memory limit that cannot be used. Least is
// nonzero when raising the Host limit to that value resolves the refusal.
type MemoryRefusal struct {
	Reason string
	Least  uint64
}

// CheckMemory validates the budget for a shared Host. RSS thresholds above the
// Host's memory are allowed because admission clamps them for each Host.
func CheckMemory(memoryMax, host, heap uint64, tasks uint16, rssThreshold, page uint64) *MemoryRefusal {
	for _, set := range []struct {
		name  string
		value uint64
	}{
		{"the Host's own cost", host},
		{"the task heap", heap},
		{"the most tasks of a Host", uint64(tasks)},
		{"the RSS admission threshold", rssThreshold},
	} {
		if set.value == 0 {
			return &MemoryRefusal{Reason: fmt.Sprintf("%s must be greater than zero", set.name)}
		}
	}
	if heap < LeastTaskHeapBytes {
		return &MemoryRefusal{Reason: fmt.Sprintf("the task heap (%d bytes) is less than %d bytes, the least V8 holds a heap to", heap, LeastTaskHeapBytes)}
	}
	// Linux keeps memory.max as a number of pages within a signed 64-bit
	// size, and from the last such page on it reads back as "max".
	if memoryMax%page != 0 {
		return &MemoryRefusal{Reason: fmt.Sprintf("the Host memory (%d bytes) is not a whole number of pages of %d bytes", memoryMax, page)}
	}
	unlimited := uint64(math.MaxInt64) / page * page
	if memoryMax >= unlimited {
		return &MemoryRefusal{Reason: fmt.Sprintf("the Host memory (%d bytes in whole pages) must be less than %d bytes to be a limit of a cgroup's memory.max", memoryMax, unlimited)}
	}
	// Subtraction avoids summing two values that no Host memory can hold.
	if largest := unlimited - page; host > largest || heap > largest-host {
		return &MemoryRefusal{Reason: fmt.Sprintf("the Host's own cost (%d bytes) and one task heap (%d bytes) are more than the largest Host memory (%d bytes)", host, heap, largest)}
	}
	least := LeastMemory(host, heap, page)
	if memoryMax < least {
		return &MemoryRefusal{
			Reason: fmt.Sprintf("the Host's own cost (%d bytes) and one task heap (%d bytes) take a Host memory of at least %d bytes, and it is %d bytes in whole pages", host, heap, least, memoryMax),
			Least:  least,
		}
	}
	return nil
}

// HeapFits checks the reserved heaps, an additional heap and the Host's own
// cost against its memory limit.
func HeapFits(memoryMax, reservedHeaps, commonCost, heap uint64) bool {
	return reservedHeaps <= memoryMax && memoryMax-reservedHeaps >= commonCost+heap
}

// RSSThreshold is the RSS at and above which no new task is admitted. It is
// capped at what the Host may hold with one more heap.
func RSSThreshold(memoryMax, configuredThreshold, heap uint64) uint64 {
	if memoryMax < heap {
		return 0
	}
	return min(configuredThreshold, memoryMax-heap)
}
