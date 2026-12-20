package taskservice

import (
	"math"
	"testing"

	"github.com/runv8/runv8/internal/api"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// containerd reads a container's usage from the cgroup v2 statistics as:
// CPU time = cpu.usage_usec in nanoseconds; working set = memory usage less
// inactive file (0 if inactive file is not below usage); available = limit
// less working set, 0 when the limit is above 2^62 (none). Those figures, and
// the unsigned subtraction in them, are what kubectl top and HPA end up with.
func TestAppMetrics(t *testing.T) {
	const mib = 1 << 20
	for _, test := range []struct {
		name                          string
		measured                      api.AppStats
		wantCPUNanos                  uint64
		wantWorkingSet, wantAvailable uint64
	}{
		{"heap and buffers under the limit", api.AppStats{HeapUsedBytes: 5 * mib, ExternalBytes: mib, HeapLimitBytes: 64 * mib, CPUNS: 7_654_321},
			7_654_000, 6 * mib, 58 * mib},
		{"nothing used yet", api.AppStats{HeapLimitBytes: 64 * mib}, 0, 0, 64 * mib},
		// Buffers are not held to the heap limit, so usage can pass it: the
		// usage stays what it is, and the limit is reported as none.
		{"buffers push usage past the limit", api.AppStats{HeapUsedBytes: 60 * mib, ExternalBytes: 10 * mib, HeapLimitBytes: 64 * mib, CPUNS: 1_000},
			1_000, 70 * mib, 0},
		{"usage is the whole limit", api.AppStats{HeapUsedBytes: 64 * mib, HeapLimitBytes: 64 * mib}, 0, 64 * mib, 0},
		{"the sum overflows", api.AppStats{HeapUsedBytes: math.MaxUint64, ExternalBytes: 2, HeapLimitBytes: 64 * mib}, 0, math.MaxUint64, 0},
		{"no limit is reported", api.AppStats{HeapUsedBytes: 3 * mib}, 0, 3 * mib, 0},
		{"less than a microsecond of CPU", api.AppStats{HeapLimitBytes: mib, CPUNS: 999}, 0, 0, mib},
	} {
		t.Run(test.name, func(t *testing.T) {
			metrics := appMetrics(test.measured)
			if metrics.CPU == nil || metrics.Memory == nil {
				t.Fatalf("metrics = %+v, want CPU and memory", metrics)
			}
			if got := metrics.CPU.UsageUsec * 1000; got != test.wantCPUNanos {
				t.Errorf("CPU nanoseconds = %d, want %d", got, test.wantCPUNanos)
			}
			memory := metrics.Memory
			var workingSet uint64
			if memory.InactiveFile < memory.Usage {
				workingSet = memory.Usage - memory.InactiveFile
			}
			if workingSet != test.wantWorkingSet {
				t.Errorf("working set = %d, want %d", workingSet, test.wantWorkingSet)
			}
			var available uint64
			if memory.UsageLimit <= 1<<62 {
				if memory.UsageLimit < workingSet {
					t.Fatalf("limit %d is below the working set %d: available would wrap", memory.UsageLimit, workingSet)
				}
				available = memory.UsageLimit - workingSet
			}
			if available != test.wantAvailable {
				t.Errorf("available = %d, want %d", available, test.wantAvailable)
			}
		})
	}
}

// What can go wrong with a Stats call reaches containerd as a status that says
// to try later, not as an internal failure.
func TestStatsErrorStatus(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want codes.Code
	}{
		{"the Host answers that it is out of capacity", api.ErrHostStatsBusy, codes.Unavailable},
		{"the Host is unavailable", api.ErrHostStatsUnavailable, codes.Unavailable},
		// What reaches the service from the Manager is the error as a
		// RemoteError of its code.
		{"the Host's capacity as the Manager reports it", api.RemoteError{Code: api.CodeHostWorkerBusy}, codes.Unavailable},
		{"unavailable as the Manager reports it", api.RemoteError{Code: api.CodeUnavailable}, codes.Unavailable},
		{"the budget as the Manager reports it", api.RemoteError{Code: api.CodeDeadlineExceeded}, codes.DeadlineExceeded},
		{"the budget is spent", api.ErrStatsBudgetExceeded, codes.DeadlineExceeded},
		{"the task is not in a state to measure", api.ErrFailedPrecondition, codes.FailedPrecondition},
		{"the task is unknown", api.ErrUnknownTask, codes.NotFound},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := status.Code(serviceError(test.err)); got != test.want {
				t.Fatalf("code = %v, want %v", got, test.want)
			}
		})
	}
}
