package api

// AppStats is what an app task's isolate used, as its Host measured it when
// the task's last Initialize or Invoke completed: nothing is estimated here,
// and a call still running is not in it. The Host process's own memory, which
// every task of its group shares, is not any task's and is not here.
type AppStats struct {
	// HeapUsedBytes, HeapLimitBytes and ExternalBytes are the isolate's V8
	// heap in use, the limit it runs under and the memory it holds outside
	// the heap (buffers).
	HeapUsedBytes  uint64 `json:"heap_used_bytes"`
	HeapLimitBytes uint64 `json:"heap_limit_bytes"`
	ExternalBytes  uint64 `json:"external_bytes"`
	// CPUNS is the CPU time of the Host's worker thread while it ran the
	// task's Initialize and Invokes, summed since the task was created.
	CPUNS uint64 `json:"cpu_ns"`
}
