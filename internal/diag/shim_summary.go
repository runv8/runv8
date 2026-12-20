package diag

import "encoding/json"

// Keys in the published stats_answers object, indexed by the gRPC wire code.
// The Task service checks this table against the codes returned by its RPC library.
var taskServiceStatusNames = [...]string{
	"OK", "Canceled", "Unknown", "InvalidArgument", "DeadlineExceeded", "NotFound",
	"AlreadyExists", "PermissionDenied", "ResourceExhausted", "FailedPrecondition",
	"Aborted", "OutOfRange", "Unimplemented", "Internal", "Unavailable", "DataLoss", "Unauthenticated",
}

// TaskServiceSummary contains only bounded numeric observations. The fixed-size
// snapshot is copied when attached so the writer never sees mutable counters.
type TaskServiceSummary struct {
	Tasks struct {
		Unknown uint64 `json:"unknown"`
		Created uint64 `json:"created"`
		Running uint64 `json:"running"`
		Stopped uint64 `json:"stopped"`
	}
	Stats [len(taskServiceStatusNames)]uint64
	Stdio struct {
		Sinks               uint64 `json:"sinks"`
		Closed              uint64 `json:"closed"`
		Depth               uint64 `json:"depth"`
		Capacity            uint64 `json:"capacity"`
		HighWater           uint64 `json:"high_water"`
		Accepted            uint64 `json:"accepted"`
		Written             uint64 `json:"written"`
		RejectedQueue       uint64 `json:"rejected_queue"`
		RejectedUnavailable uint64 `json:"rejected_unavailable"`
		DroppedUnavailable  uint64 `json:"dropped_unavailable"`
		DroppedWrite        uint64 `json:"dropped_write"`
		DroppedCanceled     uint64 `json:"dropped_canceled"`
		Truncated           uint64 `json:"truncated"`
	}
}

func (r *Record) SetTaskServiceSummary(s TaskServiceSummary) { r.taskServiceSummary = &s }

func (s *TaskServiceSummary) encode(add func(uint8, bool, string, []byte)) {
	stats := make(map[string]uint64)
	for code, count := range s.Stats {
		if count != 0 {
			stats[taskServiceStatusNames[code]] = count
		}
	}
	tasksJSON, _ := json.Marshal(s.Tasks)
	statsJSON, _ := json.Marshal(stats)
	stdioJSON, _ := json.Marshal(s.Stdio)
	add(2, false, "tasks_by_state", tasksJSON)
	add(2, false, "stats_answers", statsJSON)
	add(2, false, "stdio", stdioJSON)
}
