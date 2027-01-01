package manager

import (
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/node/state"
)

type hostUsage = state.ReservationUsage

func (m *Manager) releaseReservationLocked(task *taskRecord) {
	state.ReleaseReservation(&task.Reservation, task.Group, task.Host.SpawnID, task.HeapBytes, m.groupUsage, m.hostUsage)
}

// errMaxTasksPerHost, errRSSAdmissionThreshold and errMemoryBudget are the
// typed refusals of a genuine capacity limit: each keeps the generic
// resource-exhausted classification for existing callers (api.Refusal.Is)
// while naming the exact admission limit that rejected the Create.
func errMaxTasksPerHost() error {
	return api.NewRefusal(api.ReasonMaxTasksPerHost, "", nil)
}

func errRSSAdmissionThreshold() error {
	return api.NewRefusal(api.ReasonRSSThreshold, "", nil)
}

func errMemoryBudget() error {
	return api.NewRefusal(api.ReasonMemoryBudget, "", nil)
}
