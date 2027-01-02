package manager

import (
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
)

// A shared Host batch can outlive this sandbox. Retain its exact identity and
// the removed TaskKeys: another sandbox subtracts its own, disjoint keys.
type retirementHostTasks struct {
	Identity supervisor.ProcessIdentity
	Tasks    []hostproto.TaskKey
}

func validRetirementProcessManifest(row sandboxRetirement) bool {
	retained := make(map[hostproto.TaskKey]bool, len(row.Tasks)+len(row.Tombstones))
	for _, key := range row.Tasks {
		retained[key] = true
	}
	for _, key := range row.Tombstones {
		retained[key] = true
	}
	hosts := make(map[supervisor.ProcessIdentity]bool, len(row.Hosts))
	last := ""
	for _, host := range row.Hosts {
		identity := host.Identity
		if identity.Validate() != nil || identity.Role != supervisor.RoleHost || identity.SpawnID <= last || len(host.Tasks) == 0 {
			return false
		}
		hosts[identity], last = true, identity.SpawnID
		seen := make(map[hostproto.TaskKey]bool, len(host.Tasks))
		for _, key := range host.Tasks {
			if key.Validate() != nil || seen[key] || !retained[key] {
				return false
			}
			seen[key] = true
		}
	}
	last = ""
	for _, identity := range row.Processes {
		if identity.Validate() != nil || identity.SpawnID <= last || identity.Role != supervisor.RoleHost || !hosts[identity] {
			return false
		}
		last = identity.SpawnID
	}
	last = ""
	for _, run := range row.Runs {
		if run.Validate() != nil || run.RunID <= last || run.Role != rolerun.RoleTaskService && run.Role != rolerun.RoleFront ||
			run.SubjectID != row.SandboxID {
			return false
		}
		last = run.RunID
	}
	return true
}

// Run under hostExit and m.mu during the prune. No process proof is produced,
// acknowledged, or forgotten here. Batch membership is removed before the
// sandbox's tasks and tombstones disappear.
func (m *Manager) pruneSandboxRetirementHostBatches(row sandboxRetirement) error {
	type mutation struct {
		spawnID string
		batch   *hostExitRow
	}
	changes := make([]mutation, 0, len(row.Hosts))
	for _, target := range row.Hosts {
		spawnID := target.Identity.SpawnID
		batch, found := m.hostExitLocked(spawnID)
		if !found {
			changes = append(changes, mutation{spawnID: spawnID})
			continue
		}
		if batch.SchemaVersion != diag.RecordSchema || batch.Identity != target.Identity || !batch.Complete {
			return ErrCorrupt
		}
		remove := make(map[hostproto.TaskKey]bool, len(target.Tasks))
		for _, task := range target.Tasks {
			remove[task] = true
		}
		seen := make(map[hostproto.TaskKey]bool, len(batch.Tasks))
		remaining := make([]hostproto.TaskKey, 0, len(batch.Tasks))
		for _, task := range batch.Tasks {
			if task.Validate() != nil || seen[task] {
				return ErrCorrupt
			}
			seen[task] = true
			if !remove[task] {
				remaining = append(remaining, task)
			}
		}
		if len(remaining) == 0 {
			changes = append(changes, mutation{spawnID: spawnID})
			continue
		}
		batch.Tasks = remaining
		changes = append(changes, mutation{spawnID: spawnID, batch: &batch})
	}
	for _, change := range changes {
		if change.batch == nil {
			delete(m.hostExits, change.spawnID)
		} else {
			m.putHostExitLocked(*change.batch)
		}
	}
	m.dropUnnamedHostLivesLocked()
	return nil
}
