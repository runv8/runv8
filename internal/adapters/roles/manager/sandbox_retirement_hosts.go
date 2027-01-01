package manager

import (
	"context"
	"maps"
	"slices"
	"sort"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
)

func (m *Manager) quiesceFinalRetirementHosts(ctx context.Context, sandbox string) ([]retirementHostTasks, error) {
	m.mu.Lock()
	byHost := m.retirementHostKeysLocked(sandbox)
	m.mu.Unlock()
	var targets []retirementHostTasks
	for identity, keys := range byHost {
		if identity.Validate() != nil || identity.Role != supervisor.RoleHost {
			return nil, ErrCorrupt
		}
		process, err := m.deps.Supervisor.Process(identity.SpawnID)
		if err != nil {
			return nil, err
		}
		if process.Identity() != identity {
			return nil, ErrUncertainCleanup
		}
		m.mu.Lock()
		life := m.hostLifeOfLocked(identity)
		if life == nil {
			// A sealed batch names the Host, so its record lives: one that is
			// missing cannot be, and the retirement is retried.
			m.mu.Unlock()
			return nil, ErrUncertainCleanup
		}
		if !hostCleanedLocked(life) {
			m.mu.Unlock()
			return nil, ErrFailedPrecondition // its end is under way; retried until it is cleaned
		}
		m.mu.Unlock()
		if process.State != supervisor.StateRetired || process.ExitProof == nil || !process.ExitProof.Matches(identity) {
			return nil, ErrFailedPrecondition
		}
		m.mu.Lock()
		batch, found := m.hostExitLocked(identity.SpawnID)
		m.mu.Unlock()
		if !found {
			return nil, ErrNotFound
		}
		if batch.Identity != identity || batch.SchemaVersion != diag.RecordSchema || !batch.Complete {
			return nil, ErrUncertainCleanup
		}
		if err := m.quiesceHostEvents(ctx, identity); err != nil {
			return nil, err
		}

		target := retirementHostTasks{Identity: identity}
		for key := range keys {
			target.Tasks = append(target.Tasks, key)
		}
		sort.Slice(target.Tasks, func(i, j int) bool { return retirementTaskKeyLess(target.Tasks[i], target.Tasks[j]) })
		targets = append(targets, target)
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].Identity.SpawnID < targets[j].Identity.SpawnID })
	return targets, nil
}

func retirementTaskKeyLess(a, b hostproto.TaskKey) bool {
	if a.Generation.OwnerSession != b.Generation.OwnerSession {
		return a.Generation.OwnerSession < b.Generation.OwnerSession
	}
	if a.Generation.CreateSequence != b.Generation.CreateSequence {
		return a.Generation.CreateSequence < b.Generation.CreateSequence
	}
	return a.TaskID < b.TaskID
}

// retirementHostKeysLocked names, per Host, the sandbox's keys that a sealed
// exit batch of that Host lists. The batches are the one place that names a
// Host after its tasks are finalized: a finalized task is in no batch unless
// one was sealed while it ran, so a sandbox with no such task does not wait for
// its Hosts to end (their idle end was asked for when the retirement began).
func (m *Manager) retirementHostKeysLocked(sandbox string) map[supervisor.ProcessIdentity]map[hostproto.TaskKey]bool {
	byHost := make(map[supervisor.ProcessIdentity]map[hostproto.TaskKey]bool)
	for _, batch := range m.hostExits {
		for _, key := range batch.Tasks {
			if m.sandboxOfKeyLocked(key) != sandbox {
				continue
			}
			if byHost[batch.Identity] == nil {
				byHost[batch.Identity] = make(map[hostproto.TaskKey]bool)
			}
			byHost[batch.Identity][key] = true
		}
	}
	return byHost
}

// sandboxOfKeyLocked is the sandbox a task key belongs to: its task row, its
// tombstone or, failing both, its owner's row; "" when none is known.
func (m *Manager) sandboxOfKeyLocked(key hostproto.TaskKey) string {
	if task := m.tasks[key]; task != nil {
		return task.SandboxID
	}
	if tomb, ok := m.tombstones[key]; ok {
		return tomb.SandboxID
	}
	if owner := m.ownerRows[key.Generation.OwnerSession]; owner != nil {
		return owner.SandboxID
	}
	return ""
}

// Called under hostExit + m.mu immediately before the snapshot and prune.
func (m *Manager) validateFinalHostTargetsLocked(sandbox string, targets []retirementHostTasks) error {
	byHost := m.retirementHostKeysLocked(sandbox)
	selected := make(map[supervisor.ProcessIdentity]bool, len(targets))
	for _, target := range targets {
		keys := byHost[target.Identity]
		if selected[target.Identity] || len(keys) == 0 || len(keys) != len(target.Tasks) {
			return ErrFailedPrecondition
		}
		seen := make(map[hostproto.TaskKey]bool, len(keys))
		for _, key := range target.Tasks {
			if !keys[key] || seen[key] {
				return ErrFailedPrecondition
			}
			seen[key] = true
		}
		selected[target.Identity] = true
	}
	for identity := range byHost {
		if !selected[identity] {
			return ErrFailedPrecondition // a Host's batch began to name the sandbox after the targets were taken
		}
	}
	// Every batch is well formed; in SpawnID order, so that of several
	// inconsistencies the same one is always reported.
	for _, spawnID := range slices.Sorted(maps.Keys(m.hostExits)) {
		batch := m.hostExits[spawnID]
		if spawnID != batch.Identity.SpawnID || batch.Identity.Validate() != nil || batch.SchemaVersion != diag.RecordSchema {
			return ErrCorrupt
		}
	}
	for _, target := range targets {
		process, err := m.deps.Supervisor.Process(target.Identity.SpawnID)
		if err != nil {
			return err
		}
		if process.Identity() != target.Identity || process.State != supervisor.StateRetired || process.ExitProof == nil || !process.ExitProof.Matches(target.Identity) || !hostCleanedLocked(m.hostLifeOfLocked(target.Identity)) {
			return ErrUncertainCleanup
		}
		batch, found := m.hostExitLocked(target.Identity.SpawnID)
		if !found {
			return ErrNotFound
		}
		if batch.SchemaVersion != diag.RecordSchema || batch.Identity != target.Identity || !batch.Complete {
			return ErrUncertainCleanup
		}
		membership := make(map[hostproto.TaskKey]bool, len(batch.Tasks))
		for _, key := range batch.Tasks {
			if key.Validate() != nil || membership[key] {
				return ErrCorrupt
			}
			membership[key] = true
		}
		for _, key := range target.Tasks {
			if !membership[key] {
				return ErrUncertainCleanup
			}
		}
		for key, task := range m.tasks {
			if task.Host == target.Identity && !membership[key] {
				return ErrUncertainCleanup
			}
		}
		for key := range membership {
			// A name in the batch is a task of this Host, or a finalized one
			// whose tombstone keeps the key.
			task := m.tasks[key]
			if _, tombstoned := m.tombstones[key]; task != nil && task.Host == target.Identity || tombstoned {
				continue
			}
			return ErrUncertainCleanup
		}
	}
	return nil
}
