package manager

import (
	"github.com/runv8/runv8/internal/adapters/logs/diag"
)

// The final infra Delete is the authority to discard retained task answers.
// A fully released Create-abort history has no such answers; after original
// owner loss it may enter the same proof-bound retirement pipeline.
// Response leases are checked under the same lock as new request admission.
func (m *Manager) finalSandboxEligibleLocked(sandbox string, lifetime *sandboxLifetime) bool {
	if lifetime == nil || m.sandboxLifetimes[sandbox] != lifetime || lifetime.accepted != 0 || lifetime.workerRunning {
		return false
	}
	// Fast path, same answer as the scans below: a retained, unfinalized task
	// of this sandbox fails both (a released abort has no task at all, and
	// the loop needs every task finalized). The infra task's ID is the
	// sandbox ID, so a running Pod is refused without visiting every task.
	if live := m.latestBySandboxTask[sandboxTaskKey(sandbox, sandbox)]; live != nil && !live.Finalized && m.tasks[live.Key] == live {
		return false
	}
	pending := m.taskServiceActivityLocked(sandbox, lifetime)
	if pending != 0 {
		return false
	}
	if m.releasedAbortSandboxEligibleLocked(sandbox, lifetime) {
		return true
	}
	infra := false
	for _, task := range m.tasks {
		if task.SandboxID != sandbox {
			continue
		}
		if terminalCreateAbort(task) {
			continue
		}
		if !task.Finalized || task.Reservation || unsettledDeleteCreate(task) || !taskExitConfirmed(task) || task.SandboxIncarnation != lifetime.row.Incarnation {
			return false
		}
		if task.Kind == TaskInfra {
			intent, ok := m.deleteRequests[task.Key]
			infra = infra || ok && intent.SandboxID == sandbox && intent.SandboxIncarnation == lifetime.row.Incarnation && intent.Key == task.Key
		}
	}
	for key, tomb := range m.tombstones {
		if tomb.SandboxID != sandbox {
			continue
		}
		if !tomb.Finalized {
			return false
		}
		if tomb.BundleIdentity == nil && (tomb.FrontAbortDisposition == frontAbortShared || tomb.FrontAbortDisposition == frontAbortReleased) {
			continue
		}
		if !m.validDeletedBundleTombstone(tomb) || tomb.Exit == nil || !tomb.Exit.Confirmed || tomb.SandboxIncarnation != lifetime.row.Incarnation {
			return false
		}
		if tomb.TaskKind == TaskInfra {
			intent, ok := m.deleteRequests[key]
			infra = infra || ok && intent.SandboxID == sandbox && intent.SandboxIncarnation == lifetime.row.Incarnation && intent.Key == key
		}
	}
	return infra
}

// Only compacted, released infra aborts qualify. In particular, a pending
// Release, a shared Front or an exited task never supplies this authority.
// Process exit and filesystem ownership still require the normal retirement
// proofs; neither owner loss nor nil Exit is a substitute for those proofs.
func (m *Manager) releasedAbortSandboxEligibleLocked(sandbox string, lifetime *sandboxLifetime) bool {
	if lifetime == nil || m.sandboxLifetimes[sandbox] != lifetime || lifetime.row.OwnerSession == "" || lifetime.row.TaskServiceLostAt.IsZero() || m.activeOwnerLocked(sandbox) != nil {
		return false
	}
	owner := m.ownerRows[lifetime.row.OwnerSession]
	if owner == nil || owner.SchemaVersion != diag.RecordSchema || owner.Session != lifetime.row.OwnerSession || owner.SandboxID != sandbox || !owner.Expired || owner.LastCreateSequence == 0 || owner.FinalizedHighWater != owner.LastCreateSequence {
		return false
	}
	for _, task := range m.tasks {
		if task.SandboxID == sandbox {
			return false
		}
	}
	for _, intent := range m.deleteRequests {
		if intent.SandboxID == sandbox {
			return false
		}
	}
	for session, other := range m.ownerRows {
		if other.SandboxID == sandbox && session != owner.Session && other.LastCreateSequence != 0 {
			return false
		}
	}
	found := false
	for key, tomb := range m.tombstones {
		if tomb.SandboxID != sandbox {
			continue
		}
		if tomb.Key != key || key.Validate() != nil || tomb.SchemaVersion != diag.RecordSchema || tomb.TaskID != key.TaskID || tomb.TaskKind != TaskInfra ||
			!tomb.Finalized || tomb.FinalizedAt.IsZero() || tomb.FrontAbortDisposition != frontAbortReleased || tomb.Exit != nil ||
			tomb.BundleIdentity != nil || !m.validDeletedBundleTombstone(tomb) || key.Generation.OwnerSession != owner.Session || key.Generation.BootID != owner.BootID || key.Generation.CreateSequence > owner.FinalizedHighWater {
			return false
		}
		found = true
	}
	return found
}
