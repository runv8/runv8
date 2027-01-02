package manager

import (
	"sort"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
)

const sandboxRetirementCleanup = "cleanup"
const sandboxRetirementPruning = "pruning"
const sandboxRetirementForgetting = "forgetting"

// sandboxRetirement is the progress of one sandbox retirement. It exists only
// in m.sandboxRetirements: the phase, what the snapshot took, and what is left
// to forget.
type sandboxRetirement struct {
	SandboxID   string
	Incarnation uint64
	Orphan      bool
	Phase       string
	// The snapshot: the keys of the sandbox's retained history, each sorted.
	Tasks          []hostproto.TaskKey
	Tombstones     []hostproto.TaskKey
	DeleteRequests []hostproto.TaskKey
	Owners         []string
	Processes      []supervisor.ProcessIdentity
	Runs           []rolerun.Identity
	Hosts          []retirementHostTasks
}

func validSandboxRetirement(row sandboxRetirement) bool {
	if !fsguard.ValidID(row.SandboxID) || row.Phase != sandboxRetirementCleanup && row.Phase != sandboxRetirementPruning && row.Phase != sandboxRetirementForgetting {
		return false
	}
	if row.Orphan != (row.Incarnation == 0) {
		return false
	}
	if row.Orphan && (len(row.Hosts) != 0 || len(row.Tasks) != 0 || len(row.Tombstones) != 0 || len(row.DeleteRequests) != 0) {
		return false
	}
	return validRetirementProcessManifest(row)
}

// Called only after socket retirement and all owner/response producers have
// joined, under hostExit and m.mu held without a break until the prune. The
// snapshot takes the sandbox's retained history from the live maps and checks
// that it is complete and belongs to this incarnation.
func (m *Manager) snapshotSandboxRetirementLocked(sandbox string, lifetime *sandboxLifetime) (sandboxRetirement, error) {
	row := sandboxRetirement{SandboxID: sandbox, Phase: sandboxRetirementCleanup}
	if !m.retirementQuiescenceReadyLocked(sandbox) || m.sandboxLifetimes[sandbox] != lifetime {
		return row, ErrFailedPrecondition
	}
	if lifetime == nil {
		row.Orphan = true
		for _, contact := range m.taskServiceContacts {
			if contact.sandbox == sandbox && len(contact.pending) != 0 {
				return row, ErrFailedPrecondition
			}
		}
	} else {
		row.Incarnation = lifetime.row.Incarnation
	}
	// The abort-only arm relies on the retained original owner/history instead
	// of an infra Delete.
	abortOnly := lifetime != nil && m.releasedAbortSandboxEligibleLocked(sandbox, lifetime)
	var abortOwner bool
	if _, noted := m.taskServiceDirectoryLocked(sandbox); noted {
		return row, ErrFailedPrecondition
	}
	if _, published := m.taskServiceSocketLocked(sandbox); published {
		return row, ErrFailedPrecondition
	}
	for key, intent := range m.deleteRequests {
		if intent.SandboxID != sandbox {
			continue
		}
		if row.Orphan {
			return row, ErrFailedPrecondition
		}
		if abortOnly || intent.SandboxIncarnation != row.Incarnation || intent.Key.Validate() != nil || intent.Key != key {
			return row, ErrCorrupt
		}
		row.DeleteRequests = append(row.DeleteRequests, key)
	}
	for key, live := range m.tasks {
		if live.SandboxID != sandbox {
			continue
		}
		if row.Orphan {
			return row, ErrFailedPrecondition
		}
		if abortOnly {
			return row, ErrCorrupt
		}
		task := taskRowFrom(live)
		if task.Key.Validate() != nil || task.Key != key || !task.Finalized || task.Reservation {
			return row, ErrCorrupt
		}
		owner := m.ownerRows[task.Key.Generation.OwnerSession]
		if owner == nil || owner.SandboxID != sandbox || owner.BootID != task.Key.Generation.BootID || task.Key.Generation.CreateSequence > owner.FinalizedHighWater {
			return row, ErrCorrupt
		}
		if !terminalCreateAbort(live) && (task.SandboxIncarnation != row.Incarnation || task.AnnotationFamily != lifetime.row.AnnotationFamily ||
			task.Key.Generation.OwnerSession != lifetime.row.OwnerSession || !validBundleMetadata(task.BundleIdentity, task.AnnotationFamily)) {
			return row, ErrCorrupt
		}
		row.Tasks = append(row.Tasks, key)
	}
	for key, tomb := range m.tombstones {
		if tomb.SandboxID != sandbox {
			continue
		}
		if row.Orphan {
			return row, ErrFailedPrecondition
		}
		if tomb.Key != key || !tomb.Finalized || !m.validDeletedBundleTombstone(tomb) {
			return row, ErrCorrupt
		}
		row.Tombstones = append(row.Tombstones, key)
	}
	for session, owner := range m.ownerRows {
		if owner.SandboxID != sandbox {
			continue
		}
		if owner.Session != session || !owner.Expired || owner.FinalizedHighWater != owner.LastCreateSequence || row.Orphan && owner.LastCreateSequence != 0 {
			return row, ErrCorrupt
		}
		if abortOnly {
			if owner.Session == lifetime.row.OwnerSession {
				abortOwner = true
			} else if owner.LastCreateSequence != 0 {
				return row, ErrCorrupt
			}
		}
		row.Owners = append(row.Owners, session)
	}
	if abortOnly && !abortOwner {
		return row, ErrCorrupt
	}
	for _, keys := range [][]hostproto.TaskKey{row.Tasks, row.Tombstones, row.DeleteRequests} {
		sort.Slice(keys, func(i, j int) bool { return retirementTaskKeyLess(keys[i], keys[j]) })
	}
	sort.Strings(row.Owners)
	if !validSandboxRetirement(row) {
		return row, ErrCorrupt
	}
	return row, nil
}

// retirementLifetimeMatches reports whether the sandbox's lifetime is still
// there (it must then be the retiring one of this incarnation); an orphan has
// none.
func (m *Manager) retirementLifetimeMatches(row sandboxRetirement) (bool, error) {
	lifetime := m.sandboxLifetimes[row.SandboxID]
	if row.Orphan {
		if lifetime != nil {
			return false, ErrCorrupt
		}
		return false, nil
	}
	if m.sandboxHighWater < row.Incarnation {
		return false, ErrCorrupt
	}
	if lifetime == nil {
		return false, nil
	}
	current := lifetime.row
	if current.SchemaVersion != diag.RecordSchema || current.SandboxID != row.SandboxID || current.Incarnation != row.Incarnation || !current.Retiring {
		return false, ErrCorrupt
	}
	return true, nil
}

// pruneSandboxRetirementLocked runs in the same uninterrupted hold of hostExit
// and m.mu as the snapshot. It subtracts the sandbox's tasks from the Host exit
// summaries; dropRetiredSandboxMemoryLocked then removes the sandbox's live
// entries (lifetime, tasks, tombstones, owners and delete requests) in the
// same hold.
func (m *Manager) pruneSandboxRetirementLocked(row sandboxRetirement) error {
	if !validSandboxRetirement(row) || row.Phase != sandboxRetirementPruning {
		return ErrCorrupt
	}
	if _, err := m.retirementLifetimeMatches(row); err != nil {
		return err
	}
	return m.pruneSandboxRetirementHostBatches(row)
}

// checkSandboxPrunedLocked is for a forgetting phase resumed by the worker:
// nothing of the sandbox may have appeared since the prune, and its lifetime
// must not have come back.
func (m *Manager) checkSandboxPrunedLocked(row sandboxRetirement) error {
	for _, task := range m.tasks {
		if task.SandboxID == row.SandboxID {
			return ErrCorrupt
		}
	}
	for _, tomb := range m.tombstones {
		if tomb.SandboxID == row.SandboxID {
			return ErrCorrupt
		}
	}
	for _, intent := range m.deleteRequests {
		if intent.SandboxID == row.SandboxID {
			return ErrCorrupt
		}
	}
	for _, owner := range m.ownerRows {
		if owner.SandboxID == row.SandboxID {
			return ErrCorrupt
		}
	}
	lifetime, err := m.retirementLifetimeMatches(row)
	if err != nil {
		return err
	}
	if lifetime {
		return ErrCorrupt
	}
	return nil
}
