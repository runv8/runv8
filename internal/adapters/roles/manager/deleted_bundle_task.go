package manager

import (
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
)

func copyTaskExit(exit *Exit) *Exit {
	if exit == nil {
		return nil
	}
	copy := *exit
	return &copy
}

func tombstoneForTask(task *taskRecord) tombstoneRow {
	row := tombstoneRow{
		SchemaVersion: diag.RecordSchema, SandboxID: task.SandboxID, TaskID: task.Key.TaskID, Key: task.Key,
		TaskKind: task.Kind, FrontAbortDisposition: task.FrontAbortDisposition,
		Finalized: task.Finalized,
	}
	if task.Finalized {
		row.FinalizedAt = task.UpdatedAt
	}
	if task.DestroyAck != nil {
		ack := *task.DestroyAck
		row.DestroyAck = &ack
	}
	// A pre-publication abort without exit evidence is not an exited task.
	// Never turn one into a CLI answer just because its transaction finalized.
	if task.BundleIdentity != nil && taskExitConfirmed(task) {
		row.SandboxIncarnation = task.SandboxIncarnation
		row.BundleDir = task.BundleDir
		row.BundleIdentity = cloneBundleIdentity(task.BundleIdentity)
		row.AnnotationFamily = task.AnnotationFamily
		row.Exit = copyTaskExit(task.Exit)
		row.SandboxPID = taskPID(task.Front)
	}
	return row
}

func (m *Manager) validDeletedBundleTombstone(row tombstoneRow) bool {
	if row.BundleIdentity == nil && row.AnnotationFamily == "" && row.SandboxIncarnation == 0 && row.BundleDir == "" && row.Exit == nil && row.SandboxPID == 0 {
		return row.Finalized
	}
	if !row.Finalized && !row.FinalizedAt.IsZero() {
		return false
	}
	lifetime := m.sandboxLifetimes[row.SandboxID]
	return row.BundleDir != "" && validBundleMetadata(row.BundleIdentity, row.AnnotationFamily) &&
		row.Exit != nil && row.Exit.Confirmed && !row.Exit.ExitedAt.IsZero() && row.SandboxPID >= 0 &&
		lifetime != nil && row.SandboxIncarnation != 0 && row.SandboxIncarnation == lifetime.row.Incarnation &&
		row.AnnotationFamily == lifetime.row.AnnotationFamily && row.Key.Generation.OwnerSession == lifetime.row.OwnerSession
}

func sameRecordedExit(a, b *Exit) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Code == b.Code && a.Message == b.Message && a.Confirmed == b.Confirmed && a.ExitedAt.Equal(b.ExitedAt)
}

// An exact trusted task row may enrich an older tombstone before compaction.
// A current pathname is never consulted, and mismatching metadata is corrupt.
func (m *Manager) enrichDeletedTaskTombstone(task *taskRecord, prior tombstoneRow) (tombstoneRow, error) {
	expected := tombstoneForTask(task)
	if expected.BundleIdentity == nil {
		if prior.BundleIdentity != nil {
			return prior, ErrCorrupt
		}
		return prior, nil
	}
	if prior.BundleIdentity != nil {
		if prior.SandboxIncarnation != expected.SandboxIncarnation || prior.BundleDir != expected.BundleDir ||
			*prior.BundleIdentity != *expected.BundleIdentity || prior.AnnotationFamily != expected.AnnotationFamily ||
			prior.SandboxPID != expected.SandboxPID || !sameRecordedExit(prior.Exit, expected.Exit) {
			return prior, ErrCorrupt
		}
		if expected.Finalized && !prior.Finalized {
			if err := m.putTombstoneLocked(expected); err != nil {
				return prior, err
			}
			return expected, nil
		}
		return prior, nil
	}
	expected.FinalizedAt = prior.FinalizedAt
	if err := m.putTombstoneLocked(expected); err != nil {
		return prior, err
	}
	return expected, nil
}

func (m *Manager) deletedTaskSnapshotLocked(ctxOwner *ownerCapability, row tombstoneRow) (Snapshot, error) {
	if row.BundleIdentity == nil || row.Exit == nil || !row.Exit.Confirmed {
		return Snapshot{}, ErrTaskFinalized
	}
	if ctxOwner == nil || row.SandboxID != ctxOwner.sandbox || row.Key.Generation.OwnerSession != ctxOwner.session || row.Key.Generation.BootID != ctxOwner.bootID {
		return Snapshot{}, ErrInvalidOwner
	}
	if !m.validDeletedBundleTombstone(row) {
		return Snapshot{}, ErrCorrupt
	}
	return Snapshot{Key: row.Key, State: StateDeleted, TaskKind: row.TaskKind, BundleDir: row.BundleDir, AnnotationFamily: row.AnnotationFamily, TaskPID: row.SandboxPID, Exit: copyTaskExit(row.Exit)}, nil
}

func (m *Manager) retainedTaskSnapshotLocked(owner *ownerCapability, key hostproto.TaskKey) (Snapshot, error) {
	row, ok := m.tombstones[key]
	if !ok {
		task := m.tasks[key]
		if task == nil || !task.Finalized {
			return Snapshot{}, ErrTaskFinalized
		}
		row = tombstoneForTask(task)
	}
	return m.deletedTaskSnapshotLocked(owner, row)
}

// Original inline-module finalization stays idempotent. New retained bundle
// records require the same sandbox/generation authority as their live task.
func (m *Manager) finalizedBundleTaskAccessLocked(owner *ownerCapability, key hostproto.TaskKey) error {
	row, ok := m.tombstones[key]
	if !ok {
		task := m.tasks[key]
		if task == nil || !task.Finalized {
			return ErrUnknownTask
		}
		row = tombstoneForTask(task)
	}
	if row.BundleIdentity == nil {
		return nil
	}
	_, err := m.deletedTaskSnapshotLocked(owner, row)
	return err
}

// putTombstoneLocked sets a task's tombstone in m.tombstones once it is a
// valid one; an invalid tombstone poisons the Manager.
func (m *Manager) putTombstoneLocked(row tombstoneRow) error {
	if !m.validDeletedBundleTombstone(row) {
		m.poisonLocked("record_corrupt", "write", ErrCorrupt)
		return ErrCorrupt
	}
	m.tombstones[row.Key] = row
	m.logTombstoneRecordedLocked(row)
	return nil
}

// A terminal tombstone precedes a CLI answer without claiming Finalize's Host
// receipt or Front release has completed. The exact task row remains until
// those obligations finish; finalization upgrades this same tombstone.
func (m *Manager) ensureDeleteTombstoneLocked(key hostproto.TaskKey) (tombstoneRow, error) {
	prior, exists := m.tombstones[key]
	task := m.tasks[key]
	if task == nil {
		if exists && prior.Finalized && m.validDeletedBundleTombstone(prior) && prior.BundleIdentity != nil {
			return prior, nil
		}
		return tombstoneRow{}, ErrUnknownTask
	}
	if unsettledDeleteCreate(task) {
		return tombstoneRow{}, ErrFailedPrecondition
	}
	expected := tombstoneForTask(task)
	if expected.BundleIdentity == nil || !taskExitConfirmed(task) {
		return tombstoneRow{}, ErrFailedPrecondition
	}
	if exists {
		row, err := m.enrichDeletedTaskTombstone(task, prior)
		if err == nil {
			m.tombstones[key] = row
		}
		return row, err
	}
	if err := m.putTombstoneLocked(expected); err != nil {
		return expected, err
	}
	return expected, nil
}

// A nonfinal receipt cannot stand in for a compacted task or discharge its
// resource obligations. It only records the same outcome as the retained row.
func pendingTombstoneMatchesTask(row tombstoneRow, task taskRow) bool {
	return !row.Finalized && row.FinalizedAt.IsZero() && row.SchemaVersion == diag.RecordSchema &&
		row.Key == task.Key && row.TaskID == task.Key.TaskID && row.SandboxID == task.SandboxID && row.TaskKind == task.TaskKind &&
		row.BundleDir != "" && row.BundleDir == task.BundleDir && row.SandboxIncarnation != 0 && row.SandboxIncarnation == task.SandboxIncarnation &&
		validBundleMetadata(row.BundleIdentity, row.AnnotationFamily) && task.BundleIdentity != nil && *row.BundleIdentity == *task.BundleIdentity &&
		row.AnnotationFamily == task.AnnotationFamily && row.FrontAbortDisposition == task.FrontAbortDisposition && row.SandboxPID == taskPID(task.Front) &&
		row.Exit != nil && row.Exit.Confirmed && !row.Exit.ExitedAt.IsZero() && sameRecordedExit(row.Exit, task.Exit)
}

func (m *Manager) pendingTombstoneMatchesRetainedTaskLocked(row tombstoneRow) bool {
	task := m.tasks[row.Key]
	return task != nil && pendingTombstoneMatchesTask(row, taskRowFrom(task))
}

func unsettledDeleteCreate(task *taskRecord) bool {
	return task != nil && !task.Finalized && (task.frontEnsurePending || !task.createClosed ||
		(task.createErr != nil || task.Aborted) && (!taskExitConfirmed(task) || task.Reservation))
}

// Compare before recording a newer task state. A published bundle outcome is
// immutable even when another cleanup path attempts to finalize its Create.
func sameTombstoneTaskOutcome(prior, expected tombstoneRow) bool {
	if prior.Key != expected.Key || prior.SandboxID != expected.SandboxID || prior.TaskID != expected.TaskID || prior.TaskKind != expected.TaskKind ||
		prior.FrontAbortDisposition != expected.FrontAbortDisposition {
		return false
	}
	if prior.BundleIdentity == nil {
		return prior.Finalized
	}
	return expected.BundleIdentity != nil && prior.SandboxIncarnation == expected.SandboxIncarnation && prior.BundleDir == expected.BundleDir &&
		*prior.BundleIdentity == *expected.BundleIdentity && prior.AnnotationFamily == expected.AnnotationFamily &&
		prior.SandboxPID == expected.SandboxPID && sameRecordedExit(prior.Exit, expected.Exit)
}
