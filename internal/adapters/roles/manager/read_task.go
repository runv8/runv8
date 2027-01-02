package manager

import (
	"context"
	"errors"
	"os"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

func (m *Manager) State(ctx context.Context, key hostproto.TaskKey) (Snapshot, error) {
	if ctx == nil {
		return Snapshot{}, ErrInvalidOwner
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	task, owner, err := m.authorizeKeyLocked(ctx, key)
	if errors.Is(err, ErrTaskFinalized) {
		return m.retainedTaskSnapshotLocked(owner, key)
	}
	if err != nil {
		return Snapshot{}, err
	}
	return snapshotOf(task), nil
}

func (m *Manager) LookupTask(ctx context.Context, taskID string) (Snapshot, error) {
	if ctx == nil || !fsguard.ValidID(taskID) {
		return Snapshot{}, ErrUnknownTask
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	owner, err := m.authorizeLocked(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	sandbox := owner.sandbox
	if task := m.byOwnerSequence[ownerSequence{session: owner.session, sequence: m.latestSequenceForTaskLocked(owner.session, taskID)}]; task != nil && task.Key.TaskID == taskID {
		return m.lookupSnapshotLocked(ctx, task.Key)
	}
	scopeSession := owner.session
	var retained *tombstoneRow
	legacy := false
	consider := func(row tombstoneRow) {
		if row.SandboxID != sandbox || row.TaskID != taskID || !row.Finalized {
			return
		}
		if row.BundleIdentity == nil {
			legacy = true
		}
		if row.Key.Generation.OwnerSession != scopeSession {
			return
		}
		if retained == nil || retained.Key.Generation.CreateSequence < row.Key.Generation.CreateSequence {
			copy := row
			retained = &copy
		}
	}
	// A failed Create may have set Finalized+Exit before any tombstone exists.
	// Inline row-only tasks deliberately retain their original Lookup behavior.
	for _, task := range m.tasks {
		if task.Finalized && task.BundleIdentity != nil {
			consider(tombstoneForTask(task))
		}
	}
	for _, row := range m.tombstones {
		consider(row)
	}
	if retained != nil {
		return m.deletedTaskSnapshotLocked(owner, *retained)
	}
	if legacy {
		return Snapshot{}, ErrTaskFinalized
	}
	return Snapshot{}, ErrUnknownTask
}

// A lookup returns the same authorized snapshot as State while task selection,
// owner lease validation, and the snapshot remain under one Manager lock.
func (m *Manager) lookupSnapshotLocked(ctx context.Context, key hostproto.TaskKey) (Snapshot, error) {
	task, owner, err := m.authorizeKeyLocked(ctx, key)
	if errors.Is(err, ErrTaskFinalized) {
		return m.retainedTaskSnapshotLocked(owner, key)
	}
	if err != nil {
		return Snapshot{}, err
	}
	return snapshotOf(task), nil
}

func (m *Manager) Wait(ctx context.Context, key hostproto.TaskKey) (Exit, error) {
	if ctx == nil {
		return Exit{}, ErrInvalidOwner
	}
	diagAdmitted := false
	for {
		m.mu.Lock()
		task, owner, err := m.authorizeKeyLocked(ctx, key)
		if errors.Is(err, ErrTaskFinalized) {
			snapshot, retainedErr := m.retainedTaskSnapshotLocked(owner, key)
			m.mu.Unlock()
			if retainedErr != nil {
				return Exit{}, retainedErr
			}
			return *snapshot.Exit, nil
		}
		if err != nil {
			m.mu.Unlock()
			return Exit{}, err
		}
		if task.Exit != nil && task.Exit.Confirmed {
			exit := *task.Exit
			m.mu.Unlock()
			return exit, nil
		}
		changed := task.changed
		if !diagAdmitted {
			diagAdmitted = true
			m.rpcStage(ctx, "admitted")
		}
		// The caller's end is answered here alone, in the hold that found the
		// exit not confirmed: one confirmed before the end was seen wins.
		err = ctx.Err()
		m.mu.Unlock()
		if err != nil {
			m.logOperationDeadline(ctx, api.MethodWait, "wait", err)
			return Exit{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
		}
	}
}

// AwaitTaskGone waits until the record of key is finalized, or is no longer
// known. It only reads: nothing is asked of the task or of its record. It
// returns an error when it cannot tell: the caller ends, its authorization
// does, or the Manager takes no more work.
func (m *Manager) AwaitTaskGone(ctx context.Context, key hostproto.TaskKey) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	for {
		m.mu.Lock()
		task, _, err := m.authorizeKeyLocked(ctx, key)
		if err != nil {
			m.mu.Unlock()
			if errors.Is(err, ErrTaskFinalized) || errors.Is(err, ErrUnknownTask) {
				return nil
			}
			return err
		}
		changed := task.changed
		err = ctx.Err()
		m.mu.Unlock()
		if err != nil {
			return err
		}
		select {
		case <-changed:
		case <-ctx.Done():
		}
	}
}

// taskPID is the task PID the runtime sees for a sandbox: the Front runs
// inside the Manager, so it is the Manager's own PID once a Front is assigned.
func taskPID(identity FrontIdentity) int {
	if identity.RunID == "" {
		return 0
	}
	return os.Getpid()
}

func snapshotOf(task *taskRecord) Snapshot {
	snapshot := Snapshot{
		Key: task.Key, State: shownState(task), TaskKind: task.Kind, BundleDir: task.BundleDir, AnnotationFamily: task.AnnotationFamily,
		Stdout: task.Stdout, Stderr: task.Stderr, Terminal: task.Terminal,
		TaskPID: taskPID(task.Front), HostID: task.Host.SpawnID, HostPID: task.Host.PID, WorkerID: task.WorkerID,
	}
	if task.Exit != nil {
		exit := *task.Exit
		snapshot.Exit = &exit
	}
	return snapshot
}

func (m *Manager) latestSequenceForTaskLocked(session, taskID string) uint64 {
	var sequence uint64
	for key, task := range m.byOwnerSequence {
		if key.session == session && task.Key.TaskID == taskID && key.sequence > sequence && !task.Finalized {
			sequence = key.sequence
		}
	}
	return sequence
}
