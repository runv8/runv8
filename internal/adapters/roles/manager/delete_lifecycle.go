package manager

import (
	"context"
	"errors"
	"syscall"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// retireInfra retires an infra task by the ordinary Delete and FinalizeTask.
// One started meanwhile cannot be deleted yet: it is stopped, which ends it, and
// deleted then, unless the request has ended by that time. Once the task is
// deleted, FinalizeTask is tried even then; it can itself fail for that.
func (m *Manager) retireInfra(ctx context.Context, key hostproto.TaskKey) error {
	err := m.Delete(ctx, key)
	if errors.Is(err, ErrFailedPrecondition) {
		if err := m.Stop(ctx, key, StopRequest{Signal: uint32(syscall.SIGKILL)}); err != nil {
			return err
		}
		if err := stopContextError(ctx); err != nil {
			return err
		}
		err = m.Delete(ctx, key)
	}
	if err != nil {
		return err
	}
	return m.FinalizeTask(ctx, key)
}

// Delete deletes a task. The sandbox transition deleteTask takes is released
// here, after deleteTask has returned, and not by a deferred call: its release
// takes m.mu, which a panic can leave held by the manual regions of deleteTask
// and its callees, and a deferred release would wait for it for ever instead of
// letting the panic end the process.
func (m *Manager) Delete(ctx context.Context, key hostproto.TaskKey) error {
	attempt := func() error {
		var release func()
		err := m.deleteTask(ctx, key, &release)
		if release != nil {
			release()
		}
		return err
	}
	err := attempt()
	if errors.Is(err, errTaskGone) {
		// Answered as for a task that is gone. Once is enough: a finalized or
		// removed task is not found as a live one again.
		err = attempt()
	}
	if err == nil {
		// Before the answer: the container runtime removes its exit file once
		// its Delete has succeeded, so a first telling later than that would
		// leave one behind. A telling that fails does not fail the Delete: it
		// is tried again.
		if tellErr := m.exits.TellNow(container(key)); tellErr != nil {
			m.warnExitNotice(tellErr, 1)
		}
	}
	return err
}

func (m *Manager) deleteTask(ctx context.Context, key hostproto.TaskKey, held *func()) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	m.lockRPC(ctx)
	task, owner, err := m.authorizeKeyLocked(ctx, key)
	if err != nil {
		if errors.Is(err, ErrTaskFinalized) {
			accessErr := m.finalizedBundleTaskAccessLocked(owner, key)
			var settled deleteTarget
			var answer api.DeleteDeadResponse
			answered := false
			if accessErr == nil {
				if target, ok := m.deleteTargetByKeyLocked(key); ok && target.identity != nil {
					accessErr = m.recordTaskServiceDeleteLocked(target)
					settled = target
					answer, answered = m.deleteAnswerLocked(key)
				}
			}
			m.unlockRPC()
			if accessErr == nil && answered {
				_, _, accessErr = m.confirmDeleteAnswer(settled, answer)
			}
			return accessErr
		}
		m.unlockRPC()
		return err
	}
	if task.BundleIdentity == nil {
		return m.deleteTaskLocked(ctx, task)
	}
	target := deleteTargetForTask(task)
	if task.Kind == TaskInfra && !taskExitConfirmed(task) {
		if !infraDeletable(task) || m.hasUnsettledChildrenLocked(task.SandboxID, key) {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		sandbox := task.SandboxID
		m.unlockRPC()
		release, err := m.acquireSandboxTransition(ctx, sandbox)
		if err != nil {
			return err
		}
		*held = release
		err = func() error {
			m.lockRPC(ctx)
			defer m.unlockRPC()
			task, _, err = m.authorizeKeyLocked(ctx, key)
			if errors.Is(err, ErrTaskFinalized) {
				return errTaskGone // finalized while this Delete waited
			}
			if err != nil {
				return err
			}
			if taskExitConfirmed(task) {
				return nil // meanwhile: the fence below finds nothing to stop
			}
			if !infraDeletable(task) || m.hasUnsettledChildrenLocked(sandbox, key) {
				return ErrFailedPrecondition
			}
			// Reserve the stop while still locked; Start does not use the sandbox
			// transition and must not cross the state recheck before the OS fence.
			m.setStopIntentLocked(task, uint32(syscall.SIGKILL))
			return nil
		}()
		if err != nil {
			return err
		}
		// A created infra already has a Front run. Its end must come from the
		// same ended evidence as for an infra stopped after Start.
		if err := m.fenceInfraAfterTaskServiceLossWithTransition(ctx, key, sandbox); err != nil {
			return err
		}
		m.lockRPC(ctx)
		task = m.tasks[key]
		if task == nil {
			m.unlockRPC()
			return ErrUnknownTask
		}
	}
	if task.Kind == TaskApp && (task.State == StateCreated || task.end.want != endNone && !taskExitConfirmed(task)) {
		// The task's end can outlast this request: its deletion is recorded
		// before the wait, and the sandbox's deletion worker deletes and
		// finalizes it once its exit is committed, whether or not this
		// request, or a retry, is still there.
		if err := m.recordTaskServiceDeleteLocked(target); err != nil {
			m.unlockRPC()
			return err
		}
	}
	if err := m.deleteTaskLocked(ctx, task); err != nil {
		return err
	}
	m.lockRPC(ctx)
	if err := m.recordTaskServiceDeleteLocked(target); err != nil {
		m.unlockRPC()
		return err
	}
	answer, answered := m.deleteAnswerLocked(key)
	m.unlockRPC()
	if answered {
		_, _, err := m.confirmDeleteAnswer(target, answer)
		return err
	}
	return nil
}

// taskGoneLocked reports a retained task that is no longer the live entry. A
// handler that drops m.mu re-checks this before changing the task again, so a
// removed task is never marked, counted or logged as changed.
func (m *Manager) taskGoneLocked(task *taskRecord) bool {
	return task.Finalized || m.tasks[task.Key] != task
}

// deleteTaskLocked enters with m.mu held and releases it on every return. When
// the task is gone after the wait for its exit, it returns errTaskGone; Delete
// then answers as for a task that is gone.
func (m *Manager) deleteTaskLocked(ctx context.Context, task *taskRecord) error {
	if task.State == StateDeleted {
		m.unlockRPC()
		return nil
	}
	if task.Kind == TaskApp && (task.State == StateCreated || task.end.want != endNone && !taskExitConfirmed(task)) {
		// A CREATED app is ended through its record, whose list has the Host
		// end and release it; this Delete, and any retried one, waits for
		// its exit within ctx, then deletes it as a stopped task.
		if task.State == StateCreated {
			m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
			m.requestTaskEndLocked(task, endCauseDeleted, endKill)
			m.taskChangedLocked(task)
		}
		if err := m.awaitTaskLocked(ctx, task, func(task *taskRecord) bool {
			return taskExitConfirmed(task) || m.taskGoneLocked(task)
		}); errors.Is(err, ErrManagerNotReady) {
			m.unlockRPC()
			return err
		} else if err != nil {
			refusal := m.taskEndRefusalLocked(ctx, task, api.MethodDelete)
			m.unlockRPC()
			return refusal
		}
		if m.taskGoneLocked(task) {
			m.unlockRPC()
			return errTaskGone
		}
		if task.State == StateDeleted {
			// A Delete that waited with this one deleted it first.
			m.unlockRPC()
			return nil
		}
	}
	if task.State == StateRunning || task.State == StateStarting || task.State == StateStopping || task.State == StateFencing {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	if task.State != StateCreated && task.State != StateStopped {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	if task.Exit == nil {
		m.markTerminalLocked(task, 0, "task deleted")
	}
	m.setTaskLifecycleLocked(task, StateDeleted, task.Finalized)
	task.UpdatedAt = time.Now().UTC()
	m.taskChangedLocked(task)
	m.signalTaskLocked(task)
	m.unlockRPC()
	return nil
}

func (m *Manager) FinalizeTask(ctx context.Context, key hostproto.TaskKey) error {
	var release func()
	err := m.finalizeTask(ctx, key, &release)
	// The sandbox transition's release takes m.mu: it runs only after a normal
	// return, so a panic under m.mu ends the process.
	if release != nil {
		release()
	}
	return err
}

// finalizeTask is FinalizeTask; an infra task's sandbox transition is handed
// back in held, for the caller to release.
func (m *Manager) finalizeTask(ctx context.Context, key hostproto.TaskKey, held *func()) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	m.lockRPC(ctx)
	task, owner, err := m.authorizeKeyLocked(ctx, key)
	if err != nil {
		if errors.Is(err, ErrTaskFinalized) {
			accessErr := m.finalizedBundleTaskAccessLocked(owner, key)
			m.unlockRPC()
			return accessErr
		}
		m.unlockRPC()
		return err
	}
	if task.State != StateDeleted && task.State != StateStopped {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	if task.Kind == TaskInfra && m.hasUnsettledChildrenLocked(task.SandboxID, task.Key) {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	if task.Finalized {
		m.unlockRPC()
		return nil
	}
	sandbox, kind := task.SandboxID, task.Kind
	m.unlockRPC()
	if kind == TaskInfra {
		releaseTransition, err := m.acquireSandboxTransition(ctx, sandbox)
		if err != nil {
			return err
		}
		*held = releaseTransition
	}
	m.lockRPC(ctx)
	task, owner, err = m.authorizeKeyLocked(ctx, key)
	if err != nil {
		if errors.Is(err, ErrTaskFinalized) {
			accessErr := m.finalizedBundleTaskAccessLocked(owner, key)
			m.unlockRPC()
			return accessErr
		}
		m.unlockRPC()
		return err
	}
	if task.State != StateDeleted && task.State != StateStopped || task.Finalized {
		m.unlockRPC()
		if task.Finalized {
			return nil
		}
		return ErrFailedPrecondition
	}
	if task.Kind == TaskInfra && m.hasUnsettledChildrenLocked(task.SandboxID, task.Key) {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	return m.finalizeTaskResourcesLocked(ctx, task)
}

// finalizeTaskResourcesLocked enters with m.mu held. For infra, the caller
// also owns its sandbox transition. It releases m.mu on every return. An app
// task, which FinalizeTask alone brings here, is finalized by its list once its
// Host released it: this waits for that within ctx (awaitTaskFinalizedLocked).
func (m *Manager) finalizeTaskResourcesLocked(ctx context.Context, task *taskRecord) error {
	sandbox, kind := task.SandboxID, task.Kind
	if kind == TaskInfra && task.frontEnsurePending {
		m.unlockRPC()
		return ErrUncertainCleanup
	}
	if kind == TaskApp {
		err := m.awaitTaskFinalizedLocked(ctx, task)
		m.unlockRPC()
		return err
	}
	front := task.Front
	aborted := task.Aborted && task.createClosed && task.createErr != nil && front.Validate() == nil
	m.unlockRPC()
	if kind == TaskInfra && !task.FrontReleased {
		retired := false
		if aborted {
			var current bool
			_, retired, current = m.abortedFrontEvidence(sandbox, front)
			if !retired && !current {
				return ErrUncertainCleanup
			}
		}
		if !retired {
			if err := m.deps.Sandboxes.Release(ctx, sandbox); err != nil {
				return err
			}
		}
	}
	m.lockRPC(ctx)
	if task.Finalized {
		m.unlockRPC()
		return nil
	}
	if kind == TaskInfra {
		task.FrontReleased = true
	}
	m.setTaskLifecycleLocked(task, task.State, true)
	task.UpdatedAt = time.Now().UTC()
	err := m.finalizeTaskLocked(task)
	m.unlockRPC()
	return err
}

func (m *Manager) finalizeTaskLocked(task *taskRecord) error {
	if prior, exists := m.tombstones[task.Key]; exists && !sameTombstoneTaskOutcome(prior, tombstoneForTask(task)) {
		m.poisonLocked("finalize_failed", "finalized", ErrCorrupt)
		m.closeGroupForTaskLocked(task, "finalize_failed")
		return ErrCorrupt
	}
	if task.Kind == TaskInfra && task.Aborted && task.Exit == nil {
		if task.FrontAbortDisposition != frontAbortShared &&
			!(task.FrontAbortDisposition == frontAbortReleased && task.FrontReleased) {
			return ErrUncertainCleanup
		}
	}
	if task.Kind == TaskInfra && task.Aborted && taskExitConfirmed(task) && task.Front.Validate() == nil && !task.FrontReleased {
		return ErrUncertainCleanup
	}
	m.taskChangedLocked(task)
	if err := m.putTombstoneLocked(tombstoneForTask(task)); err != nil {
		m.closeGroupForTaskLocked(task, "finalize_failed")
		return err
	}
	rowOwner := m.ownerRows[task.Key.Generation.OwnerSession]
	if rowOwner == nil {
		m.poisonLocked("finalize_failed", "finalized", ErrCorrupt)
		m.closeGroupForTaskLocked(task, "finalize_failed")
		return ErrManagerNotReady
	}
	newHighWater, highWaterErr := m.finalizedHighWaterLocked(rowOwner)
	if highWaterErr != nil {
		m.poisonLocked("finalize_failed", "finalized", highWaterErr)
		m.closeGroupForTaskLocked(task, "finalize_failed")
		return highWaterErr
	}
	if newHighWater > rowOwner.FinalizedHighWater {
		rowOwner.FinalizedHighWater = newHighWater
	}
	m.releaseReservationLocked(task)
	if m.pendingInfraFront[task.SandboxID] == task {
		delete(m.pendingInfraFront, task.SandboxID)
	}
	m.signalTaskLocked(task)
	m.forgetFinalizedTaskLocked(task)
	return nil
}

// forgetFinalizedTaskLocked removes a finalized task's row. Its tombstone, written
// by the finalization, keeps the answer; the owner's LastCreateSequence keeps
// the memory that the sequence was used.
func (m *Manager) forgetFinalizedTaskLocked(task *taskRecord) {
	if m.tasks[task.Key] != task {
		return
	}
	m.logTaskRetired(task)
	delete(m.byOwnerSequence, ownerSequence{session: task.Key.Generation.OwnerSession, sequence: task.Key.Generation.CreateSequence})
	m.removeTaskLocked(task.Key)
	if latestKey := sandboxTaskKey(task.SandboxID, task.Key.TaskID); m.latestBySandboxTask[latestKey] == task {
		delete(m.latestBySandboxTask, latestKey)
	}
}

// infraDeletable is the one test of the states in which Delete ends an infra
// task with no confirmed exit: CREATED, and the stop such a Delete (or the
// fence after its task service's loss) began on one and did not finish, its
// caller having left before the end of the Front's run was recorded: STOPPING
// with KILL, its Create published and no Start. A started infra task is ended
// by Stop alone.
func infraDeletable(task *taskRecord) bool {
	switch task.State {
	case StateCreated:
		return true
	case StateStopping:
		return task.StopSignal == uint32(syscall.SIGKILL) && createPublished(task) && !startPublished(task)
	}
	return false
}

func (m *Manager) hasUnsettledChildrenLocked(sandbox string, infra hostproto.TaskKey) bool {
	for _, task := range m.sandboxTasks[sandbox] {
		if task.Key != infra && task.Kind == TaskApp && !task.Finalized {
			return true
		}
	}
	return false
}

func childrenTerminalLocked(m *Manager, sandbox string, infra hostproto.TaskKey) bool {
	for _, task := range m.sandboxTasks[sandbox] {
		if task.Key != infra && task.Kind == TaskApp && !taskExitConfirmed(task) {
			return false
		}
	}
	return true
}
