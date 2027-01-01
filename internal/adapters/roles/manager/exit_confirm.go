package manager

import (
	"context"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/node/domain/instance"
	"github.com/runv8/runv8/internal/node/usecase/recover"
)

// writeHostExitBatchLocked writes the exit batch of a Host whose exit is
// proven, from what names it now: every task row bound to it and a batch
// already started (a finalized task has no row and is in no new batch). Each task it lists gets the
// Host's exit (137) unless an outcome is already confirmed and released, and
// the batch is marked complete. It reports false, writing nothing, when
// nothing names the Host. The caller is the Host's end worker, holding
// hostExit and m.mu.
func (m *Manager) writeHostExitBatchLocked(ctx context.Context, identity supervisor.ProcessIdentity) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if identity.Role != supervisor.RoleHost || identity.Validate() != nil {
		return false, ErrFailedPrecondition
	}
	if err := stopContextError(ctx); err != nil {
		return false, err
	}
	if m.poisoned {
		return false, ErrManagerNotReady
	}
	batch, found := m.hostExitLocked(identity.SpawnID)
	if found && batch.Identity != identity {
		m.poisonLocked("record_corrupt", "record_exit_batch", ErrCorrupt)
		return false, ErrCorrupt
	}
	return recover.CommitHostExit(recover.HostExitBatch[hostproto.TaskKey]{
		Started:  found,
		Previous: batch.Tasks,
		Assignments: func(add func(hostproto.TaskKey)) {
			// Include retained assignments even after a successful Forget.
			for key, task := range m.tasks {
				if task.Kind == TaskApp && task.Host == identity {
					add(key)
				}
			}
		},
		Less: func(a, b hostproto.TaskKey) bool {
			if a.Generation.OwnerSession != b.Generation.OwnerSession {
				return a.Generation.OwnerSession < b.Generation.OwnerSession
			}
			if a.Generation.CreateSequence != b.Generation.CreateSequence {
				return a.Generation.CreateSequence < b.Generation.CreateSequence
			}
			return a.TaskID < b.TaskID
		},
		Check: func() error { return stopContextError(ctx) },
		Record: func(keys []hostproto.TaskKey, complete bool) {
			row := hostExitRow{SchemaVersion: diag.RecordSchema, Identity: identity, Tasks: keys, Complete: complete}
			m.putHostExitLocked(row)
			if complete {
				m.logHostExitRecorded(row)
			}
		},
		Settle: func(key hostproto.TaskKey) error {
			return m.settleHostExitTaskLocked(ctx, identity, key)
		},
	})
}

func (m *Manager) settleHostExitTaskLocked(ctx context.Context, identity supervisor.ProcessIdentity, key hostproto.TaskKey) error {
	task := m.tasks[key]
	if task == nil {
		if tombstone, ok := m.tombstones[key]; ok && tombstone.Finalized && tombstone.Key == key {
			return nil
		}
		return ErrNotFound
	}
	if task.Kind != TaskApp || task.Host != identity {
		return ErrFailedPrecondition
	}
	// The Host proof seals membership without replacing an already
	// confirmed and released instance's exit or receipt.
	if task.settle >= settleSettled {
		return nil
	}
	return m.markHostFailureWithContextLocked(ctx, task)
}

// markHostFailureWithContextLocked is used by the proof/batch path: the
// Host's proven exit is the task's evidence (commitTaskEvidenceLocked),
// committed whole in this hold unless the caller's deadline has passed. For a
// task whose exit is committed it only releases what the Host held, which an
// intended (idle) end does without a doubt; a task the Host ended without its
// exit is a failure of the Host.
func (m *Manager) markHostFailureWithContextLocked(ctx context.Context, task *taskRecord) error {
	if task == nil || task.Kind != TaskApp || task.Host.Role != supervisor.RoleHost {
		return ErrFailedPrecondition
	}
	if err := stopContextError(ctx); err != nil {
		return err
	}
	if !taskExitConfirmed(task) {
		m.raiseHostDoubtLocked(task.Host, task.Group, "host_failed")
	}
	m.commitTaskEvidenceLocked(task, taskEvidence{kind: evidenceHostExit})
	return nil
}

// receiveHostReceipt is the Host's DestroyAck event ended(r), reachable only
// from the Manager's authenticated host-event path. The pump's Host life and
// the record's Host are checked first. A record live, ending or ended takes
// it by receive (receiveTaskReceiptLocked), exactly as an answer's receipt:
// the first stands, an equal one is a duplicate, any other is a Host doubt.
// An open, preparing or prepared record can hold no receipt: a Host doubt.
// A record settled or finalized, or no record for that key, makes it stale:
// counted and dropped, as the key's sandbox may have retired while the Host
// lives on. The event clears no call out and takes no call. An error fences
// the Host.
func (m *Manager) receiveHostReceipt(identity supervisor.ProcessIdentity, ack hostproto.DestroyAck) error {
	if identity.Role != supervisor.RoleHost || identity.Validate() != nil || ack.Validate() != nil {
		return ErrFailedPrecondition
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if life := m.hostLifeOfLocked(identity); life == nil || life.identity != identity {
		return ErrFailedPrecondition
	}
	task := m.tasks[ack.Key]
	if task != nil && (task.Host != identity || task.Kind != TaskApp) {
		return ErrFailedPrecondition
	}
	disposition := instance.ReceiptStale
	if task != nil && !task.Finalized {
		disposition = instance.ClassifyReceipt(task.settle)
	}
	switch disposition {
	case instance.ReceiptStale:
		m.staleTaskEvents++
		return nil
	case instance.ReceiptImpossible:
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", "receipt", errReceiptFit)
		return errReceiptFit
	}
	if err := m.receiveTaskReceiptLocked(task, identity, ack, receiptCall{}); err != nil {
		return err
	}
	m.runTaskListLocked(task)
	return nil
}

func receiptExit(ack hostproto.DestroyAck, cause string) Exit {
	code, reason := instance.ReceiptExit(destroyAckStatus(ack.Cause), string(ack.Cause), ack.ExecutionKind == hostproto.DestroyExecutionNone, cause)
	last := ack.LogSeq
	return Exit{Code: code, Message: reason, LogSeq: &last}
}

func nothingAdmittedExit(cause string, want taskEndWant) Exit {
	code, message := instance.UnadmittedExit(cause, want, destroyAckStatus(hostproto.DestroyCauseTerm), destroyAckStatus(hostproto.DestroyCauseKill))
	return Exit{Code: code, Message: message}
}

// confirmExitLocked is the one setter of a task's confirmed exit. It refuses
// to overwrite an exit already confirmed and returns the exit in force; the
// caller sets the lifecycle.
func (m *Manager) confirmExitLocked(task *taskRecord, exit Exit) Exit {
	if taskExitConfirmed(task) {
		return *task.Exit
	}
	exit.Confirmed = true
	if exit.ExitedAt.IsZero() {
		exit.ExitedAt = time.Now().UTC()
	}
	task.Exit = &exit
	m.tellExitLocked(task)
	return exit
}

// resumeTaskLocked runs first wherever m.mu is taken again after a Host call
// about task. It reports whether another producer settled the task
// meanwhile: it is no longer the retained record, it is finalized, or it has
// a confirmed exit it did not have before the call (exitBefore), or the Host
// it is bound to has a proven exit whose batch is not written yet. The
// caller then ends with the outcome it returns and writes none of its own:
// errCreateHostExited for an exit (the Host's exit batch confirms it), else
// ErrFailedPrecondition. resumeCreateLocked adds what a Create's
// continuation also asks.
func (m *Manager) resumeTaskLocked(task *taskRecord, exitBefore bool) (bool, error) {
	switch {
	case m.tasks[task.Key] != task || task.Finalized:
		return true, ErrFailedPrecondition
	case !exitBefore && (taskExitConfirmed(task) || m.taskHostExitProvenLocked(task)):
		return true, errCreateHostExited
	}
	return false, nil
}

// taskHostExitProvenLocked reports whether the incarnation task is bound to
// has a proven exit (its end passed exit_proven).
func (m *Manager) taskHostExitProvenLocked(task *taskRecord) bool {
	life := m.hostLifeOfLocked(task.Host)
	return life != nil && life.step >= hostStepExitProven
}

// finalizeFailedCreatesLocked asks for the finalization of the failed
// Creates on identity that its exit batch settled: one that failed or was
// aborted while it ran. (A Create still waiting asks it itself when it
// fails.) No caller asks about them again; their workers finalize them.
func (m *Manager) finalizeFailedCreatesLocked(identity supervisor.ProcessIdentity) {
	for _, task := range m.tasks {
		if task.Kind == TaskApp && task.Host == identity && task.createClosed && task.createErr != nil && !task.Finalized {
			m.requestTaskFinalizeLocked(task, finalizeByAbort)
		}
	}
}

// resumeCreateLocked is resumeTaskLocked for a Create's placement, which is
// settled too when its Create was closed with an error meanwhile: it returns
// that recorded error. Any other settled task (an app's record settled by an
// end asked of it, finalized, or no longer the retained record) fails the
// Create here, in its own hold, so that no Create stays open for a task that
// is settled: an app's by failAppCreateLocked (the record's stored failure).
func (m *Manager) resumeCreateLocked(task *taskRecord) (bool, error) {
	if task.createClosed && task.createErr != nil {
		return true, task.createErr
	}
	settled, outcome := m.resumeTaskLocked(task, false)
	if !settled {
		return false, nil
	}
	if task.Kind == TaskApp {
		return true, m.failAppCreateLocked(task, outcome, false)
	}
	m.closeCreateLocked(task, outcome)
	return true, outcome
}

// errCreateHostExited ends a call whose task its Host's exit settled
// meanwhile: retryable, as a refusal is, and not a lack of capacity (the
// typed refusal host_exited, answered UNAVAILABLE).
var errCreateHostExited error = api.NewRefusal(api.ReasonHostExited, "", nil)
