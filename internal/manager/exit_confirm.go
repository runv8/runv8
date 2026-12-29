package manager

import (
	"context"
	"sort"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/crioexits"
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/supervisor"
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
	keys := make(map[hostproto.TaskKey]struct{}, len(batch.Tasks))
	for _, taskKey := range batch.Tasks {
		keys[taskKey] = struct{}{}
	}
	assigned := found
	for taskKey, task := range m.tasks {
		if task.Kind == TaskApp && task.Host == identity {
			assigned = true
			// The complete Host-owned key inventory also includes tasks whose
			// reservation a successful Forget already released; this batch
			// releases the rest. A later Finalize can replace their
			// assignment rows with trusted tombstones.
			keys[taskKey] = struct{}{}
		}
	}
	// A finalized task has released what the Host held and is in no inventory:
	// the batch names the tasks the Host still owns, and the keys a batch
	// already started.
	if !assigned {
		return false, nil
	}
	ordered := make([]hostproto.TaskKey, 0, len(keys))
	for taskKey := range keys {
		ordered = append(ordered, taskKey)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].Generation.OwnerSession != ordered[j].Generation.OwnerSession {
			return ordered[i].Generation.OwnerSession < ordered[j].Generation.OwnerSession
		}
		if ordered[i].Generation.CreateSequence != ordered[j].Generation.CreateSequence {
			return ordered[i].Generation.CreateSequence < ordered[j].Generation.CreateSequence
		}
		return ordered[i].TaskID < ordered[j].TaskID
	})
	batch = hostExitRow{SchemaVersion: diag.RecordSchema, Identity: identity, Tasks: ordered}
	// Record the complete affected-key set before changing task state. A
	// retry after an error in the following loop includes this key list again.
	m.putHostExitLocked(batch)
	for _, taskKey := range ordered {
		if err := stopContextError(ctx); err != nil {
			return false, err
		}
		task := m.tasks[taskKey]
		if task == nil {
			if tombstone, ok := m.tombstones[taskKey]; ok && tombstone.Finalized && tombstone.Key == taskKey {
				continue
			}
			// Neither a live task nor its finalized tombstone: the task is not
			// known any more.
			return false, ErrNotFound
		}
		if task.Kind != TaskApp || task.Host != identity {
			return false, ErrFailedPrecondition
		}
		// Inventory membership is independent of terminal mutation. An
		// already confirmed, released task keeps its original Exit and
		// DestroyAck; the Host proof only seals its membership in this batch.
		if task.settle >= settleSettled {
			continue
		}
		if terminalErr := m.markHostFailureWithContextLocked(ctx, task); terminalErr != nil {
			return false, terminalErr
		}
	}
	// Mark the batch complete only after each task is terminal and its
	// reservation released.
	if err := stopContextError(ctx); err != nil {
		return false, err
	}
	batch.Complete = true
	m.putHostExitLocked(batch)
	m.logHostExitRecorded(batch)
	return true, nil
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
	if task == nil || task.Finalized || task.settle >= settleSettled {
		m.staleTaskEvents++
		return nil
	}
	switch task.settle {
	case settleOpen, settlePreparing, settlePrepared:
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", "receipt", errReceiptFit)
		return errReceiptFit
	}
	if err := m.receiveTaskReceiptLocked(task, identity, ack, receiptCall{}); err != nil {
		return err
	}
	m.runTaskListLocked(task)
	return nil
}

// receiptExit is the exit a task's receipt gives: the code of what the Host
// carried out (TERM 143, KILL 137, a timeout or a failed initialization 1).
// A receipt of kind none, whose task never crossed Initialize's entry gate,
// ran nothing a termination could stop: the cause of its end decides, 1 for
// a Create or a Start that failed or was aborted, 0 for a deletion or the
// loss of its owner, and the receipt's own code otherwise.
func receiptExit(ack hostproto.DestroyAck, cause string) Exit {
	code, reason := destroyAckExit(ack)
	if ack.ExecutionKind == hostproto.DestroyExecutionNone {
		switch cause {
		case endCauseCreateFailed, endCauseAborted, endCauseStartFailed:
			code, reason = 1, "released before it ran: "+cause
		case endCauseDeleted, endCauseOwnerLost:
			code, reason = 0, "released before it ran: "+cause
		}
	}
	last := ack.LogSeq
	return Exit{Code: code, Message: reason, LogSeq: &last}
}

// nothingAdmittedExit is the exit of a task no Host admitted (row 2), by the
// cause of its end: 1 for a Create refused, failed or aborted (and a Start
// that failed), 0 for a deletion or the loss of its owner, 143 or 137 for a
// Stop by the end wanted, and 137 for the loss of its Front.
func nothingAdmittedExit(cause string, want taskEndWant) Exit {
	message := "released before it was admitted: " + cause
	switch cause {
	case endCauseDeleted, endCauseOwnerLost:
		return Exit{Code: 0, Message: message}
	case endCauseStopped:
		if want == endKill {
			return Exit{Code: destroyAckStatus(hostproto.DestroyCauseKill), Message: message}
		}
		return Exit{Code: destroyAckStatus(hostproto.DestroyCauseTerm), Message: message}
	case endCauseFrontLost:
		return Exit{Code: destroyAckStatus(hostproto.DestroyCauseKill), Message: message}
	}
	return Exit{Code: 1, Message: message}
}

func destroyAckExit(ack hostproto.DestroyAck) (int32, string) {
	switch ack.Cause {
	case hostproto.DestroyCauseTerm:
		return destroyAckStatus(ack.Cause), "term"
	case hostproto.DestroyCauseKill:
		return destroyAckStatus(ack.Cause), "kill"
	case hostproto.DestroyCauseTimeout:
		return destroyAckStatus(ack.Cause), "timeout"
	case hostproto.DestroyCauseInitializeFailure:
		return destroyAckStatus(ack.Cause), "initialize_failure"
	default:
		return 1, "invalid_destroy_ack"
	}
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
	m.leaveExitFileLocked(task)
	return exit
}

// leaveExitFileLocked leaves the empty file named after task's container in
// CRI-O's exits directory, as conmon does: CRI-O learns by it of an exit that
// no Wait of its own tells it of. A Create that failed is told by its answer,
// and CRI-O would leave the file of a container it has dropped. A failure is
// logged and changes nothing.
func (m *Manager) leaveExitFileLocked(task *taskRecord) {
	if m.cfg.CrioExitsDir == "" || !createPublished(task) {
		return
	}
	err := crioexits.Leave(m.cfg.CrioExitsDir, task.Key.TaskID)
	if err == nil {
		return
	}
	r := diag.New(diag.LevelWarn, diag.EventTaskExitFileFailed)
	r.Result, r.Scope, r.Next = diag.ResultFailed, diag.ScopeTask, diag.NextNone
	taskFields(&r, task)
	diag.Classify(err, managerSentinels...).Apply(&r)
	m.emitLocked(r)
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
