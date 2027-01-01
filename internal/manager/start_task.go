package manager

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/hostproto"
)

// An app task's Start is decided on its record, as its Create is. Start
// takes initOut and writes Initialize in one hold (admitStartLocked), then
// waits on the record, its caller, poison and the Manager's close. The
// Initialize's applier writes its result into the record exactly once. Only
// the Start's own hold publishes RUNNING (decideStartLocked); every other
// outcome fails it through failStartLocked, which asks the end (Start
// failed, kill) when no end is wanted yet.

// startPublished is the one test that a task's Start published RUNNING.
// An app task's second Start, an Invoke's admission, the Front's choice of its
// task and the state a caller is shown (shownState) read it, and Delete reads
// it of an infra task (infraDeletable).
func startPublished(task *taskRecord) bool {
	return task.startClosed && task.startErr == nil
}

// shownState is the state a caller is shown for task (State, and the
// task service's status, which reads STOPPING and FENCING as running). A
// task whose Start has not published is never shown running: while its end
// completes (a failed or interrupted Start, or the Delete or fence of an
// unstarted infra task) it stays as it was before the Start (STARTING once an
// Initialize was written, else CREATED), until its exit makes it STOPPED. The
// record's own state is not changed.
func shownState(task *taskRecord) State {
	if startPublished(task) {
		return task.State
	}
	switch task.State {
	case StateRunning, StateStopping, StateFencing:
		if task.InitializeIssued {
			return StateStarting
		}
		return StateCreated
	}
	return task.State
}

func (m *Manager) closeStartLocked(task *taskRecord, err error) {
	if task.startClosed {
		return
	}
	task.startClosed, task.startErr = true, err
	m.signalTaskLocked(task)
}

// startApp is an app task's Start: the event Start on its record, then the
// wait for its decision. It enters with m.mu held and returns with it
// released.
func (m *Manager) startApp(ctx context.Context, task *taskRecord) error {
	written, err := m.admitStartLocked(ctx, task)
	if written {
		err = m.awaitStartLocked(ctx, task)
		if errors.Is(err, ErrInitializeDeadlineExceeded) {
			m.logOperationDeadline(ctx, api.MethodStart, "initialize", err)
		}
	}
	m.unlockRPC()
	return err
}

// admitHostWriteLocked is the one test a Start's Initialize and an Invoke
// pass in the hold that writes them, after their record's own: the Manager
// neither poisoned nor closing, the caller still there, its wire deadline
// (deadlineMS, already capped) still ahead, and the task's Host gate open.
// It takes nothing: on any refusal nothing is taken or written, and the
// record is as it was. It returns the Host life the write takes a call of.
// (A caller that leaves after this hold changes nothing of the written call,
// which its applier applies.)
func (m *Manager) admitHostWriteLocked(ctx context.Context, task *taskRecord, method hostproto.Method, deadlineMS int64, cause string) (*hostLife, error) {
	switch {
	case m.poisoned || m.lifecycleContext().Err() != nil:
		return nil, ErrManagerNotReady
	case ctx.Err() != nil:
		return nil, fmt.Errorf("the caller left before its %s was written: %w", method, ctx.Err())
	case deadlineMS <= time.Now().UnixMilli():
		return nil, fmt.Errorf("the caller's deadline passed before its %s was written: %w", method, context.DeadlineExceeded)
	}
	life := m.hostLifeOfLocked(task.Host)
	if task.backend == nil || life == nil || !m.hostGateOpenLocked(task, cause, task.backend) {
		return nil, fmt.Errorf("%w: %w", ErrFailedPrecondition, hostpool.ErrHostRefused)
	}
	return life, nil
}

// admitStartLocked is the event Start on the record. A Manager whose lifetime
// ended, or that is poisoned, writes nothing and refuses it. A Start that
// published is OK again while the record is live. A prepared record whose
// Create published, with no end wanted, that passes admitHostWriteLocked
// takes initOut and writes Initialize in this hold (live). Every other
// record (open, preparing, ending, ended, a Start out or failed) refuses it,
// and nothing changes. It reports whether Initialize was written.
func (m *Manager) admitStartLocked(ctx context.Context, task *taskRecord) (bool, error) {
	end := &task.end
	switch {
	case m.poisoned || m.lifecycleContext().Err() != nil:
		return false, ErrManagerNotReady
	case startPublished(task) && task.settle == settleLive:
		return false, nil
	case task.startClosed || task.settle != settlePrepared || !createPublished(task) || task.State != StateCreated ||
		end.want != endNone || task.Finalized:
		return false, ErrFailedPrecondition
	}
	deadline := m.deadlineUnixMS(ctx)
	life, err := m.admitHostWriteLocked(ctx, task, hostproto.MethodInitialize, deadline, "start_failed")
	if err != nil {
		return false, err
	}
	m.setTaskLifecycleLocked(task, StateStarting, task.Finalized)
	task.InitializeIssued = true
	task.settle = settleLive
	end.initOut, end.initOK, end.initEntry, end.initFailure = true, false, true, nil
	task.UpdatedAt = time.Now().UTC()
	m.taskChangedLocked(task)
	m.takeHostCallLocked(life)
	task.backend.Call(m.hostCallContext(ctx), task.Key, hostproto.MethodInitialize,
		hostproto.InitializePayload{DeadlineUnixMS: deadline},
		func(result hostpool.CallResult) { m.applyInitializeCall(task, life, result) })
	return true, nil
}

// awaitStartLocked waits on the record until the Start's own hold decides
// it (decideStartLocked). It wakes on the record's signal (also given by
// wakeAwaitedLocked, on poison and when its Host's gate closes), on its
// caller's end and on the Manager's close. It enters and returns with m.mu
// held.
func (m *Manager) awaitStartLocked(ctx context.Context, task *taskRecord) error {
	lifecycle := m.lifecycleContext()
	for {
		if decided, err := m.decideStartLocked(ctx, task); decided {
			return err
		}
		if task.changed == nil {
			task.changed = make(chan struct{})
		}
		changed := task.changed
		m.unlockRPC()
		select {
		case <-changed:
		case <-ctx.Done():
		case <-lifecycle.Done():
		}
		m.lockRPC(ctx)
	}
}

// decideStartLocked is the Start's one decision, in one hold of m.mu. RUNNING
// is published only when the record is live, its Initialize answered ok, no
// end wanted and no receipt held, the Host's gate open (hostGateOpenLocked),
// the Start's caller still there, and the Manager neither poisoned nor
// closing. While the Initialize is out and all else holds, the Start waits.
// Any other outcome fails it (failStartLocked) with what the record names.
func (m *Manager) decideStartLocked(ctx context.Context, task *taskRecord) (bool, error) {
	if task.startClosed {
		return true, task.startErr
	}
	end := &task.end
	closing := m.poisoned || m.lifecycleContext().Err() != nil
	alive := !closing && ctx.Err() == nil && end.want == endNone && end.receipt == nil && end.initFailure == nil &&
		task.settle == settleLive && m.tasks[task.Key] == task && !task.Finalized
	// A closed gate fails the Start at once, also with its Initialize still
	// out (whose applier clears initOut whenever it comes).
	alive = alive && m.hostGateOpenLocked(task, "start_failed", task.backend)
	switch {
	case alive && end.initOut:
		return false, nil
	case alive && end.initOK:
		// The Start's publication is the task's start: its record (and its
		// started phase) says so only here.
		task.InitializeCompleted = true
		m.setTaskLifecycleLocked(task, StateRunning, task.Finalized)
		task.UpdatedAt = time.Now().UTC()
		// A second app of the Pod takes the Pod's requests from the first: before its
		// start is recorded.
		for _, other := range m.sandboxTasks[task.SandboxID] {
			if other != task {
				m.revokeFrontLocked(other)
			}
		}
		m.taskChangedLocked(task)
		m.closeStartLocked(task, nil)
		return true, nil
	}
	var seen error
	switch {
	case end.initFailure != nil:
		seen = end.initFailure
	case closing:
		seen = ErrManagerNotReady
	case end.want != endNone || end.receipt != nil || task.settle != settleLive || m.tasks[task.Key] != task || task.Finalized:
		seen = startEndFailure(task)
	case ctx.Err() != nil:
		seen = fmt.Errorf("the Start's caller left before its Initialize was answered: %w", ctx.Err())
	default:
		// The Host's gate closed with no other failure known: whichever of
		// this hold and the Initialize's applier comes first, the Host's
		// outcome is uncertain.
		seen = initializeFailure(initHostFailure, "", hostpool.ErrHostRefused)
	}
	return true, m.failStartLocked(task, seen)
}

// startEndFailure is the error a Start fails with when the record's end came
// first: the end the Host took itself (its receipt with no end wanted), else
// the cause of the end wanted, else the Host's exit.
func startEndFailure(task *taskRecord) error {
	end := &task.end
	if r := end.receipt; r != nil && end.want == endNone {
		switch r.Cause {
		case hostproto.DestroyCauseInitializeFailure:
			return fmt.Errorf("%w: the Host ended the task's initialization", ErrInitializeFailed)
		case hostproto.DestroyCauseTimeout:
			return fmt.Errorf("%w: the Host ended the task's initialization at its deadline", ErrInitializeDeadlineExceeded)
		}
	}
	switch end.cause {
	case endCauseStopped:
		return fmt.Errorf("%w: the task was stopped during its Start", ErrFailedPrecondition)
	case endCauseDeleted:
		return fmt.Errorf("%w: the task was deleted during its Start", ErrFailedPrecondition)
	case endCauseOwnerLost:
		return fmt.Errorf("%w: the task's owner was lost during its Start", ErrFailedPrecondition)
	case endCauseFrontLost:
		return fmt.Errorf("%w: the sandbox's Front ended during the task's Start", ErrFailedPrecondition)
	case "":
		if task.settle >= settleSettled {
			return errCreateHostExited
		}
		return ErrFailedPrecondition
	}
	return fmt.Errorf("%w: the task's end was asked during its Start (%s)", ErrFailedPrecondition, end.cause)
}

// failStartLocked is every failure of an app task's Start, decided in the
// Start's own hold, the only one that closes it. Unless an end is already
// wanted, the record is asked its end (Start failed, kill); the list is read
// once.
func (m *Manager) failStartLocked(task *taskRecord, err error) error {
	if task.startClosed {
		return task.startErr
	}
	if task.end.want == endNone {
		m.wantTaskEndLocked(task, endCauseStartFailed, endKill)
	}
	if task.State == StateStarting && !taskExitConfirmed(task) {
		m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
		task.UpdatedAt = time.Now().UTC()
		m.taskChangedLocked(task)
	}
	m.runTaskListLocked(task)
	if errors.Is(err, ErrInitializeFailed) || errors.Is(err, ErrInitializeDeadlineExceeded) {
		m.logTaskStartFailedLocked(task)
	}
	m.closeStartLocked(task, err)
	return err
}

// applyInitializeCall is the applier of the Initialize a Start wrote: in one
// hold of m.mu it returns the call to its Host life, clears initOut, writes
// the result into the record and reads the list.
func (m *Manager) applyInitializeCall(task *taskRecord, life *hostLife, result hostpool.CallResult) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.returnHostCallLocked(life)
	end := &task.end
	if m.tasks[task.Key] != task || task.Finalized || task.settle >= settleSettled || !end.initOut {
		end.initOut = false
		m.staleTaskEvents++
		m.signalTaskLocked(task)
		return
	}
	end.initOut = false
	m.applyInitializeResultLocked(task, life, result)
	m.signalTaskLocked(task)
	m.runTaskListLocked(task)
}

// applyInitializeResultLocked writes an Initialize's result into the record.
// One that failed, or was never written, is the Start's failure
// (initializeFailure says which), and in live asks the end (Start failed,
// kill). One that failed with its stream is a doubt about the Host while
// its gate is open. An answer that carries the task's receipt is received
// (receive), which makes the record ending.
func (m *Manager) applyInitializeResultLocked(task *taskRecord, life *hostLife, result hostpool.CallResult) {
	end := &task.end
	failed := func(err error) {
		end.initFailure = err
		if task.settle == settleLive {
			m.wantTaskEndLocked(task, endCauseStartFailed, endKill)
		}
	}
	switch result.Outcome {
	case hostpool.CallNotWritten:
		// Not written: the Initialize did not enter. One the client held
		// until its deadline passed fails the Start as that deadline, the
		// same as the Host's refusal of an Initialize past its deadline.
		end.initEntry = false
		class := initNotWritten
		if errors.Is(result.Cause, hostpool.ErrDeadlineBeforeWrite) {
			class = initDeadline
		}
		err := initializeFailure(class, "", result.Cause)
		if agreeErr := m.answerAgreesLocked(task, hostproto.MethodInitialize, 0, nil); agreeErr != nil {
			err = initializeFailure(initHostFailure, "", agreeErr)
		}
		failed(err)
		m.raiseIfTransportFailedLocked(task, "start_failed", task.backend)
	case hostpool.CallStreamFailed:
		failed(initializeFailure(initHostFailure, "", result.Cause))
		if life.state == hostLive {
			m.raiseHostDoubtLocked(task.Host, task.Group, "start_failed")
		}
	case hostpool.CallClosed:
		// The client's own close: the Host's end settles the task.
		failed(initializeFailure(initHostFailure, "", result.Cause))
	case hostpool.CallAnswered:
		m.applyInitializeAnswerLocked(task, result.Response, failed)
	}
}

// applyInitializeAnswerLocked writes the Host's answer to an Initialize into
// the record (the Answers table, classified by classifyInitializeAnswer). ok
// assigns the task's worker. A failure that carries the receipt is the
// task's end: its receipt is received. A failure or refusal without one was
// refused before entry: it changed nothing in the Host but the Start's
// outcome. Then the answer and the receipt held must agree
// (answerAgreesLocked). Any other answer is a doubt about the Host.
func (m *Manager) applyInitializeAnswerLocked(task *taskRecord, response hostproto.Response, failed func(error)) {
	method := hostproto.MethodInitialize
	end := &task.end
	var carried *hostproto.DestroyAck
	var err error
	code := ""
	if answer := response.Error; answer != nil {
		ending := task.settle == settleEnding || task.settle == settleEnded
		class := classifyInitializeAnswer(answer.Code, answer.Receipt != nil, ending)
		code, err = answer.Code, initializeFailure(class, answer.Code, nil)
		switch {
		case class == initHostFailure:
			// Before the end asked for it is recorded.
			m.closeHostGateLocked(task.Host)
			failed(err)
			m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", string(method), fmt.Errorf("%s answered %s", method, answer.Code))
			return
		case answer.Receipt != nil:
			carried = answer.Receipt
			call := receiptCall{method: method, code: answer.Code}
			if receiveErr := m.receiveTaskReceiptLocked(task, task.Host, *answer.Receipt, call); receiveErr != nil {
				// A receipt the answer cannot carry: a doubt about the Host,
				// raised by receive; the Initialize's outcome is unknown.
				failed(initializeFailure(initHostFailure, answer.Code, receiveErr))
				return
			}
		default:
			end.initEntry = false
		}
	} else {
		decoded, decodeErr := hostproto.DecodeResult(method, response.Result)
		result, ok := decoded.(hostproto.InitializeResult)
		if decodeErr == nil && (!ok || task.HostWorkerCount > 0 && result.WorkerID >= task.HostWorkerCount ||
			task.WorkerAssigned && task.WorkerID != result.WorkerID) {
			decodeErr = errReceiptFit
		}
		if decodeErr != nil {
			m.closeHostGateLocked(task.Host)
			failed(initializeFailure(initHostFailure, "", decodeErr))
			m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", string(method), decodeErr)
			return
		}
		// A receipt held already (of its idle task) took the task's end; the
		// Start does not publish (decideStartLocked).
		task.WorkerID, task.WorkerAssigned = result.WorkerID, true
		task.fetches = result.Fetch
		end.initOK = true
		task.UpdatedAt = time.Now().UTC()
		m.taskChangedLocked(task)
	}
	if agreeErr := m.answerAgreesLocked(task, method, 0, carried); agreeErr != nil {
		err = initializeFailure(initHostFailure, code, agreeErr)
	}
	if err != nil {
		failed(err)
	}
}

// initializeClass is what an Initialize's result says of the Start, by the
// Answers table's columns.
type initializeClass int

const (
	// initHostFailure: the Host failed, or its answer cannot be (any answer
	// outside the table; a failed stream; the client's close; a receipt or
	// ok that cannot fit). The outcome is unknown and the Host is in doubt.
	initHostFailure initializeClass = iota
	// initModuleFailure: the module's own initialization failed (its
	// receipt says so), or it cannot be initialized as configured.
	initModuleFailure
	// initDeadline: the initialization's deadline passed.
	initDeadline
	// initCapacity: the Host had no room for it now; nothing ran.
	initCapacity
	// initLifecycle: the task is ending; nothing more runs.
	initLifecycle
	// initNotWritten: the Initialize never reached the Host.
	initNotWritten
)

// classifyInitializeAnswer is the one reading of an Initialize's failed
// answer (code, whether it carries a receipt, and whether the record has
// entered ending), by the Answers table:
//   - js_exception, invalid_module, unsupported_async, unsupported_import
//     with a receipt, and too_large, invalid_heap_size without one: the
//     module's own failure;
//   - deadline_exceeded, with or without a receipt: the deadline;
//   - worker_busy, task_busy without a receipt: capacity;
//   - task_killed, with or without a receipt; task_terminating without
//     one; unknown_task without one once the record is ending: lifecycle;
//   - anything else (worker_unavailable, internal_error, a code the table
//     does not name, a receipt where none can be): the Host's failure.
func classifyInitializeAnswer(code string, receipt, ending bool) initializeClass {
	switch code {
	case "js_exception", "invalid_module", "unsupported_async", "unsupported_import":
		if receipt {
			return initModuleFailure
		}
	case "too_large", "invalid_heap_size":
		if !receipt {
			return initModuleFailure
		}
	case "deadline_exceeded":
		return initDeadline
	case "worker_busy", "task_busy":
		if !receipt {
			return initCapacity
		}
	case "task_killed":
		return initLifecycle
	case "task_terminating":
		if !receipt {
			return initLifecycle
		}
	case "unknown_task":
		if !receipt && ending {
			return initLifecycle
		}
	}
	return initHostFailure
}

// initializeFailure is the one error a Start fails with for an Initialize's
// result of class (the Host's code when it answered; cause, the client's or
// the record's, when it did not or could not be applied). The record's end
// (Start failed, kill) does not depend on it.
//   - the module's failure: ErrInitializeFailed; the deadline:
//     ErrInitializeDeadlineExceeded (the task service's FailedPrecondition and
//     DeadlineExceeded);
//   - capacity: a HostRefusal (busy), and not written: a HostRefusal (not
//     sent, or the Host ending for its gate's refusal), which the task service
//     answers Unavailable;
//   - lifecycle: FailedPrecondition, as a Start whose task's end came first;
//   - the Host's failure: ErrResultUnknown (Unavailable), also for a written
//     Start whose Host's gate closed with no other failure known.
func initializeFailure(class initializeClass, code string, cause error) error {
	reported := ""
	if code != "" {
		reported = ": host Initialize reported " + code
	}
	switch class {
	case initModuleFailure:
		return fmt.Errorf("%w%s", ErrInitializeFailed, reported)
	case initDeadline:
		return fmt.Errorf("%w%s", ErrInitializeDeadlineExceeded, reported)
	case initCapacity:
		return api.HostRefusal{Reason: api.HostRefusalBusy, HostCode: code}
	case initLifecycle:
		return fmt.Errorf("%w%s: the task is ending", ErrFailedPrecondition, reported)
	case initNotWritten:
		refusal := api.HostRefusal{Reason: api.HostRefusalNotSent}
		if errors.Is(cause, hostpool.ErrHostRefused) {
			refusal.Reason = api.HostRefusalEnding
		}
		return refusal
	}
	if cause != nil {
		return fmt.Errorf("%w: initialize outcome is uncertain%s: %v", ErrResultUnknown, reported, cause)
	}
	return fmt.Errorf("%w: initialize outcome is uncertain%s", ErrResultUnknown, reported)
}
