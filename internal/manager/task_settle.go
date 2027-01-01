package manager

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/supervisor"
)

// An app task's settlement is a record under m.mu and one list that chooses
// what is done next from the record alone.
//
// Every event (an end or a finalization asked, a Host call's applied result,
// a receipt, the Host's exit batch) writes the record in one hold of m.mu
// and reads the list in the same hold (runTaskListLocked), as does the
// task's one timer when retryAt or endBy passes. The list carries out its
// first matching row, again until none matches. A control call (Prepare,
// End, Forget) is written by the list, in its hold, through Backend.Call (a
// Prepare through Backend.CallBuilt, its request built once before
// binding); an Initialize by its Start and an Invoke by its request, each in
// the hold that admits it (start_task.go, invoke_task.go). Each takes one of
// its Host life's calls and its applier writes its result into the record
// exactly once: no goroutine of the task waits for a Host call. A Create waits on the record
// and decides its own outcome in its own hold, the only one that closes it:
// CREATED when the record is prepared with no end wanted, its gate open and
// its caller and owner still there; failed otherwise. A Start decides
// RUNNING the same way (start_task.go).
//
// The record moves open -> preparing -> prepared -> live -> ending -> ended
// -> settled -> finalized, and never back:
//   - open: a Create holds it; no Host is bound;
//   - preparing: its Create bound a Host; the list writes Prepare to it
//     within the Prepare window (endBy, from the first worker_busy); with no
//     Prepare out, the Host holds nothing of it (each Prepare written before
//     was refused or never written);
//   - prepared: the Host answered its Prepare;
//   - live: an Initialize was authorized;
//   - ending: its end was asked of the Host, or its receipt came;
//   - ended: its receipt is committed as its exit; the Host keeps the
//     receipt until its Forget;
//   - settled: its exit is committed and its Host holds nothing of it; the
//     reservation is released in the hold that makes it settled;
//   - finalized: its tombstone is written (finalizeTaskLocked).
//
// State (CREATED .. DELETED) stays what the runtime sees. Exit, DestroyAck,
// PrepareReleased and settle past ending are written by
// commitTaskEvidenceLocked only.
type taskSettle uint8

const (
	settleOpen taskSettle = iota
	settlePreparing
	settlePrepared
	settleLive
	settleEnding
	settleEnded
	settleSettled
	settleFinalized
)

func (s taskSettle) String() string {
	switch s {
	case settleOpen:
		return "open"
	case settlePreparing:
		return "preparing"
	case settlePrepared:
		return "prepared"
	case settleLive:
		return "live"
	case settleEnding:
		return "ending"
	case settleEnded:
		return "ended"
	case settleSettled:
		return "settled"
	case settleFinalized:
		return "finalized"
	}
	return ""
}

// taskEndWant is the end asked for a task: raised, never lowered.
type taskEndWant uint8

const (
	endNone taskEndWant = iota
	endTerm
	endKill
)

func (w taskEndWant) String() string {
	switch w {
	case endTerm:
		return "term"
	case endKill:
		return "kill"
	}
	return ""
}

func (w taskEndWant) endMode() hostproto.EndMode {
	if w == endKill {
		return hostproto.EndKill
	}
	return hostproto.EndTerm
}

// Causes of a task's end, as the records name them.
const (
	endCauseAborted      = "create_aborted"
	endCauseCreateFailed = "create_failed"
	// endCauseCreateRefused: no end was asked, and the task was refused
	// before any Host admitted it (by the Create's checks, or by the Host's
	// Prepare answers until the Prepare window closed).
	endCauseCreateRefused = "create_refused"
	endCauseDeleted       = "deleted"
	endCauseOwnerLost     = "task_service_lost"
	endCauseStartFailed   = "start_failed"
	endCauseStopped       = "stopped"
	endCauseFrontLost     = "front_lost"
)

// Who asked for a task's finalization.
const (
	finalizeByAbort    = "abort"
	finalizeByRefusal  = "refusal"
	finalizeByShutdown = "shutdown"
	finalizeByCLI      = "cli"
)

const (
	// The backoff of a control call asked again.
	taskRetryFirst = 10 * time.Millisecond
	taskRetryMax   = time.Second
	// A Prepare is asked again sooner: a worker that frees within its
	// window is found.
	taskPrepareRetryMax = 100 * time.Millisecond
	// taskPrepareWindow is how long after its first worker_busy a Prepare may
	// be written again (row 3); then the task is refused (row 2).
	taskPrepareWindow = time.Second
)

// taskEnd is the rest of a task's record. Only app tasks use it.
type taskEnd struct {
	want  taskEndWant
	cause string // the first that asked; never replaced
	// out is the control call out (Prepare, End or Forget), "" when none: at
	// most one.
	out hostproto.Method
	// written is the highest mode of an End written for the task: raised by
	// the End's applier for any result but never written. outMode is the mode
	// of the End out, if any; a receipt within it is taken while it is out,
	// and its never-written result then puts the Host in doubt.
	written taskEndWant
	outMode taskEndWant
	// endAccepted is the highest mode of an End the Host answered accepted,
	// the mode that End was written with (never want; busy does not raise
	// it). Its receipt comes with the Host's event: row 7 writes no End of a
	// mode already accepted.
	endAccepted taskEndWant
	// retryAt is when a control call may be written again; retryDelay the
	// interval that set it.
	retryAt    time.Time
	retryDelay time.Duration
	// receipt is the task's receipt from this Host life, held in memory
	// until row 5 commits it; then it equals DestroyAck.
	receipt *hostproto.DestroyAck
	// endBy is, in preparing, the end of the Prepare window (set at the first
	// worker_busy, or passed at a refusal); it is cleared at prepared, set
	// again on entering ending, and cleared at settled. An open record's
	// endBy passed is its Create's refusal.
	endBy time.Time
	// prepare is the Prepare row 3 writes, built once before binding, from
	// binding to prepared or settled; refusal is what the Host's answers to
	// it refused, which the Create fails with when no end was asked.
	prepare *hostproto.BuiltRequest
	refusal *api.HostRefusal
	// failure is the error a Create still waiting fails with, stored in the
	// hold that made the record settled (createFailure).
	failure error
	// initOut: an Initialize is out. initOK: the Host answered it ok (the
	// task crossed Initialize and holds a worker), whether or not its Start
	// then published. initFailure is what its applier found when it did not
	// answer ok, which the Start fails with. initEntry: the Initialize may
	// have entered (written, and not refused before entry), the one fact of
	// the Initialize a receipt is checked against (receiptFitsInitialize).
	initOut     bool
	initOK      bool
	initEntry   bool
	initFailure error

	timer   *time.Timer
	timerAt time.Time
	// listing: the list runs in this hold; an event inside it is read by the
	// same run.
	listing bool
	// forgetSent: a Forget was written (logged once).
	forgetSent  bool
	lastFailure string // logged on change
}

type taskEvidenceKind uint8

const (
	// evidencePrepared: the Host answered the Prepare prepared.
	evidencePrepared taskEvidenceKind = iota + 1
	// evidenceRefused: nothing of the task was admitted by a Host.
	evidenceRefused
	// evidenceReceipt: the receipt held is committed as the exit (row 5).
	evidenceReceipt
	// evidenceForgotten: the Host released the task its receipt names.
	evidenceForgotten
	// evidenceHostExit: the Host's exit is proven (its exit batch).
	evidenceHostExit
)

type taskEvidence struct {
	kind taskEvidenceKind
	exit Exit // refused
}

// commitTaskEvidenceLocked is the one writer of an app task's Exit,
// DestroyAck and PrepareReleased, and of its settle past ending. Its exit
// comes from one of three sources: a receipt, the Host's exit batch, or a
// refusal (nothing admitted). The reservation is released in the hold that
// makes the task settled. Waiters are woken and the list is read.
func (m *Manager) commitTaskEvidenceLocked(task *taskRecord, ev taskEvidence) {
	before := task.settle
	exitBefore := taskExitConfirmed(task)
	end := &task.end
	switch ev.kind {
	case evidencePrepared:
		if task.settle == settleOpen || task.settle == settlePreparing {
			// Prepared only: the Create's own hold publishes CREATED.
			task.settle = settlePrepared
			end.endBy, end.retryAt, end.retryDelay = time.Time{}, time.Time{}, 0
			end.prepare, end.refusal = nil, nil
		}
	case evidenceRefused:
		m.confirmExitLocked(task, ev.exit)
		task.settle = max(task.settle, settleSettled)
	case evidenceReceipt:
		receipt := *end.receipt
		if !taskExitConfirmed(task) {
			m.confirmExitLocked(task, receiptExit(receipt, end.cause))
			m.setTaskLifecycleLocked(task, StateStopped, task.Finalized)
		}
		task.DestroyAck = &receipt
		settleUnresolvedInvokesForTerminal(task)
		task.settle = max(task.settle, settleEnded)
		end.retryAt, end.retryDelay = time.Time{}, 0
	case evidenceForgotten:
		if receipt := end.receipt; receipt != nil && receipt.ExecutionKind == hostproto.DestroyExecutionNone {
			task.PrepareReleased = true
		}
		task.settle = max(task.settle, settleSettled)
	case evidenceHostExit:
		if !taskExitConfirmed(task) {
			m.confirmExitLocked(task, Exit{Code: 137, Message: "assigned host exited"})
			m.setTaskLifecycleLocked(task, StateStopped, task.Finalized)
		}
		settleUnresolvedInvokesForTerminal(task)
		task.settle = max(task.settle, settleSettled)
		// A Create still waiting on the record fails: its Host exited.
		if !task.createClosed && end.failure == nil {
			end.failure = errCreateHostExited
		}
	}
	if !exitBefore && taskExitConfirmed(task) {
		m.logTaskEnd(task, "exit_committed", "")
	}
	if before < settleSettled && task.settle == settleSettled {
		if !task.createClosed && end.failure == nil {
			end.failure = createFailure(task)
		}
		m.releaseReservationLocked(task)
		end.endBy, end.retryAt, end.retryDelay = time.Time{}, time.Time{}, 0
		end.prepare = nil
		m.stopTaskTimerLocked(task)
		if ev.kind == evidenceForgotten {
			m.logTaskEnd(task, "forgotten", "")
		}
	}
	m.taskChangedLocked(task)
	m.signalTaskLocked(task)
	m.runTaskListLocked(task)
}

// requestTaskEndLocked is the event "end wanted" alone: it writes the end
// into the record (wantTaskEndLocked) and reads the list. An event that
// writes more than one intent writes them all first, then reads the list
// once.
func (m *Manager) requestTaskEndLocked(task *taskRecord, cause string, want taskEndWant) {
	m.wantTaskEndLocked(task, cause, want)
	m.runTaskListLocked(task)
}

// wantTaskEndLocked writes "end wanted" into the record: the first cause,
// and the end wanted raised. A task ended or settled has nothing left to
// end. It does not read the list.
func (m *Manager) wantTaskEndLocked(task *taskRecord, cause string, want taskEndWant) {
	if task.Kind != TaskApp || task.Finalized || task.settle >= settleEnded || want == endNone {
		return
	}
	// Once the Manager's lifetime has ended no end is wanted: the list no
	// longer runs, so the record is left as it is.
	if m.lifecycleContext().Err() != nil {
		return
	}
	end := &task.end
	if end.cause == "" {
		end.cause = cause
	}
	if want <= end.want {
		return
	}
	// Before the end asked is recorded: no request sent from then on is admitted.
	m.revokeFrontLocked(task)
	// A delete launcher's Delete does not wait for a term under way: it asks
	// row 6's kill early. The deadline is the one that row 6 would set.
	if cause == endCauseDeleted && end.want == endTerm && task.settle == settleEnding && end.receipt == nil {
		end.endBy = end.endBy.Add(m.cfg.Times.ContainerEndTimeout)
	}
	raiseTaskEnd(end, want)
	m.logTaskEnd(task, "asked", cause)
	m.signalTaskLocked(task)
}

// raiseTaskEnd is the one place the end wanted rises, by the event or by
// row 6: the raised end is written without waiting out the retry interval
// of the lower one.
func raiseTaskEnd(end *taskEnd, want taskEndWant) {
	end.want = want
	end.retryAt, end.retryDelay = time.Time{}, 0
}

// requestTaskFinalizeLocked is the event "finalize wanted" alone: it writes
// it into the record (wantTaskFinalizeLocked) and reads the list.
func (m *Manager) requestTaskFinalizeLocked(task *taskRecord, by string) {
	m.wantTaskFinalizeLocked(task, by)
	m.runTaskListLocked(task)
}

// wantTaskFinalizeLocked writes "finalize wanted" into the record: the
// first who asks; the list finalizes the task once it is settled. It does
// not read the list.
func (m *Manager) wantTaskFinalizeLocked(task *taskRecord, by string) {
	if task.Kind != TaskApp || task.Finalized {
		return
	}
	if task.finalizeWanted == "" {
		task.finalizeWanted = by
	}
	m.signalTaskLocked(task)
}

// runTaskListLocked carries out the list's first matching row, again until
// none matches, then sets the task's timer for the next retryAt or endBy.
// An event inside a run (a commit the run made) is read by the same run.
func (m *Manager) runTaskListLocked(task *taskRecord) {
	if task.Kind != TaskApp || task.end.listing {
		return
	}
	if m.poisoned || m.tasks[task.Key] != task || task.Finalized || m.lifecycleContext().Err() != nil {
		m.stopTaskTimerLocked(task)
		return
	}
	task.end.listing = true
	now := taskSettleNow()
	for m.taskListRowLocked(task, now) {
		now = taskSettleNow()
	}
	task.end.listing = false
	// The timer is set from the time the last row check read: a deadline it
	// found still ahead is armed even when it has passed since (it fires at
	// once), and one it found passed has a row that waits for an event, not
	// for the time.
	m.scheduleTaskTimerLocked(task, now)
}

// taskSettleNow is the time source of the records' deadlines (retryAt,
// endBy) and of the list that reads them.
var taskSettleNow = time.Now

var (
	errTaskEndOverdue = errors.New("the task's end or release is overdue")
	errSecondReceipt  = errors.New("a second, different receipt for the task")
	errReceiptMode    = errors.New("a receipt whose termination exceeds every mode written for the task")
	errReceiptFit     = errors.New("a receipt that does not fit the task")
	errReceiptCall    = errors.New("a receipt that does not fit the answer it came with")
	errReceiptAnswer  = errors.New("an answer that contradicts the task's receipt")
)

// receiptCall is the call a receipt came with: the failed answer of an
// Initialize or an Invoke (its code, and the Invoke's sequence). The zero
// value is an End's answer or the Host's event, which name no call.
type receiptCall struct {
	method   hostproto.Method
	sequence uint64
	code     string
}

// fitsCall reports whether r is a receipt the call it came with can carry
// (the Answers table): the operation that call ran, ended as its code says.
// An Initialize's js_exception, invalid_module, unsupported_async or
// unsupported_import carries its failed initialization; its
// deadline_exceeded, its timeout; its task_killed, its kill, during the
// initialization or before the task entered it (kind none). An Invoke's
// deadline_exceeded carries its own timeout (its sequence); its
// task_killed, the kill of its own execution, or of the idle task before
// the Invoke entered.
func (call receiptCall) fitsCall(r hostproto.DestroyAck) bool {
	kind := r.ExecutionKind
	switch call.method {
	case "":
		return true
	case hostproto.MethodInitialize:
		switch call.code {
		case "js_exception", "invalid_module", "unsupported_async", "unsupported_import":
			return r.Cause == hostproto.DestroyCauseInitializeFailure && kind == hostproto.DestroyExecutionInitialize
		case "deadline_exceeded":
			return r.Cause == hostproto.DestroyCauseTimeout && kind == hostproto.DestroyExecutionInitialize
		case "task_killed":
			return r.Cause == hostproto.DestroyCauseKill &&
				(kind == hostproto.DestroyExecutionInitialize || kind == hostproto.DestroyExecutionNone)
		}
	case hostproto.MethodInvoke:
		own := kind == hostproto.DestroyExecutionInvoke && r.InvokeSequence == call.sequence
		switch call.code {
		case "deadline_exceeded":
			return r.Cause == hostproto.DestroyCauseTimeout && own
		case "task_killed":
			return r.Cause == hostproto.DestroyCauseKill && (own || kind == hostproto.DestroyExecutionIdle)
		}
	}
	return false
}

// receiptFitsInitialize is the receipt's execution kind against the task's
// Initialize: a kind other than none needs an Initialize that may have
// entered (initEntry: written, and not refused before entry); none (the key
// never crossed the entry gate) and initialize (it failed or ended inside
// it) one not answered ok; invoke a published Start.
func receiptFitsInitialize(task *taskRecord, r hostproto.DestroyAck) bool {
	// An Initialize answered ok has entered.
	initialized := task.end.initOK || task.InitializeCompleted
	entered := task.end.initEntry || initialized
	switch r.ExecutionKind {
	case hostproto.DestroyExecutionNone:
		return !initialized
	case hostproto.DestroyExecutionIdle:
		return entered
	case hostproto.DestroyExecutionInitialize:
		return entered && !initialized
	case hostproto.DestroyExecutionInvoke:
		return task.InitializeCompleted
	}
	return false
}

// answerAgreesLocked is the rule of a receipt and the record where an
// Initialize's or an Invoke's answer (an Invoke's: of sequence) is applied,
// after the answer's own change (initOK, initEntry, or its receipt
// received). An operation the held receipt names (kind initialize; kind
// invoke with that sequence) is answered only with that receipt (carried),
// ok or failed; and the held receipt still fits the Initialize
// (receiptFitsInitialize). A disagreement is a Host doubt, raised here, and
// its error is returned: that caller's outcome is unknown.
func (m *Manager) answerAgreesLocked(task *taskRecord, method hostproto.Method, sequence uint64, carried *hostproto.DestroyAck) error {
	held := task.end.receipt
	if held == nil {
		held = task.DestroyAck
	}
	if held == nil {
		return nil
	}
	names := method == hostproto.MethodInitialize && held.ExecutionKind == hostproto.DestroyExecutionInitialize ||
		method == hostproto.MethodInvoke && held.ExecutionKind == hostproto.DestroyExecutionInvoke && held.InvokeSequence == sequence
	if names && (carried == nil || *carried != *held) || !receiptFitsInitialize(task, *held) {
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", "receipt", errReceiptAnswer)
		return errReceiptAnswer
	}
	return nil
}

// taskListRowLocked carries out the first row of the list that matches the
// record, and reports whether one did.
func (m *Manager) taskListRowLocked(task *taskRecord, now time.Time) bool {
	if m.poisoned || m.tasks[task.Key] != task || task.Finalized {
		return false
	}
	end := &task.end
	life := m.hostLifeOfLocked(task.Host)
	gateOpen := life != nil && life.state == hostLive && task.backend != nil
	doubted := life == nil || life.state == hostGone || life.reason == hostEndDoubt
	endingOrEnded := task.settle == settleEnding || task.settle == settleEnded
	switch {
	// 1: settled, a finalization asked: finalize.
	case task.settle == settleSettled && task.finalizeWanted != "" && task.finalizeErr == nil:
		task.finalizeErr = m.finalizeSettledTaskLocked(task)
		m.signalTaskLocked(task)
		return task.finalizeErr == nil
	// 2: open or preparing, nothing out, an end asked or the Prepare window
	// passed: no Host holds anything of it, so it is settled here by the
	// end's cause (Create refused if none); the Create, which waits on the
	// record, fails. A preparing record needs its Host life's gate open:
	// with the gate closed the Host's exit batch settles it.
	case (task.settle == settleOpen || task.settle == settlePreparing && gateOpen) && end.out == "" &&
		(end.want != endNone || !end.endBy.IsZero() && !now.Before(end.endBy)):
		if end.cause == "" {
			end.cause = endCauseCreateRefused
		}
		if task.finalizeWanted == "" {
			task.finalizeWanted = finalizeByRefusal
		}
		m.commitTaskEvidenceLocked(task, taskEvidence{kind: evidenceRefused, exit: nothingAdmittedExit(end.cause, end.want)})
		return true
	// 3: preparing, nothing out, no end asked, the Prepare window open and
	// its retry interval passed: write Prepare.
	case task.settle == settlePreparing && end.out == "" && end.want == endNone && end.prepare != nil &&
		(end.endBy.IsZero() || now.Before(end.endBy)) && !now.Before(end.retryAt) && gateOpen && createContextError(task.createCtx) == nil:
		m.writeTaskPrepareLocked(task, life)
		return true
	// 4: prepared or live, an end asked: ending.
	case end.want != endNone && (task.settle == settlePrepared || task.settle == settleLive):
		m.enterTaskEndingLocked(task, now)
		return true
	// 5: a receipt held and no call inside the Host: commit it.
	case end.receipt != nil && !taskExitConfirmed(task) && task.invokesInHost == 0 && endingOrEnded:
		m.commitTaskEvidenceLocked(task, taskEvidence{kind: evidenceReceipt})
		return true
	// 6: endBy passed, the Host life not in doubt: a term without a receipt
	// is raised to a kill once; otherwise the Host is in doubt.
	case endingOrEnded && !end.endBy.IsZero() && !now.Before(end.endBy) && !doubted:
		if end.receipt == nil && end.want == endTerm {
			raiseTaskEnd(end, endKill)
			end.endBy = end.endBy.Add(m.cfg.Times.ContainerEndTimeout)
			m.logTaskEnd(task, "asked", "end_overdue")
			return true
		}
		m.raiseTaskHostDoubtLocked(task, "end_overdue", "wait", errTaskEndOverdue)
		return true
	// 7: ending, no receipt, nothing out, want above every End accepted:
	// write End(want).
	case task.settle == settleEnding && end.receipt == nil && end.want != endNone && end.out == "" &&
		end.endAccepted < end.want && !now.Before(end.retryAt) && gateOpen:
		m.writeTaskEndLocked(task, life)
		return true
	// 8: ended, nothing out, no Initialize out: write Forget(receipt).
	case task.settle == settleEnded && end.out == "" && !end.initOut && !now.Before(end.retryAt) && gateOpen:
		m.writeTaskForgetLocked(task, life)
		return true
	}
	return false
}

// enterTaskEndingLocked makes task ending and sets endBy, how long it may stay
// ending or ended before the list acts (row 6): a term is raised to a kill
// once, then the Host is in doubt. That is manager.container_end_timeout, and
// longer for a term, without a receipt, of a task whose requests can wait: its
// calls under way have their time to be answered
// (timing.Times.WaitingTermDeadline).
func (m *Manager) enterTaskEndingLocked(task *taskRecord, now time.Time) {
	task.settle = settleEnding
	bound := m.cfg.Times.ContainerEndTimeout
	if task.fetches && task.end.want == endTerm && task.end.receipt == nil {
		bound = m.cfg.Times.WaitingTermDeadline()
	}
	task.end.endBy = now.Add(bound)
	task.end.retryAt, task.end.retryDelay = time.Time{}, 0
	m.signalTaskLocked(task)
}

// writeTaskEndLocked writes End(want) (row 7). It sets out and takes one of
// the Host life's calls in this hold.
func (m *Manager) writeTaskEndLocked(task *taskRecord, life *hostLife) {
	end := &task.end
	if end.want > end.written {
		m.logTaskEnd(task, "end_sent", "")
	}
	end.out, end.outMode = hostproto.MethodEnd, end.want
	m.takeHostCallLocked(life)
	task.backend.Call(m.lifecycleContext(), task.Key, hostproto.MethodEnd, hostproto.EndPayload{Mode: end.want.endMode()},
		func(result hostpool.CallResult) { m.applyTaskCall(task, life, hostproto.MethodEnd, result) })
}

// writeTaskForgetLocked writes Forget(receipt) (row 8).
func (m *Manager) writeTaskForgetLocked(task *taskRecord, life *hostLife) {
	end := &task.end
	if !end.forgetSent {
		end.forgetSent = true
		m.logTaskEnd(task, "forget_sent", "")
	}
	receipt := *end.receipt
	end.out = hostproto.MethodForget
	m.takeHostCallLocked(life)
	task.backend.Call(m.lifecycleContext(), task.Key, hostproto.MethodForget, hostproto.ForgetPayload{Receipt: &receipt},
		func(result hostpool.CallResult) { m.applyTaskCall(task, life, hostproto.MethodForget, result) })
}

// writeTaskPrepareLocked writes Prepare (row 3). It sets out and takes one of
// the Host life's calls in this hold. The request, which carries the
// module's code, was built and checked once before binding: handing it to
// the client here builds nothing. CallBuilt never waits, and hands its
// result to the applier exactly once: a gate that closed meanwhile refuses
// it, and a Manager that closed (its lifecycle context) does not write it,
// each never written.
func (m *Manager) writeTaskPrepareLocked(task *taskRecord, life *hostLife) {
	end := &task.end
	end.out = hostproto.MethodPrepare
	m.takeHostCallLocked(life)
	task.backend.CallBuilt(m.hostCallContext(task.createCtx), end.prepare,
		func(result hostpool.CallResult) { m.applyTaskCall(task, life, hostproto.MethodPrepare, result) })
}

// refuseTaskPrepareLocked closes the Prepare window: the Host admitted
// nothing of the task and refused it, and with nothing out row 2 settles it
// (its Create fails with refusal).
func refuseTaskPrepareLocked(task *taskRecord, refusal api.HostRefusal) {
	end := &task.end
	end.refusal = &refusal
	end.endBy = taskSettleNow()
}

// applyPrepareAnswerLocked writes the Host's answer to a Prepare into the
// record (the Answers table): ok is prepared; worker_busy is asked again
// within the Prepare window, which its first opens; host_capacity, and the
// refusals of the request's own content (too_large, invalid_heap_size),
// admitted nothing and close the window. Any other answer is a doubt about
// the Host: duplicate_task (the key is held by something else),
// unknown_task, invalid_request, worker_unavailable, internal_error, or a
// result that is not prepared.
func (m *Manager) applyPrepareAnswerLocked(task *taskRecord, response hostproto.Response) {
	end := &task.end
	if answer := response.Error; answer != nil {
		switch answer.Code {
		case "worker_busy":
			if answer.Receipt != nil {
				break
			}
			if end.endBy.IsZero() {
				end.endBy = taskSettleNow().Add(taskPrepareWindow)
			}
			end.refusal = &api.HostRefusal{Reason: api.HostRefusalBusy, HostCode: answer.Code}
			m.retryTaskCallLocked(task, hostproto.MethodPrepare, endNone)
			return
		case "host_capacity":
			refuseTaskPrepareLocked(task, api.HostRefusal{Reason: api.HostRefusalFull, HostCode: answer.Code})
			return
		case "too_large", "invalid_heap_size":
			refuseTaskPrepareLocked(task, api.HostRefusal{Reason: api.HostRefusalPrepareFailed, HostCode: answer.Code})
			return
		}
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", string(hostproto.MethodPrepare),
			fmt.Errorf("%s answered %s", hostproto.MethodPrepare, answer.Code))
		return
	}
	decoded, err := hostproto.DecodeResult(hostproto.MethodPrepare, response.Result)
	if result, ok := decoded.(hostproto.PrepareResult); err != nil || !ok || !result.Prepared {
		if err == nil {
			err = errReceiptFit
		}
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", string(hostproto.MethodPrepare), err)
		return
	}
	m.commitTaskEvidenceLocked(task, taskEvidence{kind: evidencePrepared})
}

// createFailure is the error a task's Create fails with when its record is
// settled before the Create decided: the Host's refusal when no end was
// asked, the Front's loss, or ErrFailedPrecondition for any other end.
func createFailure(task *taskRecord) error {
	end := &task.end
	switch {
	case end.want == endNone && end.refusal != nil:
		return *end.refusal
	case end.cause == endCauseFrontLost:
		return errFrontLost
	}
	return ErrFailedPrecondition
}

// failAppCreateLocked is every failure of an app task's Create, before or
// after its binding, decided in the Create's own hold, the only one that
// closes it. The error is the stored failure of a record settled before this
// hold, FailedPrecondition for an aborted Create (AbortCreate's mark), and
// otherwise seen, what this hold saw. The record is asked, before the list
// is read once: finalize wanted (if none was), and, unless an end is already
// wanted (its cause and mode stay), its end by this one rule: the loss of its
// owner (kill) when the retained owner's lease has ended; else the Create's
// refusal when refused (a refusal met while the Create's context is alive:
// the Prepare window closes, row 2, Create refused); else Create failed
// (kill). A failure to record the finalization in this hold is returned with
// the error.
func (m *Manager) failAppCreateLocked(task *taskRecord, seen error, refused bool) error {
	if task.createClosed {
		if task.createErr != nil {
			return task.createErr
		}
		return ErrFailedPrecondition
	}
	end := &task.end
	err := seen
	switch {
	case task.settle >= settleSettled && end.failure != nil:
		err = end.failure
	case task.Aborted:
		err = ErrFailedPrecondition
	case err == nil:
		err = ErrFailedPrecondition
	}
	cause := endCauseCreateFailed
	switch {
	case leaseEnded(task.createLease):
		cause = endCauseOwnerLost
	case refused && createContextError(task.createCtx) == nil:
		cause = ""
	}
	if !taskExitConfirmed(task) && task.State != StateStopped && task.State != StateDeleted {
		m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
		task.UpdatedAt = time.Now().UTC()
		m.taskChangedLocked(task)
	}
	by := finalizeByRefusal
	if task.Aborted {
		by = finalizeByAbort
	}
	m.wantTaskFinalizeLocked(task, by)
	switch {
	case task.settle >= settleSettled || end.want != endNone:
	case cause == "":
		if end.endBy.IsZero() || end.endBy.After(taskSettleNow()) {
			end.endBy = taskSettleNow()
		}
	default:
		m.wantTaskEndLocked(task, cause, endKill)
	}
	m.runTaskListLocked(task)
	if finalizeErr := task.finalizeErr; finalizeErr != nil {
		// finalizeTaskLocked closed the group for the task. The caller sees
		// that the outcome could not be recorded.
		err = fmt.Errorf("record Create failure (%v): %w", err, finalizeErr)
	}
	m.closeCreateLocked(task, err)
	return err
}

// leaseEnded reports whether an owner's lease has ended.
func leaseEnded(lease OwnerLease) bool {
	if lease == nil {
		return false
	}
	select {
	case <-lease.Done():
		return true
	default:
		return false
	}
}

// applyTaskCall is the applier of a control call the list wrote (Prepare,
// End, Forget): in one hold of m.mu it returns the call to its Host life,
// writes the result into the record and reads the list.
func (m *Manager) applyTaskCall(task *taskRecord, life *hostLife, method hostproto.Method, result hostpool.CallResult) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.returnHostCallLocked(life)
	end := &task.end
	if m.tasks[task.Key] != task || task.Finalized || task.settle >= settleSettled || end.out != method {
		// What the call took is returned all the same.
		if end.out == method {
			end.out = ""
		}
		m.staleTaskEvents++
		return
	}
	end.out = ""
	// mode is the End's: its retry interval applies only while no higher
	// end is wanted.
	var mode taskEndWant
	if method == hostproto.MethodEnd {
		mode = end.outMode
		end.outMode = endNone
		if result.Outcome != hostpool.CallNotWritten {
			end.written = max(end.written, mode)
		} else if end.receipt != nil && receiptMode(*end.receipt) > end.written {
			// A receipt taken within the mode of this End, which the Host
			// never saw.
			m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", "receipt", errReceiptMode)
			m.runTaskListLocked(task)
			return
		}
	}
	switch result.Outcome {
	case hostpool.CallNotWritten:
		// Never written: an End or a Forget is asked again; a Prepare closes
		// the Prepare window (the gate's refusal, no seat for it). A refusal
		// for a failed transport is the Host's own end's event, read here as
		// by every caller. Its record names the outcome and the client's error
		// by class, and is written once both have decided whether this Host is
		// asked again.
		again := false
		if method == hostproto.MethodPrepare {
			refusal := api.HostRefusal{Reason: api.HostRefusalNotSent}
			if errors.Is(result.Cause, hostpool.ErrHostRefused) {
				refusal.Reason = api.HostRefusalEnding
			}
			refuseTaskPrepareLocked(task, refusal)
		} else {
			again = m.retryTaskCallLocked(task, method, mode)
		}
		m.raiseIfTransportFailedLocked(task, "host_lost", task.backend)
		m.noteTaskEndFailureLocked(task, method, unanswered(callNotWritten, result.Cause), again && life.state == hostLive)
	case hostpool.CallStreamFailed:
		m.noteTaskEndFailureLocked(task, method, unanswered(callStreamFailed, result.Cause), false)
		if life.state == hostLive {
			m.raiseHostDoubtLocked(task.Host, task.Group, "host_lost")
		}
	case hostpool.CallClosed:
		// The client's own close: the Host's end settles the task.
	case hostpool.CallAnswered:
		m.applyTaskAnswerLocked(task, method, mode, result.Response)
	}
	m.runTaskListLocked(task)
}

// errHostBusy is the class of a control call the Host answered busy.
var errHostBusy = errors.New("the Host answered busy")

// hostBusyAnswer is a control call the Host answered worker_busy or
// task_busy with no receipt: it changed nothing and is asked again.
type hostBusyAnswer struct{ code string }

func (a hostBusyAnswer) Error() string        { return "the Host answered " + a.code }
func (a hostBusyAnswer) Is(target error) bool { return target == errHostBusy }

// errHostAnswerImpossible is the class of an answer or a receipt the Host
// cannot give, which is a doubt about the Host.
var errHostAnswerImpossible = errors.New("an answer the Host cannot give")

// Outcomes of a call that ended without an answer, as its failure record
// names them.
const (
	callNotWritten   = "not_written"
	callStreamFailed = "stream_failed"
)

// unansweredCall is a call that ended without an answer: never written, or
// its stream failed. Its cause is the client's error, which its record
// names by class.
type unansweredCall struct {
	outcome string
	cause   error
}

func unanswered(outcome string, cause error) unansweredCall {
	if cause == nil {
		cause = hostpool.ErrNotSent
		if outcome == callStreamFailed {
			cause = hostpool.ErrConnectionLost
		}
	}
	return unansweredCall{outcome: outcome, cause: cause}
}

func (e unansweredCall) Error() string { return e.outcome + ": " + e.cause.Error() }
func (e unansweredCall) Unwrap() error { return e.cause }

// applyTaskAnswerLocked writes the Host's answer to a control call into the
// record. An answer outside the Answers table is a Host doubt.
func (m *Manager) applyTaskAnswerLocked(task *taskRecord, method hostproto.Method, mode taskEndWant, response hostproto.Response) {
	if method == hostproto.MethodPrepare {
		m.applyPrepareAnswerLocked(task, response)
		return
	}
	if answer := response.Error; answer != nil {
		if (answer.Code == "worker_busy" || answer.Code == "task_busy") && answer.Receipt == nil {
			again := m.retryTaskCallLocked(task, method, mode)
			life := m.hostLifeOfLocked(task.Host)
			m.noteTaskEndFailureLocked(task, method, hostBusyAnswer{code: answer.Code}, again && life != nil && life.state == hostLive)
			return
		}
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", string(method), fmt.Errorf("%s answered %s", method, answer.Code))
		return
	}
	decoded, err := hostproto.DecodeResult(method, response.Result)
	if err != nil {
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", string(method), err)
		return
	}
	switch result := decoded.(type) {
	case hostproto.EndResult:
		switch {
		case result.State == hostproto.EndEnded && result.Receipt != nil:
			_ = m.receiveTaskReceiptLocked(task, task.Host, *result.Receipt, receiptCall{})
		case result.State == hostproto.EndAccepted:
			// Its receipt comes with the Host's event; no retry is set.
			// Once the exit is committed only out is cleared.
			if task.settle == settleEnding {
				task.end.endAccepted = max(task.end.endAccepted, mode)
			}
		default:
			m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", string(method), errReceiptFit)
		}
	case hostproto.ForgetResult:
		if !result.Forgotten {
			m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", string(method), errReceiptFit)
			return
		}
		m.commitTaskEvidenceLocked(task, taskEvidence{kind: evidenceForgotten})
	default:
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", string(method), errReceiptFit)
	}
}

// retryTaskCallLocked sets retryAt after a control call that changed
// nothing: 10 ms, doubling to 1 s (a Prepare: to 100 ms, within its
// window of 1 s). An End answered once the task is ended
// only clears out. An End of a mode below the end now wanted sets none: the
// higher End is written in this hold. It reports whether the list will ask
// the call again, as far as the record says (the Host life is the caller's):
// an End is not once the task is ended or its receipt is held (row 7).
func (m *Manager) retryTaskCallLocked(task *taskRecord, method hostproto.Method, mode taskEndWant) bool {
	if method == hostproto.MethodEnd && task.settle == settleEnded {
		return false
	}
	end := &task.end
	again := method != hostproto.MethodEnd || end.receipt == nil
	if method == hostproto.MethodEnd && end.want > mode {
		end.retryAt, end.retryDelay = time.Time{}, 0
		return again
	}
	if end.retryDelay == 0 {
		end.retryDelay = taskRetryFirst
	}
	end.retryAt = taskSettleNow().Add(end.retryDelay)
	limit := taskRetryMax
	if method == hostproto.MethodPrepare {
		limit = taskPrepareRetryMax
	}
	end.retryDelay = min(2*end.retryDelay, limit)
	return again
}

// receiveTaskReceiptLocked is receive(r): r is the complete receipt of the
// task from this Host life, of the call it came with (call; the zero value
// for an End's answer or the Host's event). One that the call cannot carry
// (receiptCall.fitsCall), that differs from the receipt already held, or
// whose termination exceeds every mode written for the task, is a Host
// doubt, and its error is returned; an equal one is a duplicate. It is held
// in memory until row 5 commits it, and a record not yet ending becomes
// ending. The Host's event takes it here too, exactly as an answer's.
func (m *Manager) receiveTaskReceiptLocked(task *taskRecord, identity supervisor.ProcessIdentity, r hostproto.DestroyAck, call receiptCall) error {
	if task.Finalized || task.settle >= settleSettled {
		m.staleTaskEvents++
		return nil
	}
	if task.Kind != TaskApp || task.Host != identity {
		return ErrFailedPrecondition
	}
	if !call.fitsCall(r) {
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", "receipt", errReceiptCall)
		return errReceiptCall
	}
	end := &task.end
	held := end.receipt
	if held == nil {
		held = task.DestroyAck
	}
	if held != nil {
		if *held == r {
			return nil
		}
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", "receipt", errSecondReceipt)
		return errSecondReceipt
	}
	if err := m.checkReceiptLocked(task, r); err != nil {
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", "receipt", err)
		return err
	}
	receipt := r
	end.receipt = &receipt
	// Before the commit of the receipt, which this hold may reach, is recorded.
	m.revokeFrontLocked(task)
	if !task.WorkerAssigned {
		task.WorkerID, task.WorkerAssigned = r.WorkerID, true
	}
	if task.settle < settleEnding {
		m.enterTaskEndingLocked(task, taskSettleNow())
	}
	end.retryAt, end.retryDelay = time.Time{}, 0
	m.signalTaskLocked(task)
	return nil
}

// checkReceiptLocked checks a receipt against the task: its key and Host
// life (the caller), its worker, its execution kind against the task's
// Initialize (receiptFitsInitialize, the rule answerAgreesLocked applies
// too) and Invoke calls, and its termination against the modes of the Ends
// written for the task and of the End out.
func (m *Manager) checkReceiptLocked(task *taskRecord, r hostproto.DestroyAck) error {
	if r.Key != task.Key || r.Validate() != nil || task.HostWorkerCount == 0 || r.WorkerID >= task.HostWorkerCount {
		return errReceiptFit
	}
	if task.WorkerAssigned && task.WorkerID != r.WorkerID || !receiptFitsInitialize(task, r) {
		return errReceiptFit
	}
	if r.ExecutionKind == hostproto.DestroyExecutionInvoke {
		// A call the Host admitted itself has no record here; the task it names must have
		// been named to the Host.
		if r.InvokeSequence&hostInvokeSequence != 0 {
			if !task.frontGranted {
				return errReceiptFit
			}
		} else if invokeCorrelationIndex(task, r.InvokeSequence) < 0 {
			return errReceiptFit
		}
	}
	written := task.end.written
	if task.end.out == hostproto.MethodEnd {
		written = max(written, task.end.outMode)
	}
	switch r.Cause {
	case hostproto.DestroyCauseTerm, hostproto.DestroyCauseKill:
		if receiptMode(r) > written {
			return errReceiptMode
		}
	case hostproto.DestroyCauseTimeout, hostproto.DestroyCauseInitializeFailure:
	default:
		return errReceiptFit
	}
	return nil
}

// receiptMode is the end mode a receipt's termination answers: term, kill,
// or none for a timeout or a failed initialization.
func receiptMode(r hostproto.DestroyAck) taskEndWant {
	switch r.Cause {
	case hostproto.DestroyCauseTerm:
		return endTerm
	case hostproto.DestroyCauseKill:
		return endKill
	}
	return endNone
}

// scheduleTaskTimerLocked sets the task's one timer to the earlier of the
// retryAt and endBy that a row waits for and that were still ahead at now,
// the time of the list's last row check. The timer's delay is counted from
// the present and fires at once when that deadline has passed meanwhile.
func (m *Manager) scheduleTaskTimerLocked(task *taskRecord, now time.Time) {
	end := &task.end
	var at time.Time
	if task.settle == settlePreparing && end.out == "" && end.want == endNone {
		// Row 3 waits for retryAt, row 2 for the window's end.
		if end.endBy.After(now) {
			at = end.endBy
		}
		if end.retryAt.After(now) && (at.IsZero() || end.retryAt.Before(at)) {
			at = end.retryAt
		}
	}
	if task.settle == settleEnding || task.settle == settleEnded {
		if end.endBy.After(now) {
			at = end.endBy
		}
		waitsRetry := end.out == "" && (task.settle == settleEnded || end.receipt == nil)
		if waitsRetry && end.retryAt.After(now) && (at.IsZero() || end.retryAt.Before(at)) {
			at = end.retryAt
		}
	}
	if end.timer != nil && at.Equal(end.timerAt) {
		return
	}
	m.stopTaskTimerLocked(task)
	if at.IsZero() {
		return
	}
	end.timerAt = at
	end.timer = time.AfterFunc(at.Sub(taskSettleNow()), func() { m.taskTimerFired(task, at) })
}

func (m *Manager) stopTaskTimerLocked(task *taskRecord) {
	if end := &task.end; end.timer != nil {
		end.timer.Stop()
		end.timer, end.timerAt = nil, time.Time{}
	}
}

func (m *Manager) taskTimerFired(task *taskRecord, at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !task.end.timerAt.Equal(at) {
		return // replaced or stopped
	}
	task.end.timer, task.end.timerAt = nil, time.Time{}
	m.runTaskListLocked(task)
}

// raiseTaskHostDoubtLocked raises a doubt about the task's Host: an answer
// it cannot give (stage: the call's method, or "receipt"), or its end overdue
// (stage "wait"). It releases nothing of the task.
func (m *Manager) raiseTaskHostDoubtLocked(task *taskRecord, cause, stage string, err error) {
	if cause == "host_answer_impossible" && !errors.Is(err, errHostAnswerImpossible) {
		err = fmt.Errorf("%w: %w", errHostAnswerImpossible, err)
	}
	// The Host admits no more requests of its own once the doubt is recorded.
	m.closeHostGateLocked(task.Host)
	// A doubted Host is asked nothing again: its end settles the task.
	m.noteTaskEndFailureLocked(task, hostproto.Method(stage), err, false)
	m.raiseHostDoubtLocked(task.Host, task.Group, cause)
}

func (m *Manager) noteTaskEndFailureLocked(task *taskRecord, method hostproto.Method, err error, again bool) {
	failure := string(method)
	if err != nil {
		failure += ": " + err.Error()
	}
	if failure == task.end.lastFailure {
		return
	}
	task.end.lastFailure = failure
	m.logTaskEndFailed(task, method, err, again)
}

// finalizingFailedCreate reports that the finalization wanted of task is a
// failed, aborted or refused Create's.
func finalizingFailedCreate(task *taskRecord) bool {
	return task.finalizeWanted == finalizeByAbort || task.finalizeWanted == finalizeByRefusal
}

// finalizeSettledTaskLocked finalizes a settled task for whoever asked. A
// failed, aborted or refused Create is DELETED for the runtime, and its Host,
// which may now have no user, is asked whether it is idle; any other task
// keeps its State.
func (m *Manager) finalizeSettledTaskLocked(task *taskRecord) error {
	state := task.State
	create := finalizingFailedCreate(task)
	if create {
		state = StateDeleted
	}
	if task.finalizeWanted == finalizeByAbort {
		task.Aborted = true
	}
	m.setTaskLifecycleLocked(task, state, true)
	task.UpdatedAt = time.Now().UTC()
	if err := m.finalizeTaskLocked(task); err != nil {
		return err
	}
	task.settle = settleFinalized
	m.stopTaskTimerLocked(task)
	m.logTaskEnd(task, "finalized", "")
	if create && task.Kind == TaskApp && m.groupCreates[task.Group] == 0 {
		life := m.hostLifeOfLocked(task.Host)
		m.requestIdleEndLocked(life, "create_failed", "")
		if entry := m.adoptGroupHostLocked(task.Group); entry != life {
			m.requestIdleEndLocked(entry, "create_failed", "")
		}
	}
	return nil
}

// finalizeRefusedTaskLocked settles and finalizes, in the caller's hold, an
// infra task refused by its Create: the one finalization, as for every
// finalized task. An app task's refusal is its record's (failAppCreateLocked).
func (m *Manager) finalizeRefusedTaskLocked(task *taskRecord, exit Exit) error {
	task.finalizeWanted = finalizeByRefusal
	task.finalizeErr = nil
	m.commitTaskEvidenceLocked(task, taskEvidence{kind: evidenceRefused, exit: exit})
	if task.Finalized || task.finalizeErr != nil {
		return task.finalizeErr
	}
	err := m.finalizeSettledTaskLocked(task)
	m.signalTaskLocked(task)
	return err
}

// endWait is what an end waits for, read from the record. Its refusals
// answer with its text and record its reason.
type endWait uint8

const (
	waitExit endWait = iota // no end asked: the task's exit is not yet known
	waitStart
	waitPrepare
	waitEnd
	waitAgain
	waitAccepted
	waitDrain
	waitForget
	waitHostEnd
	waitFinalize
)

func (w endWait) String() string {
	switch w {
	case waitStart:
		return "its end is asked and not yet sent to the Host"
	case waitPrepare:
		return "the Host has not yet answered the task's Prepare; its end follows the answer"
	case waitEnd:
		return "the Host has not yet answered the task's end"
	case waitAgain:
		return "the Host has not yet ended or released the task; it is asked again"
	case waitAccepted:
		return "the Host accepted the task's end; its receipt is awaited"
	case waitDrain:
		return "the task's calls in the Host have not yet returned"
	case waitForget:
		return "the Host has not yet released the task"
	case waitHostEnd:
		return "the Host is ending; its exit settles the task"
	case waitFinalize:
		return "its finalization has not run yet"
	}
	return "its exit is not yet known"
}

// reason is the wait's reason in the Manager's records.
func (w endWait) reason() string {
	switch w {
	case waitStart:
		return "end_not_sent"
	case waitPrepare:
		return "prepare_unanswered"
	case waitEnd:
		return "end_unanswered"
	case waitAgain:
		return "asked_again"
	case waitAccepted:
		return "end_accepted"
	case waitDrain:
		return "calls_draining"
	case waitForget:
		return "forget_unanswered"
	case waitHostEnd:
		return "host_ending"
	case waitFinalize:
		return "finalize_pending"
	}
	return "exit_unknown"
}

// taskWaitsLocked reads from the record what the task's end waits for.
func (m *Manager) taskWaitsLocked(task *taskRecord) endWait {
	end := &task.end
	switch {
	case task.settle >= settleSettled:
		return waitFinalize
	case end.want == endNone && end.receipt == nil:
		return waitExit
	}
	if life := m.hostLifeOfLocked(task.Host); life == nil || life.state != hostLive {
		return waitHostEnd
	}
	switch {
	case end.receipt != nil && !taskExitConfirmed(task):
		return waitDrain
	case end.out == hostproto.MethodPrepare:
		return waitPrepare
	case end.out == hostproto.MethodForget:
		return waitForget
	case end.out == hostproto.MethodEnd:
		return waitEnd
	case task.settle == settleEnding && end.want != endNone && end.endAccepted >= end.want:
		return waitAccepted
	case taskSettleNow().Before(end.retryAt):
		return waitAgain
	case task.settle == settleEnded:
		return waitForget
	}
	return waitStart
}

// taskEndAnswerMargin is how much before its caller's deadline a wait for an
// app task's settlement ends, so that the request's answer of why it still
// waits (api.TaskEnding) reaches the caller before its deadline.
const taskEndAnswerMargin = 500 * time.Millisecond

// awaitTaskLocked waits for an app task's settlement: until done(task), the
// margin before ctx's deadline, ctx's end, or the Manager's close
// (ErrManagerNotReady: nothing is left to settle it). It enters and returns
// with m.mu held.
func (m *Manager) awaitTaskLocked(ctx context.Context, task *taskRecord, done func(*taskRecord) bool) error {
	wait := ctx
	if deadline, ok := ctx.Deadline(); ok {
		margin := min(taskEndAnswerMargin, time.Until(deadline)/4)
		var cancel context.CancelFunc
		wait, cancel = context.WithDeadline(ctx, deadline.Add(-margin))
		defer cancel()
	}
	lifecycle := m.lifecycleContext()
	for !done(task) {
		if task.changed == nil {
			task.changed = make(chan struct{})
		}
		changed := task.changed
		m.unlockRPC()
		select {
		case <-changed:
			m.lockRPC(ctx)
		case <-wait.Done():
			m.lockRPC(ctx)
			if done(task) {
				return nil
			}
			return wait.Err()
		case <-lifecycle.Done():
			m.lockRPC(ctx)
			if done(task) {
				return nil
			}
			return ErrManagerNotReady
		}
	}
	return nil
}

// awaitTaskFinalizedLocked is a FinalizeTask request's: it asks for task's
// finalization and waits for it within ctx; a wait that ends first is a refusal
// (taskEndRefusalLocked). It enters and returns with m.mu held.
func (m *Manager) awaitTaskFinalizedLocked(ctx context.Context, task *taskRecord) error {
	if task.Finalized {
		return nil
	}
	task.finalizeErr = nil
	m.requestTaskFinalizeLocked(task, finalizeByShutdown)
	if err := m.awaitTaskLocked(ctx, task, func(task *taskRecord) bool {
		return task.Finalized || task.finalizeErr != nil || m.tasks[task.Key] != task
	}); errors.Is(err, ErrManagerNotReady) {
		return err
	} else if err != nil {
		return m.taskEndRefusalLocked(ctx, task, api.MethodFinalizeTask)
	}
	return task.finalizeErr
}

// taskEndRefusalLocked answers a request that waited for task's end and did
// not see it within its time. It says what the end waits for, and records
// that once for each request and thing waited for.
func (m *Manager) taskEndRefusalLocked(ctx context.Context, task *taskRecord, op string) error {
	waits := m.taskWaitsLocked(task)
	reported := op + "/" + waits.reason()
	if !task.waitsReported[reported] {
		if task.waitsReported == nil {
			task.waitsReported = make(map[string]bool)
		}
		task.waitsReported[reported] = true
		m.logTaskEndWaiting(ctx, task, op, waits.reason(), task.settle.String())
	}
	return api.TaskEnding{Op: op, Waits: waits.String()}
}
