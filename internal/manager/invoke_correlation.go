package manager

import (
	"errors"

	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/hostproto"
)

func destroyAckStatus(cause hostproto.DestroyCause) int32 {
	switch cause {
	case hostproto.DestroyCauseTerm:
		return 143
	case hostproto.DestroyCauseKill:
		return 137
	case hostproto.DestroyCauseTimeout, hostproto.DestroyCauseInitializeFailure:
		return 1
	default:
		return -1
	}
}

func taskExitConfirmed(task *taskRecord) bool {
	return task != nil && task.Exit != nil && task.Exit.Confirmed
}

func terminalCreateAbort(task *taskRecord) bool {
	return task != nil && task.Kind == TaskInfra && task.Aborted && task.Finalized && task.Exit == nil && !task.Reservation &&
		(task.FrontAbortDisposition == frontAbortShared && !task.FrontReleased ||
			task.FrontAbortDisposition == frontAbortReleased && task.FrontReleased)
}

func invokeCorrelationIndex(task *taskRecord, sequence uint64) int {
	if task == nil || sequence == 0 {
		return -1
	}
	for index := range task.InvokeCorrelations {
		if task.InvokeCorrelations[index].Sequence == sequence {
			return index
		}
	}
	return -1
}

func removeInvokeCorrelation(task *taskRecord, index int) {
	if task == nil || index < 0 || index >= len(task.InvokeCorrelations) {
		return
	}
	copy(task.InvokeCorrelations[index:], task.InvokeCorrelations[index+1:])
	task.InvokeCorrelations = task.InvokeCorrelations[:len(task.InvokeCorrelations)-1]
	if len(task.InvokeCorrelations) == 0 {
		task.InvokeCorrelations = nil
	}
}

// settleUnresolvedInvokesForTerminal clears the Invoke correlations of a task
// whose exit is being confirmed. If at least one unresolved
// Invoke (state issued or outcome_unknown) is cleared, its outcome can no
// longer be learned, so InvokeStatus becomes "unknown" in the same change, for
// whichever sequence it was. Otherwise the most recent recorded outcome
// ("completed", "nonterminal_error", or empty when never invoked) is kept.
func settleUnresolvedInvokesForTerminal(task *taskRecord) {
	if len(task.InvokeCorrelations) > 0 {
		task.InvokeStatus = "unknown"
	}
	task.InvokeCorrelations = nil
}

// invokeReturnedLocked records that one Invoke call of task returned from the
// Host call. The caller holds m.mu, resolves the call, and reads the task's
// list (a receipt held waits until no call of the task is inside the Host)
// last in the same hold, so a call the end let finish is resolved before the
// receipt's commit settles the task's other calls.
func (m *Manager) invokeReturnedLocked(task *taskRecord) {
	if task.invokesInHost > 0 {
		task.invokesInHost--
	}
	m.signalTaskLocked(task)
}

func (m *Manager) retireInvokeCorrelationLocked(task *taskRecord, index int, invokeErr error) error {
	if task == nil || index < 0 || index >= len(task.InvokeCorrelations) {
		return ErrResultUnknown
	}
	row := task.InvokeCorrelations[index]
	removeInvokeCorrelation(task, index)
	m.taskChangedWithInvokeDispositionLocked(task, &invokeDisposition{sequence: row.Sequence, err: invokeErr})
	return nil
}

// hostErrorCode returns the static host error code of a failed host call for
// the given method.
func hostErrorCode(err error, method hostproto.Method) (string, bool) {
	var hostErr *hostpool.CallError
	if !errors.As(err, &hostErr) || hostErr.Method != method {
		return "", false
	}
	return hostErr.Code, true
}

// classifiedInvokeError maps a conclusive host Invoke outcome to its manager
// classification. Only these host-classified outcomes leave the
// unknown-result path; transport loss stays ErrResultUnknown.
func classifiedInvokeError(err error) error {
	code, ok := hostErrorCode(err, hostproto.MethodInvoke)
	if !ok {
		return nil
	}
	switch code {
	case "queue_deadline_exceeded":
		return ErrInvokeQueueDeadlineExceeded
	case "deadline_exceeded":
		return ErrInvokeDeadlineExceeded
	case "invoke_wait_exceeded":
		return ErrInvokeWaitExceeded
	case "js_exception":
		return ErrInvokeJSException
	case "invalid_json", "unsupported_async":
		return ErrInvokeInvalidResult
	case "too_large":
		// Also a result of any size that the Host had no room to hold until it was sent.
		return ErrInvokeResultTooLarge
	case "out_of_memory":
		return ErrInvokeOutOfMemory
	case "unsupported_import":
		return ErrInvokeUnsupportedImport
	case "worker_busy", "task_busy":
		return ErrResourceExhausted
	case "task_terminating":
		return ErrFailedPrecondition
	default:
		return nil
	}
}
