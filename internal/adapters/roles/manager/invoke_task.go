package manager

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/node/domain/routing"
	"github.com/runv8/runv8/internal/node/usecase/invoke"
)

// An Invoke is written from its task's record, as an Initialize is: the
// hold that admits it takes one of the record's invokes and one of its Host
// life's calls and writes it. Its applier returns both and writes its result
// into the record exactly once, also after its caller left; the caller waits
// for the outcome or leaves.

// invokeOutcome is what an Invoke's applier hands its caller.
type invokeOutcome struct {
	output  hostproto.InvokeResult
	release func()
	err     error
}

// invokeAdmitsLocked is the record's part of the test an Invoke passes in the
// hold that writes it: a live record whose Start published, with no
// Initialize out, no end wanted and no receipt held.
func (m *Manager) invokeAdmitsLocked(task *taskRecord) bool {
	end := &task.end
	return routing.InvokeCandidate(task.Kind == TaskApp, startPublished(task), task.settle == settleLive,
		end.initOut, end.want != endNone, end.receipt != nil, task.Finalized) && m.tasks[task.Key] == task
}

// writeTaskInvokeLocked is the event Invoke requested on the record. Only a
// live record whose Start published, with no Initialize out, no end wanted
// and no receipt held, that passes admitHostWriteLocked (its caller still
// there, its deadline ahead, the gate open), admits it; every other record
// refuses it and nothing is taken or written. It takes the task's next
// sequence (a sequence the caller named must be above every one issued), a
// correlation, one of invokes and one of the Host life's calls, and writes
// the Invoke in this hold: built, its request built and checked before this
// hold, so only its sequence is written here (Backend.CallBuilt, which
// never waits). The returned channel holds the outcome or a marker from the
// caller that it has stopped waiting.
func (m *Manager) writeTaskInvokeLocked(ctx context.Context, task *taskRecord, request InvokeRequest, built *hostproto.InvokeBuild) (chan invokeOutcome, error) {
	switch {
	case m.poisoned || m.lifecycleContext().Err() != nil:
		return nil, ErrManagerNotReady
	case !m.invokeAdmitsLocked(task):
		return nil, ErrFailedPrecondition
	}
	sequence, status := invoke.NextSequence(request.InvokeSequence, task.InvokeHighWater, hostInvokeSequence)
	switch status {
	case invoke.SequenceAlreadyIssued:
		return nil, ErrResultUnknown
	case invoke.SequenceReservedForHost:
		return nil, ErrFailedPrecondition
	}
	if len(task.InvokeCorrelations) >= maxInvokeCorrelations {
		return nil, ErrResourceExhausted
	}
	// The request's deadline is the one built into it.
	life, err := m.admitHostWriteLocked(ctx, task, hostproto.MethodInvoke, request.DeadlineUnixMS, "invoke_failed")
	if err != nil {
		return nil, err
	}
	task.InvokeHighWater = sequence
	task.LastInvokeID = request.RequestID
	task.InvokeStatus = "sent"
	task.InvokeCorrelations = append(task.InvokeCorrelations, invokeCorrelation{Sequence: sequence, State: invokeCorrelationIssued})
	task.UpdatedAt = time.Now().UTC()
	m.taskChangedLocked(task)
	task.invokesInHost++
	m.takeHostCallLocked(life)
	out := make(chan invokeOutcome, 1)
	// The road goes ahead of the first call that may use fetch(). Without it the
	// call runs and its fetch() fails.
	if task.fetches && m.deps.Egress != nil {
		m.deps.Egress.Road(task.backend)
	}
	task.backend.CallBuilt(m.hostCallContext(ctx), built.Sequenced(sequence), func(result hostpool.CallResult) {
		outcome := m.applyInvokeCall(task, life, sequence, result)
		if outcome.err == nil {
			// The Host client still counts this output. Take the HTTP
			// reservation before handing it to the waiting Front.
			size := int64(len(outcome.output.OutputJSON)) + int64(len(outcome.output.Body))
			outcome.release = m.frontResponses.reserve(task.SandboxID, size)
			if outcome.release == nil {
				outcome = invokeOutcome{err: ErrResourceExhausted}
			}
		}
		invoke.Deliver(out, outcome, outcome.release)
	})
	return out, nil
}

// applyInvokeCall is the applier of an Invoke: in one hold of m.mu it returns
// the call to its Host life and one of the record's invokes, writes the
// result into the record, and reads the list, which commits a receipt held
// once invokes is 0 (row 5).
func (m *Manager) applyInvokeCall(task *taskRecord, life *hostLife, sequence uint64, result hostpool.CallResult) invokeOutcome {
	// An answer's result, most of which is its output, was decoded by the
	// client that read it. An unparsed legacy answer can be decoded here
	// before the hold. An encoded byte response requires the client's room.
	invoked := invokeDecoded{decoded: result.Decoded}
	if result.Outcome == hostpool.CallAnswered && result.Response.Error == nil && invoked.decoded == nil {
		invoked.decoded, invoked.err = hostproto.DecodeResult(hostproto.MethodInvoke, result.Response.Result)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.returnHostCallLocked(life)
	m.invokeReturnedLocked(task)
	if m.tasks[task.Key] != task || task.Finalized {
		m.staleTaskEvents++
		return invokeOutcome{err: fmt.Errorf("%w: task reached a terminal outcome", ErrResultUnknown)}
	}
	outcome := m.applyInvokeResultLocked(task, life, sequence, result, invoked)
	m.runTaskListLocked(task)
	return outcome
}

// invokeDecoded is an Invoke's answer decoded.
type invokeDecoded struct {
	decoded any
	err     error
}

// applyInvokeResultLocked writes an Invoke's result into its correlation (the
// Answers table). ok completes it. A failure that carries the task's receipt
// (deadline_exceeded, task_killed) is the task's end: the receipt is received
// and its commit settles the correlation. An invokeAnswerFailed response
// retires the correlation without reporting the task's end. An unwritten Invoke
// also retires it if the receipt held does not name that Invoke; one refused
// because its Host takes no call any more (ErrHostRefused) is a failed
// precondition. A failed
// stream, the client's close, and any other answer leave its outcome unknown; a
// failed stream with the gate open, and an answer outside the table, are a
// doubt about the Host.
func (m *Manager) applyInvokeResultLocked(task *taskRecord, life *hostLife, sequence uint64, result hostpool.CallResult, answered invokeDecoded) invokeOutcome {
	index := invokeCorrelationIndex(task, sequence)
	unknown := func(cause error) invokeOutcome {
		if index >= 0 {
			task.InvokeCorrelations[index].State = invokeCorrelationUnknown
			task.InvokeStatus = "unknown"
			m.taskChangedLocked(task)
		}
		return invokeOutcome{err: fmt.Errorf("%w: %v", ErrResultUnknown, cause)}
	}
	retire := func(cause, err error) invokeOutcome {
		if index >= 0 {
			task.InvokeStatus = "nonterminal_error"
			if retireErr := m.retireInvokeCorrelationLocked(task, index, cause); retireErr != nil {
				return invokeOutcome{err: fmt.Errorf("%w: nonterminal invoke disposition: %v", ErrResultUnknown, retireErr)}
			}
		}
		return invokeOutcome{err: err}
	}
	switch result.Outcome {
	case hostpool.CallNotWritten:
		m.raiseIfTransportFailedLocked(task, "invoke_failed", task.backend)
		// Never written must agree with the receipt held: one that names
		// this Invoke says it ran (a doubt, its outcome unknown).
		if err := m.answerAgreesLocked(task, hostproto.MethodInvoke, sequence, nil); err != nil {
			return unknown(err)
		}
		if errors.Is(result.Cause, hostpool.ErrTooManyPending) {
			return retire(result.Cause, ErrResourceExhausted)
		}
		// The Host takes no call any more: the answer is the one an Invoke
		// gets that finds its Host's gate closed before its write.
		if errors.Is(result.Cause, hostpool.ErrHostRefused) {
			return retire(result.Cause, fmt.Errorf("%w: %w", ErrFailedPrecondition, hostpool.ErrHostRefused))
		}
		return retire(result.Cause, fmt.Errorf("%w: %v", ErrResultUnknown, result.Cause))
	case hostpool.CallStreamFailed:
		if life.state == hostLive {
			m.raiseHostDoubtLocked(task.Host, task.Group, "invoke_failed")
		}
		return unknown(result.Cause)
	case hostpool.CallClosed:
		return unknown(result.Cause)
	}
	response := result.Response
	// An answer that carries a receipt is received first (a receipt this
	// answer cannot carry is a doubt about the Host, raised by receive);
	// then the answer and the receipt held must agree. Either disagreement
	// leaves the Invoke's outcome unknown.
	var carried *hostproto.DestroyAck
	if answer := response.Error; answer != nil && answer.Receipt != nil {
		carried = answer.Receipt
		call := receiptCall{method: hostproto.MethodInvoke, sequence: sequence, code: answer.Code}
		if err := m.receiveTaskReceiptLocked(task, task.Host, *answer.Receipt, call); err != nil {
			return unknown(err)
		}
	}
	if err := m.answerAgreesLocked(task, hostproto.MethodInvoke, sequence, carried); err != nil {
		return unknown(err)
	}
	if answer := response.Error; answer != nil {
		callErr := &hostpool.CallError{Method: hostproto.MethodInvoke, Code: answer.Code}
		classified := classifiedInvokeError(callErr)
		if answer.Receipt != nil {
			// ended(r): the receipt's commit (row 5, once no Invoke is out)
			// settles this correlation with the task's others.
			if answer.Code == "deadline_exceeded" {
				return invokeOutcome{err: fmt.Errorf("%w: host terminated the execution", classified)}
			}
			return invokeOutcome{err: fmt.Errorf("%w: task reached a terminal outcome", ErrResultUnknown)}
		}
		if invokeAnswerFailed(answer.Code) {
			if classified == nil {
				classified = ErrResultUnknown
			}
			return retire(classified, fmt.Errorf("%w: %v", classified, callErr))
		}
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", string(hostproto.MethodInvoke),
			fmt.Errorf("%s answered %s", hostproto.MethodInvoke, answer.Code))
		return unknown(callErr)
	}
	invoked, ok := answered.decoded.(hostproto.InvokeResult)
	if err := answered.err; err != nil || !ok {
		if err == nil {
			err = errReceiptFit
		}
		m.raiseTaskHostDoubtLocked(task, "host_answer_impossible", string(hostproto.MethodInvoke), err)
		return unknown(err)
	}
	if index < 0 {
		return invokeOutcome{err: fmt.Errorf("%w: task reached a terminal outcome before the response", ErrResultUnknown)}
	}
	task.InvokeStatus = "completed"
	if err := m.retireInvokeCorrelationLocked(task, index, nil); err != nil {
		return invokeOutcome{err: ErrResultUnknown}
	}
	return invokeOutcome{output: invoked}
}

// invokeAnswerFailed identifies the nonterminal failures the Manager accepts
// without a receipt. The Invoke may have run and changed what the task holds.
func invokeAnswerFailed(code string) bool {
	switch code {
	case "worker_busy", "task_busy", "task_terminating", "queue_deadline_exceeded", "js_exception", "invalid_json",
		"too_large", "out_of_memory", "unsupported_async", "unsupported_import", "invoke_wait_exceeded":
		return true
	}
	return false
}
