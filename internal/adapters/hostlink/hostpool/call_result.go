package hostpool

import (
	"github.com/runv8/runv8/internal/adapters/hostlink/hostclient"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
)

// CallOutcome is how a Host call (Backend.Call) ended. Every call ends in
// exactly one.
type CallOutcome uint8

const (
	// CallAnswered: the Host's answer was read, a success or an error (with
	// or without a receipt).
	CallAnswered CallOutcome = iota + 1
	// CallNotWritten: the request was never written and the Host saw nothing
	// of it: the gate or the client refused it, its request could not be
	// built, or its caller's context ended before its write.
	CallNotWritten
	// CallStreamFailed: the request's write had begun and its stream failed
	// unexpectedly (lost, a broken protocol, a failed write, or an answer
	// overdue) before the answer was read: a doubt about the Host.
	CallStreamFailed
	// CallClosed: the request's write had begun and the client's own Close
	// ended its stream: deliberate, not a doubt.
	CallClosed
)

// CallResult is a Host call's one result.
type CallResult struct {
	Outcome CallOutcome
	// Response is the answer when Outcome is CallAnswered.
	Response hostproto.Response
	// Decoded is a success answer's result as the client decoded it
	// (hostclient.Result.Decoded); nil otherwise.
	Decoded any
	// Cause is why the call ended without an answer.
	Cause error
}

// CallApplier receives a call's CallResult, exactly once, on the Host
// client's apply goroutine, never on the goroutine that called. Admitted
// calls are applied in the order they were resolved; a refusal (the gate's,
// a request that could not be built, or the client's at admission) in the
// order it was queued. The appliers of one backend run one at a time, so an
// applier must not wait for anything that needs a later applier to run
// first: it must not close the same backend (Close waits for the appliers),
// wait for the result of another call on it, or wait for its call gate to
// empty (a call leaves the gate after its applier returns). Close waits for
// the appliers of the calls the client admitted, not for those of refusals
// that raced it, nor for a call that entered the gate but had not yet
// reached the client.
type CallApplier func(CallResult)

func callResultOf(result hostclient.Result) CallResult {
	outcome := CallNotWritten
	switch result.Outcome {
	case hostclient.Answered:
		outcome = CallAnswered
	case hostclient.StreamFailed:
		outcome = CallStreamFailed
	case hostclient.Closed:
		outcome = CallClosed
	}
	return CallResult{Outcome: outcome, Response: result.Response, Decoded: result.Decoded, Cause: result.Cause}
}
