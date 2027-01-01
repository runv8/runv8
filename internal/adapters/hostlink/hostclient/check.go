package hostclient

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
)

// A request the Host accepts itself is not seen by the Manager, so no answer of
// it is waited for. The client asks instead, of every Host it gave a road, a
// Check: whether such a call is owed its worker's reply the time of a request
// that can wait (timing.Times.AnswerGrace) past its entry deadline. The first is
// asked a check interval after the road was written, each further one a check
// interval after the answer to the one before.
//
// The check interval (timing.Times.CheckInterval) is within how long a Check is
// answered, and how long after an answer the next is asked. Its default comes
// from kubelet's defaults for a liveness probe, which act on a dead container
// after 30 s (failureThreshold 3, periodSeconds 10), so that a stuck Host is
// found no later. The longest way takes three of these: a Check that just missed
// it is answered, the next is asked, that one is answered. It is an aim and not
// a bound: a Check's wait for its turn to be written, a judgement of other
// requests already under way, a time the Manager is held up, periods added while
// answers wait to be read and a late applier come on top. It is also how long a
// request's write may go on with none of it taken (writeWhole), and how much of
// a request's time to be answered is counted in periods (answerReader).

// armCheck has a Check asked a check interval from now. There is one such timer
// or one Check under way, never both.
func (c *Client) armCheck() {
	time.AfterFunc(c.times.CheckInterval, c.check)
}

// check asks one Check, on the control stream. It takes no seat of the stream:
// there is at most one. It has no caller's ID and is known by its wire ID
// alone: a caller can come to know the client's IDs, and may name one as its
// own. A client that is closed or banned asks none, and none follows: a failed
// stream has banned its client.
func (c *Client) check() {
	call, body, err := c.checkRequest()
	if err != nil {
		// Without its Checks a Host is not watched: fail rather than go on so.
		c.failStream(c.control, fmt.Errorf("%w: make a Check: %v", ErrProtocolViolation, err), false)
		return
	}
	c.mu.Lock()
	if c.closed || c.banned {
		c.mu.Unlock()
		return
	}
	c.pending[call.wireRequestID] = call
	c.control.queueWriteLocked(writeRequest{body: body, ctx: context.Background(), call: call})
	c.mu.Unlock()
}

// checkRequest is a Check's call and its encoded request.
func (c *Client) checkRequest() (*Call, []byte, error) {
	wireRequestID, err := c.nextRequestID()
	if err != nil {
		return nil, nil, err
	}
	payload, err := json.Marshal(hostproto.CheckPayload{AnswerGraceMS: uint64(c.times.AnswerGrace().Milliseconds())})
	if err != nil {
		return nil, nil, err
	}
	body, err := hostproto.MarshalRequest(hostproto.Request{Version: hostproto.ProtocolVersion,
		RequestID: wireRequestID, Method: hostproto.MethodCheck, Payload: payload})
	if err != nil {
		return nil, nil, err
	}
	return &Call{
		client:        c,
		stream:        c.control,
		method:        hostproto.MethodCheck,
		wireRequestID: wireRequestID,
		apply:         c.checked,
	}, body, nil
}

// checked is a Check's applier. A Check that is answered here found no call
// overdue: the reader fails the stream with one that did (deliverResponse). A
// Check that got no answer ended with its stream, which has failed or is
// closed.
func (c *Client) checked(result Result) {
	if result.Outcome == Answered {
		c.armCheck()
	}
}
