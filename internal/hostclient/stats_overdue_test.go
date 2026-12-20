package hostclient

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/hostproto"
)

// A Stats call is a control call like any other: the Host that never answers
// it has the connection failed AnswerGrace after the call was written, which
// is what the Manager's own handling of a lost Host then follows. Stats adds
// no earlier deadline of its own; the Manager's 250 ms budget bounds only how
// long the caller waits, and the call stays the Host's to answer or fail.
func TestUnansweredStatsFailsTheConnectionAtTheGrace(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for AnswerGrace")
	}
	t.Parallel()
	controlClient, controlHost := net.Pipe()
	invokeClient, invokeHost := net.Pipe()
	defer controlHost.Close()
	defer invokeHost.Close()
	client, err := newClient(controlClient, invokeClient, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	key := hostproto.TaskKey{TaskID: "task-1", Generation: hostproto.Generation{BootID: "boot", OwnerSession: "session", CreateSequence: 1}}
	request, err := hostproto.NewRequest(hostproto.MethodStats, key, hostproto.EmptyPayload{})
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan Result, 1)
	written := make(chan time.Time, 1)
	go func() {
		// The Host reads the request and says nothing.
		if _, err := hostproto.ReadFrame(controlHost); err == nil {
			written <- time.Now()
		}
	}()
	client.Call(context.Background(), request, func(result Result) { results <- result })

	var wroteAt time.Time
	select {
	case wroteAt = <-written:
	case <-time.After(5 * time.Second):
		t.Fatal("the Stats request was not written")
	}
	select {
	case result := <-results:
		if waited := time.Since(wroteAt); waited < AnswerGrace-time.Second {
			t.Fatalf("the call ended after %v, before the %v grace", waited, AnswerGrace)
		}
		if result.Outcome != StreamFailed {
			t.Fatalf("outcome = %v, want StreamFailed", result.Outcome)
		}
		if !errors.Is(result.Cause, ErrCallOverdue) || !errors.Is(result.Cause, ErrConnectionLost) {
			t.Fatalf("cause = %v, want an overdue call and a lost connection", result.Cause)
		}
	case <-time.After(AnswerGrace + 15*time.Second):
		t.Fatal("the unanswered Stats call never ended")
	}
	select {
	case <-client.TransportFailure():
	case <-time.After(5 * time.Second):
		t.Fatal("the connection failure was not signalled")
	}
}
