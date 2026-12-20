package hostclient

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/hostproto"
)

// A Stats result the client cannot read (a Host of another build answers in
// another shape, or a field of it is null or out of range) costs that call its
// answer, as the Host's own stats_unavailable would. It does not fail the
// stream: the connection, and so every other call and task of the Host, goes
// on. What tells the answer from other messages (its frame, request_id and
// that its result is an object) still fails the stream, in the test below.
func TestUnreadableStatsResultFailsOnlyTheCall(t *testing.T) {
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

	// The Host answers each Stats call with the next result in turn.
	results := []string{
		`{"heap_used_bytes":1,"heap_limit_bytes":2,"external_bytes":3,"execution_ns":4,"cpu_ns":5,"host_rss_bytes":6}`,
		`{"heap_used_bytes":1}`,
		`{"heap_used_bytes":1,"heap_limit_bytes":2,"external_bytes":3,"cpu_ns":null}`,
		`{"heap_used_bytes":-1,"heap_limit_bytes":2,"external_bytes":3,"cpu_ns":5}`,
		`{"heap_used_bytes":1,"heap_limit_bytes":2,"external_bytes":3,"cpu_ns":1e400}`,
		`{"heap_used_bytes":1,"heap_limit_bytes":2,"external_bytes":3,"cpu_ns":18446744073709551616}`,
		`{"heap_used_bytes":1,"heap_limit_bytes":2,"external_bytes":3,"cpu_ns":5}`,
	}
	go func() {
		for _, result := range results {
			body, err := hostproto.ReadFrame(controlHost)
			if err != nil {
				return
			}
			var request struct {
				RequestID string `json:"request_id"`
			}
			if json.Unmarshal(body, &request) != nil {
				return
			}
			answer := fmt.Sprintf(`{"version":%d,"request_id":%q,"result":%s}`, hostproto.ProtocolVersion, request.RequestID, result)
			if hostproto.WriteFrame(controlHost, []byte(answer)) != nil {
				return
			}
		}
	}()

	key := hostproto.TaskKey{TaskID: "task-1", Generation: hostproto.Generation{BootID: "boot", OwnerSession: "session", CreateSequence: 1}}
	for index, wantReadable := range []bool{false, false, false, false, false, false, true} {
		request, err := hostproto.NewRequest(hostproto.MethodStats, key, hostproto.EmptyPayload{})
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan Result, 1)
		client.Call(context.Background(), request, func(result Result) { got <- result })
		var result Result
		select {
		case result = <-got:
		case <-time.After(5 * time.Second):
			t.Fatalf("call %d was not answered", index)
		}
		if result.Outcome != Answered {
			t.Fatalf("call %d: outcome = %v (%v), want Answered", index, result.Outcome, result.Cause)
		}
		if wantReadable {
			if result.Response.Error != nil {
				t.Fatalf("call %d: the readable result was answered %+v", index, result.Response.Error)
			}
			if _, err := hostproto.DecodeResult(hostproto.MethodStats, result.Response.Result); err != nil {
				t.Fatalf("call %d: %v", index, err)
			}
			continue
		}
		if result.Response.Error == nil || result.Response.Error.Code != "stats_unavailable" {
			t.Fatalf("call %d: answer = %+v, want stats_unavailable", index, result.Response)
		}
	}
	select {
	case <-client.TransportFailure():
		t.Fatal("an unreadable Stats result failed the connection")
	default:
	}
}

// A response whose result is not even an object is not a Stats result that
// could not be read but a message that cannot be told from another: it fails
// the stream, as for every method.
func TestStatsResultThatIsNotAnObjectFailsTheStream(t *testing.T) {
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
	go func() {
		body, err := hostproto.ReadFrame(controlHost)
		if err != nil {
			return
		}
		var request struct {
			RequestID string `json:"request_id"`
		}
		if json.Unmarshal(body, &request) != nil {
			return
		}
		answer := fmt.Sprintf(`{"version":%d,"request_id":%q,"result":[1]}`, hostproto.ProtocolVersion, request.RequestID)
		_ = hostproto.WriteFrame(controlHost, []byte(answer))
	}()
	key := hostproto.TaskKey{TaskID: "task-1", Generation: hostproto.Generation{BootID: "boot", OwnerSession: "session", CreateSequence: 1}}
	request, err := hostproto.NewRequest(hostproto.MethodStats, key, hostproto.EmptyPayload{})
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan Result, 1)
	client.Call(context.Background(), request, func(result Result) { got <- result })
	select {
	case result := <-got:
		if result.Outcome != StreamFailed {
			t.Fatalf("outcome = %v (%v), want StreamFailed", result.Outcome, result.Cause)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the call was not resolved")
	}
	select {
	case <-client.TransportFailure():
	case <-time.After(5 * time.Second):
		t.Fatal("the connection did not fail")
	}
}
