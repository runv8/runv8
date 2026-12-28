package taskservice

import (
	"bytes"
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/containerd/ttrpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// slowAnswerSize is far above what one write of an answer takes at once, so
// only the held answer is written slowly.
const slowAnswerSize = 1 << 20

// slowAnswerConn writes a large answer in two halves with a pause between.
type slowAnswerConn struct{ net.Conn }

func (c slowAnswerConn) Write(data []byte) (int, error) {
	if len(data) < slowAnswerSize/2 {
		return c.Conn.Write(data)
	}
	first, err := c.Conn.Write(data[:len(data)/2])
	if err != nil {
		return first, err
	}
	time.Sleep(30 * time.Millisecond)
	second, err := c.Conn.Write(data[first:])
	return first + second, err
}

type slowAnswerHandshaker struct{}

func (slowAnswerHandshaker) Handshake(_ context.Context, conn net.Conn) (net.Conn, interface{}, error) {
	return slowAnswerConn{conn}, nil, nil
}

type heldAnswer struct {
	data []byte
	err  error
}

// busyServer is a ttrpc server with one connection that is active and one that
// is idle. ttrpc calls a connection active when it has finished an answer and
// another request on it is still unanswered.
type busyServer struct {
	server   *ttrpc.Server
	listener *net.UnixListener
	// release lets the held request answer; answer is what its caller read.
	release chan struct{}
	answer  chan heldAnswer
	// looked is closed when the idle connection was closed: the server has
	// looked at its connections.
	looked chan struct{}
}

func newBusyServer(t *testing.T) *busyServer {
	t.Helper()
	server, err := ttrpc.NewServer(ttrpc.WithServerHandshaker(slowAnswerHandshaker{}))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "s")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	busy := &busyServer{
		server: server, listener: listener,
		release: make(chan struct{}), answer: make(chan heldAnswer, 1),
		looked: make(chan struct{}),
	}
	started := make(chan string, 3)
	gates := map[string]chan struct{}{"held": busy.release, "first": make(chan struct{}), "second": make(chan struct{})}
	server.Register("test.Drain", map[string]ttrpc.Method{
		"Wait": func(ctx context.Context, unmarshal func(interface{}) error) (interface{}, error) {
			var name wrapperspb.StringValue
			if err := unmarshal(&name); err != nil {
				return nil, err
			}
			gate := gates[name.Value]
			if gate == nil {
				return &wrapperspb.BytesValue{}, nil
			}
			started <- name.Value
			select {
			case <-gate:
			case <-ctx.Done(): // the connection is gone: the test has ended
				return nil, ctx.Err()
			}
			if name.Value != "held" {
				return &wrapperspb.BytesValue{}, nil
			}
			return &wrapperspb.BytesValue{Value: bytes.Repeat([]byte{'a'}, slowAnswerSize)}, nil
		},
	})
	// The product serves its listener this way: the server's Close of it does nothing.
	// It returns once the listener itself is closed.
	go func() { _ = server.Serve(context.Background(), taskServiceListener{listener}) }()
	t.Cleanup(func() { _ = listener.Close() })

	dial := func(options ...ttrpc.ClientOpts) *ttrpc.Client {
		conn, err := net.Dial("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		client := ttrpc.NewClient(conn, options...)
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	call := func(client *ttrpc.Client, name string) <-chan heldAnswer {
		done := make(chan heldAnswer, 1)
		go func() {
			var response wrapperspb.BytesValue
			err := client.Call(context.Background(), "test.Drain", "Wait", wrapperspb.String(name), &response)
			done <- heldAnswer{response.Value, err}
		}()
		return done
	}
	await := func(what string, done <-chan heldAnswer) {
		select {
		case result := <-done:
			if result.err != nil {
				t.Fatalf("%s: %v", what, result.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s was not answered", what)
		}
	}
	awaitStart := func() {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("the request did not start")
		}
	}

	idle := dial(ttrpc.WithOnClose(func() { close(busy.looked) }))
	await("the idle connection's request", call(idle, ""))

	client := dial()
	held := call(client, "held")
	awaitStart()
	first := call(client, "first")
	awaitStart()
	second := call(client, "second")
	awaitStart()
	// The first answer leaves the held request unanswered, which makes the
	// connection active; the second answer shows that the server is past that.
	close(gates["first"])
	await("the first request", first)
	close(gates["second"])
	await("the second request", second)
	go func() { busy.answer <- <-held }()
	return busy
}

func (b *busyServer) checkAnswer(t *testing.T) {
	t.Helper()
	select {
	case result := <-b.answer:
		if result.err != nil || !bytes.Equal(result.data, bytes.Repeat([]byte{'a'}, slowAnswerSize)) {
			t.Fatalf("the held answer: %d of %d bytes, %v", len(result.data), slowAnswerSize, result.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the held request was not answered")
	}
}

// A connection that stays active is neither cut nor waited for longer than the
// caller allows, and the calls of Shutdown that the drain repeats report no
// error of their own once it has drained.
func TestTaskServiceDrainKeepsAnActiveConnectionUntilTheDeadline(t *testing.T) {
	busy := newBusyServer(t)
	defer func() { _ = busy.server.Close() }()
	// Longer than ttrpc's interval, so that it ticks within the whole drain too.
	deadline := time.Now().Add(300 * time.Millisecond)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	// As the product does: its own listener first, then the drain.
	if err := busy.listener.Close(); err != nil {
		t.Fatal(err)
	}
	if err := drainServer(ctx, busy.server); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain with an active connection = %v, want the deadline", err)
	}
	if early := time.Until(deadline); early > 0 {
		t.Fatalf("the drain ended %v before the deadline", early)
	}
	select {
	case result := <-busy.answer:
		t.Fatalf("the held request ended during the drain: %d bytes, %v", len(result.data), result.err)
	default:
	}
	close(busy.release)
	busy.checkAnswer(t)
	again, cancelAgain := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelAgain()
	if err := drainServer(again, busy.server); err != nil {
		t.Fatalf("drain after the last answer = %v", err)
	}
}

// A connection that is active when the task service starts to drain, and idle
// shortly after, does not hold the end of the run until ttrpc's own next look,
// 200 ms later; the answer being written meanwhile still arrives whole.
func TestTaskServiceDrainEndsSoonAfterTheLastAnswer(t *testing.T) {
	// The drain takes about 50 ms here (30 ms of it the slow write) and never
	// less than 200 ms with ttrpc's interval alone. The bound leaves a busy
	// machine 100 ms, and one of a few attempts has to stay within it.
	const bound = 150 * time.Millisecond
	var took []time.Duration
	for range 5 {
		busy := newBusyServer(t)
		go func() {
			<-busy.looked
			close(busy.release)
		}()
		start := time.Now()
		if err := shutdownAfterManagerLoss(&Service{}, busy.listener, busy.server); err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(start)
		busy.checkAnswer(t)
		if elapsed < bound {
			return
		}
		took = append(took, elapsed)
	}
	t.Fatalf("every drain took %v or longer: %v", bound, took)
}
