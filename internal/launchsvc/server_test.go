//go:build linux

package launchsvc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/api"
)

// testBound limits each wait of these tests; none of them measures with it.
const testBound = 30 * time.Second

// heldHandler holds every connection in Open, and its slot with it, until
// release is closed.
type heldHandler struct {
	entered chan struct{}
	release chan struct{}
}

func (h *heldHandler) Open(conn *Conn) (Call, bool) {
	h.entered <- struct{}{}
	<-h.release
	conn.Stop(func() {})
	return nil, false
}

// slowHandler answers every request after delay.
type slowHandler struct{ delay time.Duration }

type slowCall struct {
	conn  *Conn
	delay time.Duration
}

func (h slowHandler) Open(conn *Conn) (Call, bool) {
	return &slowCall{conn: conn, delay: h.delay}, true
}

func (c *slowCall) Answer(api.Message) (any, error) {
	time.Sleep(c.delay)
	return struct{}{}, nil
}
func (*slowCall) Answered(api.Message, error)            {}
func (*slowCall) Encoded(error)                          {}
func (*slowCall) Written(api.Message, any, error, error) {}
func (c *slowCall) Close()                               { c.conn.Stop(func() {}) }

// serveForTest serves handler, with the given request read deadline, until the
// test ends.
func serveForTest(t *testing.T, handler Handler, readTimeout time.Duration) (*Server, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "m.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	var gate sync.Mutex
	server := NewServer(handler, &gate, func() bool { return false }, listener, nil)
	server.requestReadTimeout = readTimeout
	served := make(chan error, 1)
	go func() { served <- server.Serve(context.Background()) }()
	t.Cleanup(func() {
		_ = listener.Close()
		if err := <-served; err != nil {
			t.Error(err)
		}
		server.Wait()
	})
	return server, path
}

func dialForTest(t *testing.T, path string) net.Conn {
	t.Helper()
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(testBound)); err != nil {
		t.Fatal(err)
	}
	return conn
}

// awaitServerClose waits for the server to close conn with nothing sent on it.
func awaitServerClose(t *testing.T, conn net.Conn) {
	t.Helper()
	n, err := conn.Read(make([]byte, 1))
	if n != 0 || !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("read = %d, %v, want the server's close", n, err)
	}
}

func awaitSlots(t *testing.T, server *Server, want int) {
	t.Helper()
	until := time.Now().Add(testBound)
	for len(server.connections) != want {
		if time.Now().After(until) {
			t.Fatalf("%d connection slots held, want %d", len(server.connections), want)
		}
		time.Sleep(time.Millisecond)
	}
}

func requestFrame(t *testing.T) []byte {
	t.Helper()
	frame, err := api.EncodeClientFrame(api.Message{Version: api.ProtocolVersion, Kind: api.MessageRequest, RequestID: "r", Method: api.MethodDeleteDead, Payload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	return frame
}

// With every slot held, the next connection is closed unanswered, and the
// slots come back when their connections end.
func TestConnectionCap(t *testing.T) {
	handler := &heldHandler{entered: make(chan struct{}, rpcMaxConnections+1), release: make(chan struct{})}
	// No connection gets as far as the request read: its deadline plays no part.
	server, path := serveForTest(t, handler, time.Hour)
	release := sync.OnceFunc(func() { close(handler.release) })
	t.Cleanup(release) // runs before the server's cleanup, which joins the workers

	held := make([]net.Conn, rpcMaxConnections)
	for i := range held {
		held[i] = dialForTest(t, path)
		select {
		case <-handler.entered:
		case <-time.After(testBound):
			t.Fatalf("connection %d did not reach the handler", i+1)
		}
	}
	awaitServerClose(t, dialForTest(t, path))
	release()
	for _, conn := range held {
		awaitServerClose(t, conn)
	}
	awaitSlots(t, server, 0)
}

// gatedHandler is slowHandler whose Open waits for a value on open.
type gatedHandler struct {
	slowHandler
	open chan struct{}
}

func (h *gatedHandler) Open(conn *Conn) (Call, bool) {
	<-h.open
	return h.slowHandler.Open(conn)
}

// A connection that sends no complete request is closed at the read deadline,
// not before it, and gives its slot back.
func TestRequestReadDeadline(t *testing.T) {
	const timeout = 500 * time.Millisecond
	frame := requestFrame(t)
	for _, test := range []struct {
		name string
		sent []byte
	}{
		{"nothing sent", nil},
		{"part of the length", frame[:2]},
		{"part of the body", frame[:len(frame)-1]},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler := &gatedHandler{open: make(chan struct{})}
			server, path := serveForTest(t, handler, timeout)
			open := sync.OnceFunc(func() { close(handler.open) })
			t.Cleanup(open) // runs before the server's cleanup, which joins the workers
			conn := dialForTest(t, path)
			if len(test.sent) > 0 {
				if _, err := conn.Write(test.sent); err != nil {
					t.Fatal(err)
				}
			}
			// The read, and its deadline, start only after this.
			start := time.Now()
			open()
			awaitServerClose(t, conn)
			if held := time.Since(start); held < timeout {
				t.Errorf("closed after %v, before the %v deadline", held, timeout)
			}
			awaitSlots(t, server, 0)
		})
	}
}

// The read deadline does not bound the answer: a request that arrives in two
// parts gets its reply although the handler takes longer than the deadline.
func TestAnswerOutlastsRequestReadDeadline(t *testing.T) {
	// Long enough that a loaded machine delivers the two parts in time.
	const timeout = 5 * time.Second
	server, path := serveForTest(t, slowHandler{delay: timeout + time.Second}, timeout)
	frame := requestFrame(t)
	conn := dialForTest(t, path)
	if _, err := conn.Write(frame[:2]); err != nil {
		t.Fatal(err)
	}
	awaitSlots(t, server, 1)
	if _, err := conn.Write(frame[2:]); err != nil {
		t.Fatal(err)
	}
	if _, err := api.ReadReplyFrame(conn); err != nil {
		t.Fatalf("read the reply: %v", err)
	}
	awaitServerClose(t, conn)
	awaitSlots(t, server, 0)
}

func TestNewServerBoundsTheRequestRead(t *testing.T) {
	var gate sync.Mutex
	server := NewServer(slowHandler{}, &gate, func() bool { return false }, nil, nil)
	if server.requestReadTimeout != rpcRequestReadTimeout {
		t.Fatalf("request read timeout = %v, want %v", server.requestReadTimeout, rpcRequestReadTimeout)
	}
}
