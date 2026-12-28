package podfront

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/diaglog"
	"github.com/runv8/runv8/internal/rolerun"
)

type logLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *logLines) Write(line []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, string(line))
	return len(line), nil
}

// acceptFailures gives the records of failed accepts, once the writer closed.
func (l *logLines) acceptFailures() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var found []string
	for _, line := range l.lines {
		if strings.Contains(line, `"front.accept_failed"`) {
			found = append(found, line)
		}
	}
	return found
}

// exhaustedListener fails its first failures accepts for want of descriptors,
// closes accepting at the next one, and then waits to be closed.
type exhaustedListener struct {
	net.Listener
	failures  int
	accepting chan struct{}
	closed    chan struct{}
	once      sync.Once
}

func (l *exhaustedListener) Accept() (net.Conn, error) {
	if l.failures > 0 {
		l.failures--
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept4", syscall.EMFILE)}
	}
	close(l.accepting)
	<-l.closed
	return nil, net.ErrClosed
}

func (l *exhaustedListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

func newExhaustedListener(t *testing.T, failures int) *exhaustedListener {
	t.Helper()
	listener, err := localListener()
	if err != nil {
		t.Fatal(err)
	}
	return &exhaustedListener{Listener: listener, failures: failures, accepting: make(chan struct{}), closed: make(chan struct{})}
}

// A Front that has no descriptor for a connection goes on accepting, and its
// failures are recorded once, not once each.
func TestFrontOutOfDescriptorsStaysUp(t *testing.T) {
	lines := &logLines{}
	writer := diaglog.New(diaglog.Config{Component: diag.ComponentManager, Sink: lines, Rates: diaglog.ManagerRates})
	runs, err := rolerun.New("boot", writer)
	if err != nil {
		t.Fatal(err)
	}
	listener := newExhaustedListener(t, 3)
	handle, err := StartFront(context.Background(), FrontConfig{
		Runner: runs, SandboxID: "sandbox", NetNSPath: "/proc/self/ns/net",
		Invoke: func(context.Context, string, string, string) (json.RawMessage, string, string) {
			return json.RawMessage(`{}`), "", ""
		},
		ListenPodHTTP: func(string, string, NetNSIdentity) (net.Listener, error) { return listener, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-listener.accepting:
	case <-time.After(5 * time.Second):
		t.Fatal("the Front did not go on accepting")
	}
	if err := runs.Live(handle.Identity()); err != nil {
		t.Fatalf("the Front is not live: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := handle.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	writer.Close(5 * time.Second)
	records := lines.acceptFailures()
	if len(records) != 1 {
		t.Fatalf("%d records of the failed accepts, want 1: %q", len(records), records)
	}
	for _, part := range []string{`"sandbox":"sandbox"`, `"errno":"EMFILE"`, `"class":"resource_exhausted"`, `"count":1`} {
		if !strings.Contains(records[0], part) {
			t.Errorf("record lacks %s: %s", part, records[0])
		}
	}
}

// The record after the interval counts the failures the interval kept back.
func TestFrontAcceptFailuresCountedBetweenRecords(t *testing.T) {
	lines := &logLines{}
	writer := diaglog.New(diaglog.Config{Component: diag.ComponentManager, Sink: lines, Rates: diaglog.ManagerRates})
	runs, err := rolerun.New("boot", writer)
	if err != nil {
		t.Fatal(err)
	}
	exhausted := newExhaustedListener(t, 4)
	defer exhausted.Close()
	listener := &reportingListener{Listener: exhausted, runs: runs, identity: rolerun.Identity{Role: rolerun.RoleFront, SubjectID: "sandbox"}, every: time.Hour}
	for range 3 {
		_, _ = listener.Accept()
	}
	listener.last = listener.last.Add(-2 * time.Hour)
	_, _ = listener.Accept()
	writer.Close(5 * time.Second)
	records := lines.acceptFailures()
	if len(records) != 2 || !strings.Contains(records[0], `"count":1`) || !strings.Contains(records[1], `"count":3`) {
		t.Fatalf("records %q, want counts 1 and 3", records)
	}
}
