package manager

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/diaglog"
	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/supervisor"
)

// diagLines is a diag sink that hands each written record to the test.
type diagLines chan string

func (c diagLines) Write(p []byte) (int, error) {
	c <- string(p)
	return len(p), nil
}

func (c diagLines) next(t *testing.T) string {
	t.Helper()
	select {
	case line := <-c:
		return line
	case <-time.After(5 * time.Second):
		t.Fatal("no diagnostic record was written")
		return ""
	}
}

func diagLinesManager(t *testing.T) (*Manager, diagLines) {
	lines := make(diagLines, diaglog.QueueCap)
	w := diaglog.New(diaglog.Config{Component: diag.ComponentManager, Sink: lines, Rates: diaglog.ManagerRates})
	t.Cleanup(func() { w.Close(diaglog.CloseBound) })
	return &Manager{cfg: Config{Diag: w}}, lines
}

// A doubt of another reason about the same subject gets its own line, once;
// the group keeps the first reason.
func TestFenceSetOncePerSubjectAndReason(t *testing.T) {
	m, lines := diagLinesManager(t)
	// setGroupClosedLocked and abandonHostStartupLocked need no other state for
	// a group with no Host start.
	subject := groupDoubtSubject{sandbox: "sandbox"}
	m.mu.Lock()
	for _, reason := range []string{"create_failed", "create_failed", "host_lost", "host_lost", "create_failed"} {
		m.fenceGroupLocked("group", reason, closeScopeSandbox, subject)
	}
	// A last subject marks the end of what the calls above wrote.
	m.fenceGroupLocked("group", "host_lost", closeScopeSandbox, groupDoubtSubject{sandbox: "last"})
	first, listed := m.diagFenced["group"], m.groupScopeListLocked("group")
	m.mu.Unlock()
	for _, want := range []string{`"reason":"create_failed"`, `"reason":"host_lost"`, `"sandbox":"last"`} {
		if line := lines.next(t); !strings.Contains(line, want) {
			t.Fatalf("record %s, want %s", line, want)
		}
	}
	if first != "create_failed" {
		t.Errorf("the group's reason became %q", first)
	}
	if want := "sandbox:last(host_lost),sandbox:sandbox(create_failed),sandbox:sandbox(host_lost)"; listed != want {
		t.Errorf("doubted subjects %q, want %q", listed, want)
	}
}

// transportBackend is a Host backend of which only the transport's state is
// read.
type transportBackend struct {
	hostpool.Backend
	failed chan struct{}
}

func (b transportBackend) TransportFailure() <-chan struct{} { return b.failed }

// task.end_failed says retry only when the same call is asked again.
func TestTaskEndFailedSaysWhetherTheCallIsAskedAgain(t *testing.T) {
	busy := hostpool.CallResult{Outcome: hostpool.CallAnswered,
		Response: hostproto.Response{Error: &hostproto.RemoteError{Code: "worker_busy"}}}
	notWritten := hostpool.CallResult{Outcome: hostpool.CallNotWritten}
	for _, test := range []struct {
		name            string
		method          hostproto.Method
		settle          taskSettle
		result          hostpool.CallResult
		receipt         bool
		want            taskEndWant // above the End's kill: a higher mode
		hostEnding      bool
		transportFailed bool
		next            string
	}{
		{name: "Prepare not written", method: hostproto.MethodPrepare, settle: settlePreparing, result: notWritten, next: diag.NextNone},
		{name: "End busy, ending", method: hostproto.MethodEnd, settle: settleEnding, result: busy, next: diag.NextRetry},
		{name: "End busy, ended", method: hostproto.MethodEnd, settle: settleEnded, result: busy, receipt: true, next: diag.NextNone},
		{name: "End busy, receipt held", method: hostproto.MethodEnd, settle: settleEnding, result: busy, receipt: true, next: diag.NextNone},
		{name: "End busy, Host ending", method: hostproto.MethodEnd, settle: settleEnding, result: busy, hostEnding: true, next: diag.NextNone},
		{name: "term busy, kill wanted", method: hostproto.MethodEnd, settle: settleEnding, result: busy, want: endKill, next: diag.NextRetry},
		{name: "End not written", method: hostproto.MethodEnd, settle: settleEnding, result: notWritten, next: diag.NextRetry},
		{name: "End not written, transport failed", method: hostproto.MethodEnd, settle: settleEnding, result: notWritten,
			transportFailed: true, next: diag.NextNone},
		{name: "Forget not written", method: hostproto.MethodForget, settle: settleEnded, result: notWritten, receipt: true, next: diag.NextRetry},
		{name: "Forget not written, Host ending", method: hostproto.MethodForget, settle: settleEnded, result: notWritten,
			receipt: true, hostEnding: true, next: diag.NextNone},
		{name: "End's stream failed", method: hostproto.MethodEnd, settle: settleEnding,
			result: hostpool.CallResult{Outcome: hostpool.CallStreamFailed}, next: diag.NextNone},
		{name: "End answered an impossible code", method: hostproto.MethodEnd, settle: settleEnding,
			result: hostpool.CallResult{Outcome: hostpool.CallAnswered,
				Response: hostproto.Response{Error: &hostproto.RemoteError{Code: "internal_error"}}}, next: diag.NextNone},
	} {
		t.Run(test.name, func(t *testing.T) {
			m, lines := diagLinesManager(t)
			// An ended lifetime keeps the list from writing calls or arming
			// timers, and a closed worker gate from starting a Host's end: only
			// what the applier decides is read.
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			m.lifecycleCtx, m.workerGateClosed = ctx, true
			identity := supervisor.ProcessIdentity{SpawnID: "spawn"}
			life := &hostLife{key: hostSpawnKey(identity.SpawnID), identity: identity, state: hostLive,
				groups: make(map[string]bool), doubted: make(chan struct{})}
			if test.hostEnding {
				life.state = hostEnding
			}
			m.hostLives = map[string]*hostLife{life.key: life}
			backend := transportBackend{failed: make(chan struct{})}
			if test.transportFailed {
				close(backend.failed)
			}
			task := &taskRecord{Key: lostFrontKey("app", 1), Kind: TaskApp, Group: "g", Host: identity,
				backend: backend, settle: test.settle}
			task.end.out = test.method
			if test.method == hostproto.MethodEnd {
				task.end.outMode, task.end.want = endKill, endKill
				if test.want != endNone {
					task.end.outMode, task.end.want = endTerm, test.want
				}
			}
			if test.receipt {
				task.end.receipt = &hostproto.DestroyAck{}
			}
			m.tasks = map[hostproto.TaskKey]*taskRecord{task.Key: task}

			m.applyTaskCall(task, life, test.method, test.result)

			// A Host doubt raised here writes its own record too.
			line := lines.next(t)
			for !strings.Contains(line, diag.EventTaskEndFailed) {
				line = lines.next(t)
			}
			if !strings.Contains(line, `"next":"`+test.next+`"`) {
				t.Errorf("record %s, want next %q", line, test.next)
			}
		})
	}
}
