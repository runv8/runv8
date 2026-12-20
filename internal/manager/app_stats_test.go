package manager

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/logbuf"
)

// statsBackend is a Host backend that answers a Stats call the way its test
// says, on a goroutine of its own as the real client does.
type statsBackend struct {
	gate  hostpool.CallGate
	calls atomic.Int32
	// reply is the result of a call, after delay; nil does not answer until
	// the call's context ends.
	reply func(ctx context.Context) hostpool.CallResult
	delay time.Duration
}

func (b *statsBackend) Events() <-chan hostproto.Event                    { return nil }
func (b *statsBackend) Logs() *logbuf.Buffer[hostproto.TaskKey]           { return nil }
func (b *statsBackend) SetLogAdmit(func(hostproto.TaskKey) (bool, error)) {}
func (b *statsBackend) CallBuilt(context.Context, *hostproto.BuiltRequest, hostpool.CallApplier) {
}
func (b *statsBackend) Close() error                      { return nil }
func (b *statsBackend) WorkerCount() uint16               { return 1 }
func (b *statsBackend) TransportFailure() <-chan struct{} { return nil }
func (b *statsBackend) CallGate() *hostpool.CallGate      { return &b.gate }

func (b *statsBackend) Call(ctx context.Context, key hostproto.TaskKey, method hostproto.Method, payload any, apply hostpool.CallApplier) {
	b.calls.Add(1)
	go func() {
		if b.reply == nil {
			<-ctx.Done()
			apply(hostpool.CallResult{Outcome: hostpool.CallNotWritten, Cause: ctx.Err()})
			return
		}
		select {
		case <-time.After(b.delay):
		case <-ctx.Done():
			apply(hostpool.CallResult{Outcome: hostpool.CallNotWritten, Cause: ctx.Err()})
			return
		}
		apply(b.reply(ctx))
	}()
}

var _ hostpool.Backend = (*statsBackend)(nil)

func statsAnswer(t *testing.T, result hostproto.StatsResult) hostpool.CallResult {
	t.Helper()
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	return hostpool.CallResult{Outcome: hostpool.CallAnswered, Response: hostproto.Response{Version: hostproto.ProtocolVersion, RequestID: "r", Result: raw}}
}

func statsError(code string) hostpool.CallResult {
	return hostpool.CallResult{Outcome: hostpool.CallAnswered, Response: hostproto.Response{Version: hostproto.ProtocolVersion, RequestID: "r", Error: &hostproto.RemoteError{Code: code}}}
}

type statsFixture struct {
	m       *Manager
	ctx     context.Context
	task    *taskRecord
	life    *hostLife
	backend *statsBackend
}

// statsManager is a Manager with one owner and one running app task, whose
// Host life is live and whose Host the test's backend stands for.
func statsManager(t *testing.T) *statsFixture {
	t.Helper()
	m := retainedTestManager()
	m.owners = make(map[string]*ownerCapability)
	m.hostLives = make(map[string]*hostLife)
	lease := make(chan struct{})
	t.Cleanup(func() { close(lease) })
	capability := &ownerCapability{manager: m, session: "session", bootID: "boot", sandbox: "sb", lease: stubLease(lease)}
	m.owners["session"] = capability
	host := retainedHost(1, true)
	backend := &statsBackend{}
	life := &hostLife{key: hostSpawnKey(host.SpawnID), identity: host, backend: backend, state: hostLive}
	m.hostLives[life.key] = life
	key := retainedKey("app", 1)
	task := &taskRecord{
		Key: key, SandboxID: "sb", Kind: TaskApp, Host: host, backend: backend,
		startClosed: true, settle: settleLive, State: StateRunning,
	}
	m.tasks[key] = task
	return &statsFixture{m: m, ctx: ContextWithOwner(context.Background(), Owner{Session: "session", BootID: "boot", SandboxID: "sb", cap: capability}), task: task, life: life, backend: backend}
}

type stubLease chan struct{}

func (l stubLease) Done() <-chan struct{} { return l }

// Stats is only an observation: whatever the state or the Host answers, it
// returns the call it took (callsOut) and leaves the task, the Host life and
// the settlement as they were.
func TestAppStats(t *testing.T) {
	measured := hostproto.StatsResult{HeapUsedBytes: 5 << 20, HeapLimitBytes: 64 << 20, ExternalBytes: 1 << 20, CPUNS: 7e6}
	for _, test := range []struct {
		name      string
		arrange   func(f *statsFixture)
		key       func(f *statsFixture) hostproto.TaskKey
		callerCtx func(f *statsFixture) (context.Context, context.CancelFunc)
		want      error
		wantStats api.AppStats
		wantCalls int32 // calls the Host was asked
	}{
		{name: "the Host answers its numbers", arrange: func(f *statsFixture) {
			f.backend.reply = func(context.Context) hostpool.CallResult { return statsAnswer(t, measured) }
		}, wantStats: api.AppStats{HeapUsedBytes: 5 << 20, HeapLimitBytes: 64 << 20, ExternalBytes: 1 << 20, CPUNS: 7e6}, wantCalls: 1},
		{name: "unknown task", key: func(f *statsFixture) hostproto.TaskKey { return retainedKey("other", 1) }, want: ErrUnknownTask},
		{name: "another owner's task", arrange: func(f *statsFixture) { f.task.SandboxID = "other" }, want: ErrInvalidOwner},
		{name: "an infra task", arrange: func(f *statsFixture) { f.task.Kind = TaskInfra }, want: ErrFailedPrecondition},
		{name: "its Start has not published", arrange: func(f *statsFixture) { f.task.startClosed = false }, want: ErrFailedPrecondition},
		{name: "its Start failed", arrange: func(f *statsFixture) { f.task.startErr = errors.New("start failed") }, want: ErrFailedPrecondition},
		{name: "its end has begun", arrange: func(f *statsFixture) { f.task.settle = settleEnding }, want: ErrFailedPrecondition},
		{name: "its end is written and answered", arrange: func(f *statsFixture) { f.task.settle = settleEnded }, want: ErrFailedPrecondition},
		{name: "settled", arrange: func(f *statsFixture) { f.task.settle = settleSettled }, want: ErrFailedPrecondition},
		{name: "finalized", arrange: func(f *statsFixture) { f.task.Finalized = true }, want: ErrTaskFinalized},
		{name: "no Host life", arrange: func(f *statsFixture) { delete(f.m.hostLives, f.life.key) }, want: ErrHostStatsUnavailable},
		{name: "the Host's end has begun", arrange: func(f *statsFixture) { f.life.state = hostEnding }, want: ErrHostStatsUnavailable},
		{name: "the Host is gone", arrange: func(f *statsFixture) { f.life.state = hostGone }, want: ErrHostStatsUnavailable},
		{name: "the Host's exit is proven", arrange: func(f *statsFixture) { f.life.step = hostStepExitProven }, want: ErrHostStatsUnavailable},
		{name: "no backend", arrange: func(f *statsFixture) { f.task.backend = nil }, want: ErrHostStatsUnavailable},
		{name: "the gate refuses the call", arrange: func(f *statsFixture) {
			f.backend.reply = func(context.Context) hostpool.CallResult {
				return hostpool.CallResult{Outcome: hostpool.CallNotWritten, Cause: hostpool.ErrHostRefused}
			}
		}, want: ErrHostStatsUnavailable, wantCalls: 1},
		{name: "the stream fails under the call", arrange: func(f *statsFixture) {
			f.backend.reply = func(context.Context) hostpool.CallResult {
				return hostpool.CallResult{Outcome: hostpool.CallStreamFailed, Cause: hostpool.ErrConnectionLost}
			}
		}, want: ErrHostStatsUnavailable, wantCalls: 1},
		{name: "the client is closed under the call", arrange: func(f *statsFixture) {
			f.backend.reply = func(context.Context) hostpool.CallResult {
				return hostpool.CallResult{Outcome: hostpool.CallClosed, Cause: hostpool.ErrConnectionClosed}
			}
		}, want: ErrHostStatsUnavailable, wantCalls: 1},
		{name: "the Host answers stats_unavailable", arrange: func(f *statsFixture) {
			f.backend.reply = func(context.Context) hostpool.CallResult { return statsError("stats_unavailable") }
		}, want: ErrHostStatsUnavailable, wantCalls: 1},
		// The Host's Stats never answers worker_busy; the answer is still one a
		// Host may give to any method.
		{name: "the Host answers worker_busy", arrange: func(f *statsFixture) {
			f.backend.reply = func(context.Context) hostpool.CallResult { return statsError("worker_busy") }
		}, want: api.ErrHostStatsBusy, wantCalls: 1},
		{name: "the Host is past its own budget", arrange: func(f *statsFixture) {
			f.backend.reply = func(context.Context) hostpool.CallResult { return statsError("deadline_exceeded") }
		}, want: ErrStatsBudgetExceeded, wantCalls: 1},
		{name: "the Host does not know the task", arrange: func(f *statsFixture) {
			f.backend.reply = func(context.Context) hostpool.CallResult { return statsError("unknown_task") }
		}, want: ErrHostStatsUnavailable, wantCalls: 1},
		{name: "the Host's answer is not a Stats result", arrange: func(f *statsFixture) {
			f.backend.reply = func(context.Context) hostpool.CallResult {
				return hostpool.CallResult{Outcome: hostpool.CallAnswered, Response: hostproto.Response{Version: hostproto.ProtocolVersion, RequestID: "r", Result: json.RawMessage(`{"prepared":true}`)}}
			}
		}, want: ErrHostStatsUnavailable, wantCalls: 1},
		{name: "the Host answers after the budget", arrange: func(f *statsFixture) {
			f.backend.delay = statsObservationBudget + 200*time.Millisecond
			f.backend.reply = func(context.Context) hostpool.CallResult { return statsAnswer(t, measured) }
		}, want: ErrStatsBudgetExceeded, wantCalls: 1},
		// The answer is read at the moment the budget ends: both the answer and
		// the end are ready, and either way the end is the result.
		{name: "the answer arrives as the budget ends", arrange: func(f *statsFixture) {
			f.backend.reply = func(ctx context.Context) hostpool.CallResult {
				<-ctx.Done()
				return statsAnswer(t, measured)
			}
		}, want: ErrStatsBudgetExceeded, wantCalls: 1},
		{name: "the caller ends first", arrange: func(f *statsFixture) {
			f.backend.delay = time.Second
			f.backend.reply = func(context.Context) hostpool.CallResult { return statsAnswer(t, measured) }
		}, callerCtx: func(f *statsFixture) (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(f.ctx)
			time.AfterFunc(20*time.Millisecond, cancel)
			return ctx, cancel
		}, want: context.Canceled, wantCalls: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := statsManager(t)
			if test.arrange != nil {
				test.arrange(f)
			}
			key := f.task.Key
			if test.key != nil {
				key = test.key(f)
			}
			ctx, cancel := f.ctx, context.CancelFunc(func() {})
			if test.callerCtx != nil {
				ctx, cancel = test.callerCtx(f)
			}
			defer cancel()
			before := *f.task
			lifeBefore := *f.life

			got, err := f.m.Stats(ctx, key)
			if !errors.Is(err, test.want) || test.want == nil && err != nil {
				t.Fatalf("Stats error = %v, want %v", err, test.want)
			}
			if test.want == nil && got != test.wantStats {
				t.Fatalf("Stats = %+v, want %+v", got, test.wantStats)
			}
			if test.want != nil && got != (api.AppStats{}) {
				t.Fatalf("Stats returned %+v with %v", got, err)
			}
			if calls := f.backend.calls.Load(); calls != test.wantCalls {
				t.Fatalf("the Host was asked %d times, want %d", calls, test.wantCalls)
			}
			// The call, answered or not, is returned to the Host's record; the
			// applier of a call the caller stopped waiting for runs later.
			deadline := time.Now().Add(2 * time.Second)
			for {
				f.m.mu.Lock()
				out := f.life.callsOut
				f.m.mu.Unlock()
				if out == 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("callsOut = %d after the call", out)
				}
				time.Sleep(time.Millisecond)
			}
			f.m.mu.Lock()
			defer f.m.mu.Unlock()
			if f.task.settle != before.settle || f.task.State != before.State || f.task.end.out != before.end.out || f.task.Finalized != before.Finalized {
				t.Fatalf("the task changed: %+v", f.task)
			}
			if f.life.state != lifeBefore.state || f.life.reason != lifeBefore.reason || f.life.step != lifeBefore.step {
				t.Fatalf("the Host life changed: %+v", f.life)
			}
		})
	}
}

// A Stats that takes the Manager's lock only by try-lock gives up at its
// budget when the lock is held, instead of waiting behind it.
func TestAppStatsGivesUpOnBusyManager(t *testing.T) {
	f := statsManager(t)
	var held sync.WaitGroup
	held.Add(1)
	f.m.mu.Lock()
	go func() {
		defer held.Done()
		time.Sleep(statsObservationBudget + 300*time.Millisecond)
		f.m.mu.Unlock()
	}()
	start := time.Now()
	_, err := f.m.Stats(f.ctx, f.task.Key)
	if !errors.Is(err, ErrStatsBudgetExceeded) {
		t.Fatalf("Stats error = %v, want %v", err, ErrStatsBudgetExceeded)
	}
	if took := time.Since(start); took > statsObservationBudget+150*time.Millisecond {
		t.Fatalf("Stats waited %v for the lock", took)
	}
	held.Wait()
	if calls := f.backend.calls.Load(); calls != 0 {
		t.Fatalf("the Host was asked %d times with the Manager busy", calls)
	}
}

// An answer and the end of the budget (or of the caller) can both be ready
// when Stats chooses between them; the end is the result whichever it picks.
func TestAppStatsOutcomePrefersTheEnd(t *testing.T) {
	answer := statsAnswer(t, hostproto.StatsResult{HeapUsedBytes: 1, HeapLimitBytes: 2, ExternalBytes: 3, CPUNS: 4})
	expired, expire := context.WithTimeout(context.Background(), time.Nanosecond)
	defer expire()
	<-expired.Done()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	live := context.Background()

	for _, test := range []struct {
		name          string
		caller, stats context.Context
		result        hostpool.CallResult
		want          error
	}{
		{name: "the answer, nothing ended", caller: live, stats: live, result: answer},
		{name: "the answer, the budget ended", caller: live, stats: expired, result: answer, want: ErrStatsBudgetExceeded},
		{name: "the answer, the caller ended", caller: canceled, stats: live, result: answer, want: context.Canceled},
		{name: "the answer, the caller's own deadline ended", caller: expired, stats: live, result: answer, want: ErrStatsBudgetExceeded},
		{name: "a refusal, the budget ended", caller: live, stats: expired, result: statsError("stats_unavailable"), want: ErrStatsBudgetExceeded},
		{name: "a withdrawn call, the caller ended", caller: canceled, stats: live, result: hostpool.CallResult{Outcome: hostpool.CallNotWritten, Cause: context.Canceled}, want: context.Canceled},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := statsOutcome(test.caller, test.stats, test.result)
			if !errors.Is(err, test.want) || test.want == nil && err != nil {
				t.Fatalf("statsOutcome error = %v, want %v", err, test.want)
			}
			if test.want != nil && got != (api.AppStats{}) {
				t.Fatalf("statsOutcome returned %+v with %v", got, err)
			}
			if test.want == nil && got.CPUNS != 4 {
				t.Fatalf("statsOutcome = %+v", got)
			}
		})
	}
}
