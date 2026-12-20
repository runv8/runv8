package manager

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/rolerun"
)

// lostFrontPool is a Host pool that holds no group.
type lostFrontPool struct{ HostPool }

func (lostFrontPool) GroupHostHeld(string) bool { return false }

type lostFrontLease struct{ done chan struct{} }

func (l lostFrontLease) Done() <-chan struct{} { return l.done }

const lostFrontExit = int32(137)

// frontRun starts a Front run of sandbox. A Front that ends on its own has
// returned when this does.
func frontRun(t *testing.T, runs *rolerun.Runner, sandbox string, endsOnItsOwn bool) rolerun.Identity {
	t.Helper()
	fail := make(chan struct{})
	handle, err := runs.Launch(context.Background(), rolerun.RoleFront, sandbox, func(ctx context.Context, _ rolerun.Identity, ready func()) error {
		ready()
		select {
		case <-fail:
			return errors.New("HTTP accepting ended")
		case <-ctx.Done():
			return nil
		}
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := handle.WaitReady(context.Background()); err != nil {
		t.Fatal(err)
	}
	if endsOnItsOwn {
		close(fail)
		select {
		case <-handle.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("the Front did not end")
		}
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = handle.Stop(ctx)
	})
	return handle.Identity()
}

type lostFrontEnv struct {
	m     *Manager
	runs  *rolerun.Runner
	front rolerun.Identity
	infra *taskRecord
}

func lostFrontKey(task string, sequence uint64) hostproto.TaskKey {
	return hostproto.TaskKey{TaskID: task, Generation: hostproto.Generation{BootID: "boot", OwnerSession: "session", CreateSequence: sequence}}
}

// newLostFrontEnv has a sandbox "sb" with its infra task, running on a Front
// whose run ended on its own, and in the same group another sandbox "other"
// with an infra task on a live Front.
func newLostFrontEnv(t *testing.T, frontEnded bool) *lostFrontEnv {
	t.Helper()
	runs, err := rolerun.New("boot", nil)
	if err != nil {
		t.Fatal(err)
	}
	m := retainedTestManager()
	m.deps = Dependencies{Runs: runs, Hosts: lostFrontPool{}}
	m.bootID = "boot"
	m.owners = make(map[string]*ownerCapability)
	env := &lostFrontEnv{m: m, runs: runs, front: frontRun(t, runs, "sb", frontEnded)}
	env.infra = &taskRecord{Key: lostFrontKey("infra", 1), SandboxID: "sb", Group: "g", Kind: TaskInfra, State: StateRunning,
		Front: env.front, createClosed: true}
	m.tasks[env.infra.Key] = env.infra
	otherFront := frontRun(t, runs, "other", false)
	other := &taskRecord{Key: lostFrontKey("other-infra", 2), SandboxID: "other", Group: "g", Kind: TaskInfra, State: StateRunning,
		Front: otherFront, createClosed: true}
	m.tasks[other.Key] = other
	return env
}

func (e *lostFrontEnv) addApp(sandbox string, sequence uint64, confirmed bool) *taskRecord {
	app := &taskRecord{Key: lostFrontKey("app", sequence), SandboxID: sandbox, Group: "g", Kind: TaskApp, State: StateRunning,
		Front: e.front}
	if confirmed {
		e.m.markTerminalLocked(app, lostFrontExit, "ended")
	}
	e.m.tasks[app.Key] = app
	return app
}

func (e *lostFrontEnv) exit(task *taskRecord) *int32 {
	if !taskExitConfirmed(task) {
		return nil
	}
	code := task.Exit.Code
	return &code
}

// A sandbox's Front that ended on its own ends the sandbox's infra task, once
// every app of the sandbox has its exit: with the exit of a killed task (137),
// with no other sandbox's task touched.
func TestOnFrontFailureSettlesInfraTask(t *testing.T) {
	zero := int32(0)
	killed := lostFrontExit
	for _, test := range []struct {
		name       string
		frontEnded bool
		edit       func(e *lostFrontEnv)
		report     func(e *lostFrontEnv) rolerun.Identity // the Front reported lost
		then       func(e *lostFrontEnv)                  // an event after the report
		want       *int32                                 // the infra task's exit; nil: none confirmed
		wantState  State
	}{
		{name: "no app: the infra task ends", frontEnded: true, want: &killed, wantState: StateStopped},
		{name: "an app with its exit: the infra task ends", frontEnded: true,
			edit: func(e *lostFrontEnv) { e.addApp("sb", 3, true) }, want: &killed, wantState: StateStopped},
		{name: "an app without its exit: the infra task waits", frontEnded: true,
			edit: func(e *lostFrontEnv) { e.addApp("sb", 3, false) }, want: nil, wantState: StateRunning},
		{name: "the app's exit comes: the infra task ends", frontEnded: true,
			edit: func(e *lostFrontEnv) { e.addApp("sb", 3, false) },
			then: func(e *lostFrontEnv) {
				app := e.m.tasks[lostFrontKey("app", 3)]
				e.m.markTerminalLocked(app, lostFrontExit, "ended")
				e.m.taskChangedLocked(app)
			}, want: &killed, wantState: StateStopped},
		{name: "another sandbox's app without its exit does not hold it", frontEnded: true,
			edit: func(e *lostFrontEnv) { e.addApp("other", 3, false) }, want: &killed, wantState: StateStopped},
		{name: "the Front's run has not ended: nothing ends", frontEnded: false, want: nil, wantState: StateRunning},
		{name: "another Front of the sandbox is reported: nothing ends", frontEnded: true,
			report: func(e *lostFrontEnv) rolerun.Identity {
				other := e.front
				other.RunID = "00000000000000000000000000000001"
				return other
			}, want: nil, wantState: StateRunning},
		{name: "an exit was confirmed before (a Stop): it stands", frontEnded: true,
			edit: func(e *lostFrontEnv) { e.m.markTerminalLocked(e.infra, 0, "front exited") }, want: &zero, wantState: StateStopped},
		{name: "an aborted Create: left to its own cleanup", frontEnded: true,
			edit: func(e *lostFrontEnv) { e.infra.Aborted = true }, want: nil, wantState: StateRunning},
		{name: "the Create has not published", frontEnded: true,
			edit: func(e *lostFrontEnv) { e.infra.createClosed = false }, want: nil, wantState: StateRunning},
		{name: "the Front's Ensure is pending", frontEnded: true,
			edit: func(e *lostFrontEnv) { e.infra.frontEnsurePending = true }, want: nil, wantState: StateRunning},
		{name: "finalized", frontEnded: true,
			edit: func(e *lostFrontEnv) { e.infra.Finalized = true }, want: nil, wantState: StateRunning},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newLostFrontEnv(t, test.frontEnded)
			if test.edit != nil {
				test.edit(e)
			}
			reported := e.front
			if test.report != nil {
				reported = test.report(e)
			}
			if err := e.m.OnFrontFailure(context.Background(), reported); err != nil {
				t.Fatal(err)
			}
			if test.then != nil {
				e.m.mu.Lock()
				test.then(e)
				e.m.mu.Unlock()
			}
			got := e.exit(e.infra)
			switch {
			case (got == nil) != (test.want == nil), got != nil && *got != *test.want:
				t.Fatalf("infra exit = %v, want %v", got, test.want)
			case e.infra.State != test.wantState:
				t.Fatalf("infra state = %s, want %s", e.infra.State, test.wantState)
			}
			if got != nil && *got == lostFrontExit && e.infra.Exit.Message != "front exited unexpectedly" {
				t.Fatalf("exit message = %q", e.infra.Exit.Message)
			}
			// The scope is this sandbox: the other sandbox's infra task is untouched.
			if other := e.m.tasks[lostFrontKey("other-infra", 2)]; taskExitConfirmed(other) || other.State != StateRunning {
				t.Fatalf("another sandbox's infra task ended: %+v", other.Exit)
			}
			// No group is closed: another sandbox's Create in the group is not refused.
			if len(e.m.diagFenced) != 0 || e.m.groupClosed["g"] {
				t.Fatalf("the group was closed: fenced=%v closed=%v", e.m.diagFenced, e.m.groupClosed)
			}
		})
	}
}
