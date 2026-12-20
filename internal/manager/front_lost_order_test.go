package manager

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/podcgroup"
	"github.com/runv8/runv8/internal/rolerun"
)

// lostFrontSandboxes is the Front registry of a test: Ensure runs its hook
// and gives the Front it was made with; Release only counts.
type lostFrontSandboxes struct {
	SandboxResolver
	front    rolerun.Identity
	onEnsure func()
	released int
}

func (s *lostFrontSandboxes) Ensure(context.Context, string, *podcgroup.Target) (FrontIdentity, error) {
	if s.onEnsure != nil {
		s.onEnsure()
	}
	return s.front, nil
}

func (s *lostFrontSandboxes) Release(context.Context, string) error {
	s.released++
	return nil
}

func lostFrontOwner(e *lostFrontEnv) (*ownerCapability, context.Context) {
	owner := &ownerCapability{manager: e.m, session: "session", bootID: "boot", sandbox: "sb", lease: lostFrontLease{done: make(chan struct{})}}
	e.m.owners["session"] = owner
	e.m.ownerRows["session"] = &ownerRow{Session: "session"}
	return owner, context.WithValue(context.Background(), ownerContextKey{}, owner)
}

// The Front's run ends after Ensure returned it and before the infra task is
// committed: the loss is recorded with no task bound to the Front. The commit
// settles the task.
func TestInfraCommitAfterFrontLoss(t *testing.T) {
	for _, test := range []struct {
		name       string
		lostBefore bool // the loss is recorded between Ensure and the commit
		wantExit   *int32
	}{
		{"the Front ended before the commit", true, func() *int32 { c := lostFrontExit; return &c }()},
		{"the Front runs at the commit", false, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newLostFrontEnv(t, test.lostBefore)
			// The infra task is an open Create: no Front is bound to it yet.
			e.infra.Front, e.infra.createClosed, e.infra.State = rolerun.Identity{}, false, StateCreated
			e.infra.createDone = make(chan struct{})
			sandboxes := &lostFrontSandboxes{front: e.front}
			e.m.deps.Sandboxes = sandboxes
			owner, ctx := lostFrontOwner(e)
			sandboxes.onEnsure = func() {
				if test.lostBefore {
					if err := e.m.OnFrontFailure(context.Background(), e.front); err != nil {
						t.Error(err)
					}
				}
			}
			call := &createCall{m: e.m, ctx: ctx, owner: owner, task: e.infra, createCtx: ctx}
			if _, err := call.placeInfra(); err != nil {
				t.Fatalf("placeInfra: %v", err)
			}
			got := e.exit(e.infra)
			if (got == nil) != (test.wantExit == nil) || got != nil && *got != *test.wantExit {
				t.Fatalf("infra exit = %v, want %v", got, test.wantExit)
			}
			if test.wantExit != nil && e.infra.State != StateStopped {
				t.Fatalf("infra state = %s, want %s", e.infra.State, StateStopped)
			}
			if test.wantExit == nil && e.infra.State != StateCreated {
				t.Fatalf("infra state = %s, want %s", e.infra.State, StateCreated)
			}
		})
	}
}

// The infra task's Shutdown (FinalizeTask) comes before an app's finalization:
// it is refused and leaves the task as it is, and the sandbox's deletion
// worker (finishRequestedTasks) leaves it to be picked up, then finalizes it
// and releases the Front once the app is gone.
func TestInfraShutdownBeforeAppFinalize(t *testing.T) {
	e := newLostFrontEnv(t, true)
	sandboxes := &lostFrontSandboxes{front: e.front}
	e.m.deps.Sandboxes = sandboxes
	_, ctx := lostFrontOwner(e)
	app := e.addApp("sb", 3, false)
	if err := e.m.OnFrontFailure(context.Background(), e.front); err != nil {
		t.Fatal(err)
	}
	// The app's exit comes (the Front is lost: killed); the app is not finalized yet.
	e.m.mu.Lock()
	e.m.markTerminalLocked(app, lostFrontExit, "ended")
	e.m.taskChangedLocked(app)
	e.m.mu.Unlock()
	if got := e.exit(e.infra); got == nil || *got != lostFrontExit {
		t.Fatalf("infra exit = %v, want %d", got, lostFrontExit)
	}

	// The deletion worker's view: the infra task has a delete request.
	file := api.BundleFileIdentity{Device: 1, Inode: 2}
	identity := api.BundleIdentity{Directory: file, Config: file, ConfigSHA256: strings.Repeat("a", 64)}
	e.infra.BundleIdentity, e.infra.SandboxIncarnation = &identity, 1
	e.infra.BundleDir, e.infra.AnnotationFamily = "/bundles/infra", "containerd"
	app.SandboxIncarnation = 1
	e.m.sandboxLifetimes["sb"] = &sandboxLifetime{row: sandboxRow{SandboxID: "sb", Incarnation: 1, AnnotationFamily: "containerd", OwnerSession: "session"}, changed: make(chan struct{})}
	e.m.deleteRequests[e.infra.Key] = deleteRequestRow{SandboxID: "sb", SandboxIncarnation: 1, Key: e.infra.Key, BundleIdentity: identity, Source: deleteSourceTaskService}
	lifetime := e.m.sandboxLifetimes["sb"]

	if err := e.m.FinalizeTask(ctx, e.infra.Key); !errors.Is(err, ErrFailedPrecondition) {
		t.Fatalf("FinalizeTask(infra) with an app not finalized = %v, want %v", err, ErrFailedPrecondition)
	}
	complete, err := e.m.finishRequestedTasks(ctx, "sb", lifetime)
	if err != nil || complete {
		t.Fatalf("finishRequestedTasks with an app not finalized = %v, %v; want incomplete, no error", complete, err)
	}
	if e.infra.Finalized || e.infra.State != StateStopped || sandboxes.released != 0 {
		t.Fatalf("the infra task was touched: finalized=%v state=%s released=%d", e.infra.Finalized, e.infra.State, sandboxes.released)
	}

	// The app is finalized and gone: the worker picks the infra task up.
	e.m.mu.Lock()
	delete(e.m.tasks, app.Key)
	e.m.mu.Unlock()
	complete, err = e.m.finishRequestedTasks(ctx, "sb", lifetime)
	if err != nil || !complete {
		t.Fatalf("finishRequestedTasks after the app is gone = %v, %v; want complete", complete, err)
	}
	if !e.infra.Finalized || sandboxes.released != 1 {
		t.Fatalf("the infra task was not finalized by the worker: finalized=%v released=%d", e.infra.Finalized, sandboxes.released)
	}
}
