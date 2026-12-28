package manager

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/podcgroup"
	"github.com/runv8/runv8/internal/rolerun"
)

// runFronts is a resolver of one sandbox whose Front is a real run. An Ensure
// with hold set reports that it was entered and waits to be released.
type runFronts struct {
	SandboxResolver
	runs          *rolerun.Runner
	entered, hold chan struct{}

	// end, when set, keeps a stopped Front's run from returning until it is
	// closed. stops, when set, receives as each Stop is entered; with
	// waitsInStop, Stop then waits for the run, as the Registry's Stop does.
	end         chan struct{}
	stops       chan struct{}
	waitsInStop bool

	mu      sync.Mutex
	handle  *rolerun.Handle
	retired FrontIdentity
}

func (f *runFronts) Ensure(context.Context, string, *podcgroup.Target) (FrontIdentity, error) {
	if f.hold != nil {
		close(f.entered)
		<-f.hold
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	handle, err := f.runs.Start(context.Background(), rolerun.RoleFront, "sb", func(ctx context.Context, _ rolerun.Identity, ready func()) error {
		ready()
		<-ctx.Done()
		if f.end != nil {
			<-f.end
		}
		return nil
	})
	if err != nil {
		return FrontIdentity{}, err
	}
	f.handle = handle
	return handle.Identity(), nil
}

func (f *runFronts) Resolve(context.Context, string) (FrontIdentity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.handle.Identity(), nil
}

func (f *runFronts) Stop(ctx context.Context, _ string) error {
	if f.stops != nil {
		f.stops <- struct{}{}
	}
	if !f.waitsInStop {
		return nil
	}
	f.mu.Lock()
	identity := f.handle.Identity()
	f.mu.Unlock()
	_, err := f.runs.Stop(ctx, identity)
	return err
}

func (f *runFronts) Release(ctx context.Context, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, err := f.runs.Stop(ctx, f.handle.Identity()); err != nil {
		return err
	}
	f.retired = f.handle.Identity()
	return nil
}

func (f *runFronts) RetiredIdentity(string) (FrontIdentity, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.retired, f.retired != FrontIdentity{}
}

// infraEndpoint is a DirectOwner of the fixture's owner, and the request of
// its sandbox's infra task.
func infraEndpoint(t *testing.T) (*Manager, *DirectOwner, api.CreateRequest) {
	t.Helper()
	m, _, _ := createFixture(TaskInfra, "")
	owner := m.owners["sess"]
	owner.bootID = "boot"
	runs, err := rolerun.New("boot", nil)
	if err != nil {
		t.Fatal(err)
	}
	m.deps.Runs = runs
	m.deps.Sandboxes = &runFronts{runs: runs}
	m.deps.Hosts = noGroupHost{}
	m.deleteRequests = map[hostproto.TaskKey]deleteRequestRow{}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h := &DirectOwner{
		server: &IPCServer{manager: m}, ctx: ctx, cancel: cancel,
		work: make(chan struct{}, directWorkSlots), control: make(chan struct{}, directControlSlots),
		owner: &Owner{Session: "sess", BootID: "boot", SandboxID: "sb", cap: owner},
	}
	identity := api.BundleIdentity{
		Directory: api.BundleFileIdentity{Device: 1, Inode: 1},
		Config:    api.BundleFileIdentity{Device: 1, Inode: 2}, ConfigSHA256: strings.Repeat("a", 64),
	}
	return m, h, api.CreateRequest{
		OwnerSession: "sess", SandboxID: "sb", TaskID: "t1", CreateSequence: 1, TaskKind: api.TaskInfra,
		BundleDir: "/bundle", BundleIdentity: &identity, AnnotationFamily: "containerd",
	}
}

// AbortCreate of a committed infra Create answers OK and changes nothing: its
// caller did not take the result (it left after the commit, or could not
// publish the task's address), and the task is retired by the ordinary Delete
// and FinalizeTask.
func TestAbortCreateOfACommittedInfraCreateLeavesItsTaskToDelete(t *testing.T) {
	for _, lost := range []bool{true, false} {
		name := "answer delivered"
		if lost {
			name = "answer lost"
		}
		t.Run(name, func(t *testing.T) {
			m, h, request := infraEndpoint(t)
			caller, cancelCaller := context.WithCancel(context.Background())
			defer cancelCaller()
			// The Create's request is held after the Manager has returned, so
			// that the caller's end comes between the commit and the handover.
			committed, release := make(chan struct{}), make(chan struct{})
			if !lost {
				close(release)
			}
			result := make(chan directCallResult[api.Generation], 1)
			go func() {
				result <- directCall(h, caller, api.MethodCreate, func(ctx context.Context, owner ownerEndpoint) (api.Generation, error) {
					generation, err := h.server.ownerCreate(ctx, owner, request)
					close(committed)
					<-release
					return generation, err
				})
			}()
			<-committed
			if lost {
				cancelCaller()
			}
			created := <-result
			if lost {
				defer close(release)
				if !errors.Is(created.err, context.Canceled) {
					t.Fatalf("Create = %v, want the caller's cancellation", created.err)
				}
			} else if created.err != nil {
				t.Fatalf("Create = %v", created.err)
			}

			ctx := context.Background()
			if err := h.AbortCreate(ctx, "sess", 1, "t1"); err != nil {
				t.Fatalf("AbortCreate of the committed Create = %v", err)
			}
			m.mu.Lock()
			task := m.byOwnerSequence[ownerSequence{session: "sess", sequence: 1}]
			state, aborted, front := task.State, task.Aborted, task.Front
			m.mu.Unlock()
			if state != StateCreated || aborted {
				t.Fatalf("task after AbortCreate: state %v aborted %v, want it untouched", state, aborted)
			}
			if _, ended := m.deps.Runs.Ended(front); ended {
				t.Fatal("AbortCreate ended the Front")
			}

			key := api.TaskKey{TaskID: "t1", Generation: api.Generation{BootID: "boot", OwnerSession: "sess", CreateSequence: 1}}
			if err := h.Delete(ctx, key); err != nil {
				t.Fatalf("Delete = %v", err)
			}
			if _, ended := m.deps.Runs.Ended(front); !ended {
				t.Fatal("the Front still runs after Delete")
			}
			if err := h.FinalizeTask(ctx, key); err != nil {
				t.Fatalf("FinalizeTask = %v", err)
			}
		})
	}
}

// The other order: an AbortCreate that comes before the commit is not answered
// OK until the Create has failed and its Front is released.
func TestAbortCreateBeforeTheCommitWaitsForTheCreateToFail(t *testing.T) {
	m, h, request := infraEndpoint(t)
	fronts := m.deps.Sandboxes.(*runFronts)
	fronts.entered, fronts.hold = make(chan struct{}), make(chan struct{})
	ctx := context.Background()
	result := make(chan error, 1)
	go func() {
		_, err := h.Create(ctx, request)
		result <- err
	}()
	<-fronts.entered
	var remote api.RemoteError
	if err := h.AbortCreate(ctx, "sess", 1, "t1"); !errors.As(err, &remote) || remote.Code != api.CodeUnavailable {
		t.Fatalf("AbortCreate of the running Create = %v, want an unconfirmed cleanup", err)
	}
	close(fronts.hold)
	if err := <-result; err == nil {
		t.Fatal("the aborted Create succeeded")
	}
	if err := h.AbortCreate(ctx, "sess", 1, "t1"); err != nil {
		t.Fatalf("AbortCreate of the failed Create = %v", err)
	}
	front, retired := fronts.RetiredIdentity("sb")
	if !retired {
		t.Fatal("AbortCreate answered OK before the Front was released")
	}
	if _, ended := m.deps.Runs.Ended(front); !ended {
		t.Fatal("the Front still runs after AbortCreate answered OK")
	}
	m.mu.Lock()
	task := m.byOwnerSequence[ownerSequence{session: "sess", sequence: 1}]
	published, finalized := task != nil && createPublished(task), task == nil || task.Finalized
	m.mu.Unlock()
	if published || !finalized {
		t.Fatalf("aborted Create: published %v finalized %v", published, finalized)
	}
}

// heldStop is a created infra task of infraEndpoint whose Front's run, once
// stopped, returns only when end is called.
type heldStop struct {
	m      *Manager
	fronts *runFronts
	ctx    context.Context // of the task's owner
	key    hostproto.TaskKey
	end    func()
}

func newHeldStop(t *testing.T, waitsInStop bool) heldStop {
	t.Helper()
	m, h, request := infraEndpoint(t)
	fronts := m.deps.Sandboxes.(*runFronts)
	release := make(chan struct{})
	fronts.end, fronts.stops, fronts.waitsInStop = release, make(chan struct{}, 8), waitsInStop
	end := sync.OnceFunc(func() { close(release) })
	t.Cleanup(end)
	generation, err := h.Create(context.Background(), request)
	if err != nil {
		t.Fatalf("Create = %v", err)
	}
	return heldStop{m: m, fronts: fronts, ctx: ContextWithOwner(context.Background(), *h.owner),
		key: hostproto.TaskKey{TaskID: "t1", Generation: hostproto.Generation(generation)}, end: end}
}

// call runs one call of the task's owner; its context ends a call that would
// otherwise wait for ever.
func (s heldStop) call(t *testing.T, call func(context.Context) error) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	t.Cleanup(cancel)
	result := make(chan error, 1)
	go func() { result <- call(ctx) }()
	return cancel, result
}

// enterStop starts a call that stops the task's Front and returns once it is
// inside that stop.
func (s heldStop) enterStop(t *testing.T, call func(context.Context) error) (context.CancelFunc, <-chan error) {
	t.Helper()
	cancel, result := s.call(t, call)
	select {
	case <-s.fronts.stops:
	case err := <-result:
		t.Fatalf("the call ended before it stopped the Front: %v", err)
	}
	return cancel, result
}

func (s heldStop) delete(ctx context.Context) error { return s.m.Delete(ctx, s.key) }

func (s heldStop) kill(ctx context.Context) error {
	return s.m.Stop(ctx, s.key, StopRequest{Signal: uint32(syscall.SIGKILL)})
}

func (s heldStop) refusesDelete(t *testing.T, when string) {
	t.Helper()
	_, result := s.call(t, s.delete)
	if err := <-result; !errors.Is(err, ErrFailedPrecondition) {
		t.Fatalf("Delete %s = %v, want ErrFailedPrecondition", when, err)
	}
}

// A Delete of a never started infra task whose caller leaves while the Front is
// still stopping records no exit, and the Front's later end, one that was asked
// for, is reported by no one. A later Delete takes the evidence of that run.
func TestDeleteEndsAnInfraTaskAfterACancelledDelete(t *testing.T) {
	for _, test := range []struct {
		name        string
		waitsInStop bool
		endsFirst   bool // the Front ends before the next Delete
	}{
		{name: "left in Sandboxes.Stop, Front ended", waitsInStop: true, endsFirst: true},
		{name: "left in Runs.Stop, Front ended", endsFirst: true},
		{name: "left in Sandboxes.Stop, Front still stopping", waitsInStop: true},
		{name: "left in Runs.Stop, Front still stopping"},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := newHeldStop(t, test.waitsInStop)
			waited := make(chan error, 1)
			go func() {
				_, err := s.m.Wait(s.ctx, s.key)
				waited <- err
			}()
			leave := func() {
				cancel, result := s.enterStop(t, s.delete)
				cancel()
				if err := <-result; !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled Delete = %v", err)
				}
			}
			leave()

			var result <-chan error
			if test.endsFirst {
				s.end()
				<-s.fronts.handle.Done()
				_, result = s.call(t, s.delete)
			} else {
				leave()
				_, result = s.enterStop(t, s.delete)
				s.end()
			}
			if err := <-result; err != nil {
				t.Fatalf("Delete after a cancelled Delete = %v", err)
			}
			if err := <-waited; err != nil {
				t.Fatalf("Wait = %v", err)
			}
			if err := s.m.FinalizeTask(s.ctx, s.key); err != nil {
				t.Fatalf("FinalizeTask = %v", err)
			}
		})
	}
}

// After a cancelled Delete the next ones are still refused while the sandbox
// has an unsettled app task, and of two that come at once one deletes the task.
func TestDeleteAfterACancelledDeleteChildrenAndConcurrentCalls(t *testing.T) {
	s := newHeldStop(t, true)
	cancel, result := s.enterStop(t, s.delete)
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Delete = %v", err)
	}

	child := lostFrontKey("app", 2)
	s.m.mu.Lock()
	s.m.tasks[child] = &taskRecord{Key: child, SandboxID: "sb", Kind: TaskApp}
	s.m.mu.Unlock()
	s.refusesDelete(t, "with an app task left")
	s.m.mu.Lock()
	delete(s.m.tasks, child)
	s.m.mu.Unlock()

	_, first := s.enterStop(t, s.delete)
	_, second := s.call(t, s.delete)
	// The second waits for the sandbox transition the first holds.
	for queued := false; !queued; runtime.Gosched() {
		select {
		case err := <-second:
			t.Fatalf("second Delete = %v before the first ended", err)
		default:
		}
		s.m.mu.Lock()
		queued = s.m.sandboxTransitions["sb"].refs == 2
		s.m.mu.Unlock()
	}
	s.end()
	if err := <-first; err != nil {
		t.Fatalf("first Delete = %v", err)
	}
	// The second is refused, as the second of two Deletes of a CREATED task is:
	// it finds the exit confirmed when it takes the transition, or the task
	// already finalized by the sandbox's deletion worker. Its retry is OK.
	if err := <-second; !errors.Is(err, ErrFailedPrecondition) && !errors.Is(err, ErrTaskFinalized) {
		t.Fatalf("second Delete = %v", err)
	}
	if err := s.m.Delete(s.ctx, s.key); err != nil {
		t.Fatalf("Delete of the deleted task = %v", err)
	}
}

// A started infra task is ended by Stop alone: Delete refuses it while a Stop
// is under way, and also after a Stop whose caller left, which leaves the state
// and signal a cancelled Delete leaves on an unstarted one.
func TestDeleteRefusesAStartedInfraTaskBeingStopped(t *testing.T) {
	s := newHeldStop(t, true)
	if err := s.m.Start(s.ctx, s.key); err != nil {
		t.Fatalf("Start = %v", err)
	}
	cancel, result := s.enterStop(t, s.kill)
	s.refusesDelete(t, "during the Stop")
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Stop = %v", err)
	}
	s.refusesDelete(t, "after the cancelled Stop")

	_, result = s.enterStop(t, s.kill)
	s.end()
	if err := <-result; err != nil {
		t.Fatalf("Stop = %v", err)
	}
	if err := s.m.Delete(s.ctx, s.key); err != nil {
		t.Fatalf("Delete of the stopped task = %v", err)
	}
}

// An infra task whose Front is still starting is left to that start's cleanup.
func TestDeleteRefusesAnInfraTaskWhoseFrontIsStillStarting(t *testing.T) {
	m, h, request := infraEndpoint(t)
	m.deps.Sandboxes = frontsThatAnswer{ensure: func() (FrontIdentity, error) {
		return FrontIdentity{}, pendingFrontStart{}
	}}
	if _, err := h.Create(context.Background(), request); err == nil {
		t.Fatal("Create succeeded without a Front")
	}
	ctx := ContextWithOwner(context.Background(), *h.owner)
	key := hostproto.TaskKey{TaskID: "t1", Generation: hostproto.Generation{BootID: "boot", OwnerSession: "sess", CreateSequence: 1}}
	if err := m.Stop(ctx, key, StopRequest{Signal: uint32(syscall.SIGKILL)}); !errors.Is(err, ErrUncertainCleanup) {
		t.Fatalf("Stop = %v, want ErrUncertainCleanup", err)
	}
	if err := m.Delete(ctx, key); !errors.Is(err, ErrFailedPrecondition) {
		t.Fatalf("Delete = %v, want ErrFailedPrecondition", err)
	}
}
