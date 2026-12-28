package manager

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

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

func (f *runFronts) Stop(context.Context, string) error { return nil }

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
