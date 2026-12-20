package manager

import (
	"context"
	"strings"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/podcgroup"
	"github.com/runv8/runv8/internal/rolerun"
)

// The fixtures of the panic cases (panic_sites_test.go): a Manager whose state
// or dependencies make a call panic while it holds m.mu in one place of its path.

// hostsThatPanic is a Host pool whose every method panics (the nil interface it
// embeds); the first Host call a Create makes under m.mu is the panic.
type hostsThatPanic struct{ HostPool }

// frontsThatAnswer resolves and ensures the sandbox's Front; no other method is used.
// ensure, when set, answers Ensure.
type frontsThatAnswer struct {
	SandboxResolver
	ensure func() (FrontIdentity, error)
}

func (frontsThatAnswer) Resolve(context.Context, string) (FrontIdentity, error) {
	return FrontIdentity{}, nil
}

func (f frontsThatAnswer) Ensure(context.Context, string, *podcgroup.Target) (FrontIdentity, error) {
	if f.ensure != nil {
		return f.ensure()
	}
	return FrontIdentity{}, nil
}

func (frontsThatAnswer) Stop(context.Context, string) error { return nil }

// pendingFrontStart is an Ensure error whose start completes later.
type pendingFrontStart struct{}

func (pendingFrontStart) Error() string                                { return "front start pending" }
func (pendingFrontStart) OnFrontCompletion(func(FrontIdentity, error)) {}

// frontsThatBreakTheRecord answer Ensure after they have damaged the Create's
// own record (its done channel is gone), as a record of a damaged Manager is: the
// first close of it under m.mu panics.
func frontsThatBreakTheRecord(m *Manager, identity FrontIdentity, err error) frontsThatAnswer {
	return frontsThatAnswer{ensure: func() (FrontIdentity, error) {
		for _, task := range m.tasks {
			task.createDone = nil
		}
		return identity, err
	}}
}

var validFront = FrontIdentity{RunID: strings.Repeat("a", 32), Role: rolerun.RoleFront, SubjectID: "sb", ManagerBootID: "boot"}

// openLease is an owner lease that is never done.
type openLease struct{ done chan struct{} }

func (l openLease) Done() <-chan struct{} { return l.done }

func createFixture(kind TaskKind, brokenMap string) (*Manager, context.Context, CreateRequest) {
	m := &Manager{
		ready:        true,
		lifecycleCtx: context.Background(),
		cfg: Config{
			HostMemoryMaxBytes: 16 << 30,
			Limits:             BudgetLimits{MaxTasksPerHost: 8, TaskHeapLimitBytes: 64 << 20, CommonHostCostBytes: 128 << 20},
		},
		owners:              map[string]*ownerCapability{},
		ownerRows:           map[string]*ownerRow{"sess": {}},
		byOwnerSequence:     map[ownerSequence]*taskRecord{},
		tombstones:          map[hostproto.TaskKey]tombstoneRow{},
		latestBySandboxTask: map[string]*taskRecord{},
		tasks:               map[hostproto.TaskKey]*taskRecord{},
		groupUsage:          map[string]hostUsage{},
		deps:                Dependencies{Sandboxes: frontsThatAnswer{}, Hosts: hostsThatPanic{}},
	}
	switch brokenMap {
	case "tasks":
		m.tasks = nil
	case "groupUsage":
		m.groupUsage = nil
	}
	owner := &ownerCapability{manager: m, session: "sess", sandbox: "sb", lease: openLease{make(chan struct{})}}
	m.owners["sess"] = owner
	ctx := context.WithValue(context.Background(), ownerContextKey{}, owner)
	request := CreateRequest{OwnerSession: "sess", SandboxID: "sb", TaskID: "t1", CreateSequence: 1, TaskKind: kind}
	if kind == TaskApp {
		request.CodeUTF8 = "x"
		request.BundleDigest = moduleDigest("x")
	}
	return m, ctx, request
}

// deleteFixture is a Manager with a created infra task of a bundle, whose Front
// is a live run, and the context of its owner. Deleting it stops the Front, marks
// the task stopped and deleted, and records the delete request: its map is the
// one that is missing.
func deleteFixture() (*Manager, context.Context, hostproto.TaskKey) {
	m, ctx, _ := createFixture(TaskInfra, "")
	owner := m.owners["sess"]
	owner.bootID = "boot"
	runner, err := rolerun.New("boot", nil)
	if err != nil {
		panic(err)
	}
	handle, err := runner.Start(context.Background(), rolerun.RoleFront, "sb", func(ctx context.Context, _ rolerun.Identity, ready func()) error {
		ready()
		<-ctx.Done()
		return nil
	})
	if err != nil {
		panic(err)
	}
	m.deps.Runs = runner
	key := hostproto.TaskKey{TaskID: "t1", Generation: hostproto.Generation{BootID: "boot", OwnerSession: "sess", CreateSequence: 1}}
	m.tasks[key] = &taskRecord{
		Key: key, SandboxID: "sb", Kind: TaskInfra, State: StateCreated, Front: handle.Identity(),
		BundleIdentity: &api.BundleIdentity{}, createClosed: true,
	}
	m.sandboxLifetimes = map[string]*sandboxLifetime{"sb": {}}
	return m, ctx, key
}
