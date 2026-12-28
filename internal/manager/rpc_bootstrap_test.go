package manager

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/rolerun"
)

// endingContext ends the TaskService when the answer's path asks for the
// context's end, which it does after it has read the run's liveness and before
// it compares what the deregistration changes.
type endingContext struct {
	context.Context
	end func()
}

func (c endingContext) Err() error {
	c.end()
	return nil
}

// A repeated bootstrap of a sandbox whose TaskService has ended is answered
// "lost", however far the TaskService's deregistration has come. While a stop
// of it is under way it is refused for now, without waiting for the run. What
// the deregistration leaves mismatched is not remembered in either case. A
// mismatch beside a TaskService that runs is remembered, as before.
func TestRepeatedBootstrapAfterTaskServiceEnd(t *testing.T) {
	deregister := func(m *Manager) {
		m.mu.Lock()
		defer m.mu.Unlock()
		delete(m.owners, "session")
		delete(m.taskServiceSockets, "sb")
	}
	for _, test := range []struct {
		name         string
		ended        bool // the run has ended before the request
		endsDuring   bool // the run ends while the request is answered
		stopping     bool // a stop is under way before the request
		stopsDuring  bool // a stop begins while the request is answered
		deregistered bool // the owner and the socket are gone before the request
		wantLost     bool
		wantErr      error
		remembered   bool
	}{
		{name: "ended, its lease still open", ended: true, wantLost: true},
		{name: "ended and deregistered", ended: true, deregistered: true, wantLost: true},
		{name: "ends while the answer is made", endsDuring: true, wantLost: true},
		{name: "being stopped", stopping: true, wantErr: ErrManagerNotReady},
		{name: "being stopped and deregistered", stopping: true, deregistered: true, wantErr: ErrManagerNotReady},
		{name: "stopped while the answer is made", stopsDuring: true, wantErr: ErrManagerNotReady},
		{name: "running, its owner and socket gone", deregistered: true, wantErr: ErrManagerNotReady, remembered: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			runs, err := rolerun.New("boot", nil)
			if err != nil {
				t.Fatal(err)
			}
			// The run returns only once released, so that a stop can be under way.
			release := make(chan struct{})
			handle, err := runs.Start(context.Background(), rolerun.RoleTaskService, "sb", func(ctx context.Context, _ rolerun.Identity, ready func()) error {
				ready()
				<-ctx.Done()
				<-release
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			released := sync.OnceFunc(func() { close(release) })
			end := func() {
				released()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if _, err := handle.Stop(ctx); err != nil {
					t.Error(err)
				}
			}
			t.Cleanup(end)
			beginStop := func() {
				expired, cancel := context.WithCancel(context.Background())
				cancel()
				_, _ = handle.Stop(expired)
			}
			identity := handle.Identity()
			lease := newRPCLease()
			record := TaskServiceSocketRecord{Identity: identity, Address: "/run/task.sock", Device: 1, Inode: 1}
			m := retainedTestManager()
			m.bootID = "boot"
			m.deps.Runs = runs
			m.owners = map[string]*ownerCapability{"session": {manager: m, session: "session", bootID: "boot", sandbox: "sb", process: identity, lease: lease}}
			m.taskServices = map[string]FrontIdentity{"sb": identity}
			m.taskServiceSockets = map[string]TaskServiceSocketRecord{"sb": record}
			state := newTaskServiceBootstrapState("sb")
			state.identity, state.registeredIdentity, state.registered, state.published = identity, identity, true, true
			state.record, state.ownerLease, state.ownerSession = record, lease, "session"
			close(state.done)
			server := &IPCServer{manager: m}

			// The bound only ends a request that waits for the run.
			bounded, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ctx := bounded
			if test.ended {
				end()
			}
			if test.stopping {
				beginStop()
			}
			if test.endsDuring {
				ctx = endingContext{Context: ctx, end: func() { end(); deregister(m) }}
			}
			if test.stopsDuring {
				ctx = endingContext{Context: ctx, end: func() { beginStop(); deregister(m) }}
			}
			if test.deregistered {
				deregister(m)
			}
			for range 2 {
				_, lost, err := server.cachedBootstrapResult(ctx, state, record.Address)
				if lost != test.wantLost || !errors.Is(err, test.wantErr) || test.wantErr == nil && err != nil {
					t.Fatalf("lost %v, error %v; want lost %v, error %v", lost, err, test.wantLost, test.wantErr)
				}
				ctx = bounded
			}
			if (state.uncertain != nil) != test.remembered {
				t.Fatalf("remembered %v", state.uncertain)
			}
			// What was refused for now is lost once the run has ended.
			if test.stopping || test.stopsDuring {
				end()
				if _, lost, err := server.cachedBootstrapResult(bounded, state, record.Address); !lost || err != nil {
					t.Fatalf("after the end: lost %v, error %v", lost, err)
				}
			}
		})
	}
}

// registeringTaskServices starts a TaskService that registers as its sandbox's
// owner and publishes its socket, as the real one does. With stop it is told to
// stop once it serves: its run goes on, and its endpoint stays open.
type registeringTaskServices struct {
	t       *testing.T
	runs    *rolerun.Runner
	server  *IPCServer
	release chan struct{}
	stop    bool
}

func (s registeringTaskServices) StartTaskService(ctx context.Context, start TaskServiceStart) (*rolerun.Handle, error) {
	handle, err := s.runs.Launch(ctx, rolerun.RoleTaskService, start.SandboxID, func(run context.Context, identity rolerun.Identity, ready func()) error {
		owner, _, err := s.server.RegisterDirectOwner(run, start.SandboxID, identity)
		if err != nil {
			s.t.Error(err)
			return err
		}
		defer owner.Close()
		address := api.TaskServiceSocketPath(start.SocketRuntimeDir, start.SandboxID)
		listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: address, Net: "unix"})
		if err != nil {
			s.t.Error(err)
			return err
		}
		defer listener.Close()
		if err := os.Chmod(address, 0o600); err != nil {
			return err
		}
		device, inode, err := taskServiceSocketInode(address)
		if err != nil {
			return err
		}
		if err := owner.PublishTaskServiceSocket(run, address, device, inode); err != nil {
			s.t.Error(err)
			return err
		}
		ready()
		<-s.release
		return nil
	}, nil)
	if err != nil {
		return nil, err
	}
	if err := handle.WaitReady(ctx); err != nil {
		return handle, err
	}
	if s.stop {
		expired, cancel := context.WithCancel(context.Background())
		cancel()
		_, _ = handle.Stop(expired)
	}
	return handle, nil
}

// The first bootstrap of a sandbox does not give out the address of a
// TaskService whose run is being stopped, even while its endpoint is open.
func TestBootstrapRefusesAStoppingTaskService(t *testing.T) {
	for _, stop := range []bool{false, true} {
		name := "running"
		if stop {
			name = "stopping"
		}
		t.Run(name, func(t *testing.T) {
			dir, err := os.MkdirTemp("", "bs")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			bundleDir := filepath.Join(dir, "bundle")
			if err := os.Mkdir(bundleDir, 0o700); err != nil {
				t.Fatal(err)
			}
			config := `{"ociVersion":"1.0.2","root":{"path":"rootfs"},"process":{"args":["x"]},"annotations":{"io.kubernetes.cri.container-type":"sandbox","io.kubernetes.cri.sandbox-id":"sb","io.kubernetes.cri.sandbox-memory":"0","io.kubernetes.cri.sandbox-cpu-quota":"0","io.kubernetes.cri.sandbox-cpu-period":"100000","io.kubernetes.cri.sandbox-cpu-shares":"2"}}`
			if err := os.WriteFile(filepath.Join(bundleDir, "config.json"), []byte(config), 0o600); err != nil {
				t.Fatal(err)
			}
			runs, err := rolerun.New("boot", nil)
			if err != nil {
				t.Fatal(err)
			}
			starter := &registeringTaskServices{t: t, runs: runs, release: make(chan struct{}), stop: stop}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			t.Cleanup(cancel)
			m, err := NewManagerWithStartupContext(ctx, Config{
				BootID: "boot", Handlers: HandlersShared, RuntimeDir: dir, TaskServiceRuntimeDir: dir, GroupBy: "node",
				Limits: BudgetLimits{
					CommonHostCostBytes: bundle.HostCostBytes, TaskReservationBytes: 64 << 20, TaskHeapLimitBytes: bundle.TaskHeapBytes,
					MaxTasksPerHost: 512, RSSAdmissionThresholdBytes: 5 << 30,
				},
			}, Dependencies{Hosts: newTestHosts{}, Sandboxes: newTestSandboxes{}, Supervisor: newTestSupervisor{}, Runs: runs, TaskServices: starter})
			if err != nil {
				t.Fatal(err)
			}
			listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(dir, "m.sock"), Net: "unix"})
			if err != nil {
				t.Fatal(err)
			}
			starter.server = newIPCServerTransport(m, listener)
			t.Cleanup(func() {
				close(starter.release)
				_ = starter.server.Close()
				_ = m.Close()
			})

			response, err := starter.server.bootstrapEnsureTaskService(ctx, BootstrapEnsureTaskServiceRequest{
				SandboxID: "sb", BundleDir: bundleDir, RuntimeHandler: api.SharedRuntimeHandler,
			})
			if !stop {
				if err != nil || response.Address == "" {
					t.Fatalf("bootstrap = %+v, %v", response, err)
				}
				return
			}
			if !errors.Is(err, ErrManagerNotReady) {
				t.Fatalf("bootstrap of a stopping TaskService = %+v, %v; want %v", response, err, ErrManagerNotReady)
			}
		})
	}
}
