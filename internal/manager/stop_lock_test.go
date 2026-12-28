//go:build linux

package manager

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/launchsvc"
	"github.com/runv8/runv8/internal/rolerun"
)

// stopBound limits each wait of this test; nothing is measured with it.
const stopBound = 30 * time.Second

// noSocketCleanup makes Close a plain Stop, as with the product's socket owner.
type noSocketCleanup struct{}

func (noSocketCleanup) Listen(context.Context, string) (*net.UnixListener, launchsvc.SocketIdentity, error) {
	return nil, launchsvc.SocketIdentity{}, errors.New("not used")
}
func (noSocketCleanup) CleanupOwned(context.Context, launchsvc.SocketIdentity) error { return nil }

// awaitBlockedUnderServerLock returns once a goroutine holds server.mu and
// waits for another mutex inside function. No other goroutine of the test takes
// server.mu, so it stays so until Manager.mu is given back.
func awaitBlockedUnderServerLock(t *testing.T, server *IPCServer, function string) {
	t.Helper()
	deadline := time.Now().Add(stopBound)
	stacks := make([]byte, 1<<20)
	for time.Now().Before(deadline) {
		if server.mu.TryLock() {
			server.mu.Unlock()
		} else {
			for _, stack := range strings.Split(string(stacks[:runtime.Stack(stacks, true)]), "\n\n") {
				header, _, _ := strings.Cut(stack, "\n")
				if strings.Contains(header, "sync.Mutex.Lock") && strings.Contains(stack, function) {
					return
				}
			}
		}
		runtime.Gosched()
	}
	t.Fatalf("no request blocked in %s with the server's lock held", function)
}

func within(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(stopBound):
		t.Fatal(what)
	}
}

// An in-process endpoint leaves the server's tracking on its own goroutine,
// which Stop, reading the same set, is not ordered with: the race detector
// sees the two unless they share a lock.
func TestStopWhileAnEndpointEnds(t *testing.T) {
	m := &Manager{}
	server := newIPCServerTransport(m, nil)
	h, err := server.newDirectOwner(context.Background(), "sb")
	if err != nil {
		t.Fatal(err)
	}
	close(h.registered)
	h.finishCall()
	h.stopEndpoint()
	if err := server.Stop(); err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(context.Background(), stopBound)
	defer cancel()
	if err := server.WaitStopped(bounded); err != nil {
		t.Fatalf("WaitStopped = %v", err)
	}
}

// Stop ends the Manager's lifetime, stops accepting and stops the endpoints
// while a request holds the server's lock and waits for Manager.mu. What is
// left is joined by WaitStopped, within its context.
func TestStopWhileARequestWaitsForTheManagerLock(t *testing.T) {
	config := `{"ociVersion":"1.0.2","root":{"path":"rootfs"},"process":{"args":["x"]},"annotations":{"io.kubernetes.cri.container-type":"sandbox","io.kubernetes.cri.sandbox-id":"sb","io.kubernetes.cri.sandbox-memory":"0","io.kubernetes.cri.sandbox-cpu-quota":"0","io.kubernetes.cri.sandbox-cpu-period":"100000","io.kubernetes.cri.sandbox-cpu-shares":"2"}}`
	for _, test := range []struct {
		name string
		// blocked is the function the request waits for a mutex in.
		blocked string
		request func(t *testing.T, server *IPCServer, bundleDir, socket string)
	}{
		{name: "registration", blocked: "(*IPCServer).registerOwnerConn", request: func(t *testing.T, server *IPCServer, _, _ string) {
			if err := server.registerOwnerConn(nil, "sb", "session"); !errors.Is(err, ErrFailedPrecondition) {
				t.Errorf("registration after Stop = %v", err)
			}
		}},
		{name: "bootstrap", blocked: "(*IPCServer).ensureTaskService", request: func(t *testing.T, server *IPCServer, bundleDir, _ string) {
			_, err := server.bootstrapEnsureTaskService(context.Background(), BootstrapEnsureTaskServiceRequest{
				SandboxID: "sb", BundleDir: bundleDir, RuntimeHandler: api.SharedRuntimeHandler,
			})
			if err == nil {
				t.Error("bootstrap succeeded after Stop")
			}
		}},
		{name: "dead delete over a launcher connection", blocked: "deadDeleteLock.acquire", request: func(t *testing.T, _ *IPCServer, _, socket string) {
			conn, err := net.Dial("unix", socket)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			payload, err := json.Marshal(api.DeleteDeadRequest{SandboxID: "sb", TaskID: "sb"})
			if err != nil {
				t.Error(err)
				return
			}
			frame, err := api.EncodeClientFrame(api.Message{Version: api.ProtocolVersion, Kind: api.MessageRequest, RequestID: "r1",
				Method: api.MethodDeleteDead, Payload: payload})
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := conn.Write(frame); err != nil {
				t.Error(err)
				return
			}
			// Stop closes the connection: the read ends without an answer.
			if body, err := api.ReadReplyFrame(conn); err == nil {
				t.Errorf("answered %s", body)
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, err := os.MkdirTemp("", "st")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			bundleDir := filepath.Join(dir, "bundle")
			if err := os.Mkdir(bundleDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(bundleDir, "config.json"), []byte(config), 0o600); err != nil {
				t.Fatal(err)
			}
			runs, err := rolerun.New("boot", nil)
			if err != nil {
				t.Fatal(err)
			}
			m, err := NewManagerWithStartupContext(context.Background(), Config{
				BootID: "boot", Handlers: HandlersShared, RuntimeDir: dir, TaskServiceRuntimeDir: dir, GroupBy: "node",
				Limits: BudgetLimits{
					CommonHostCostBytes: bundle.HostCostBytes, TaskReservationBytes: 64 << 20, TaskHeapLimitBytes: bundle.TaskHeapBytes,
					MaxTasksPerHost: 512, RSSAdmissionThresholdBytes: 5 << 30,
				},
			}, Dependencies{Hosts: newTestHosts{}, Sandboxes: newTestSandboxes{}, Supervisor: newTestSupervisor{}, Runs: runs})
			if err != nil {
				t.Fatal(err)
			}
			socket := filepath.Join(dir, "m.sock")
			listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
			if err != nil {
				t.Fatal(err)
			}
			server := newIPCServerTransport(m, listener)
			server.launch.AdoptSocketOwner(noSocketCleanup{}, launchsvc.SocketIdentity{})
			ready, served := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(served)
				if err := server.ServeWithReady(context.Background(), func() error { close(ready); return nil }); err != nil {
					t.Error(err)
				}
			}()
			within(t, ready, "the server did not serve")

			m.mu.Lock()
			unlock := sync.OnceFunc(m.mu.Unlock)
			requested := make(chan struct{})
			go func() {
				defer close(requested)
				test.request(t, server, bundleDir, socket)
			}()
			t.Cleanup(func() {
				unlock()
				_ = server.Stop()
				<-requested
				<-served
				_ = m.Close()
			})
			awaitBlockedUnderServerLock(t, server, test.blocked)

			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				if err := server.Stop(); err != nil {
					t.Error(err)
				}
			}()
			within(t, stopped, "Stop waits for the request that holds the server's lock")
			within(t, served, "the accept loop did not return")
			if m.lifecycleContext().Err() == nil || server.ctx.Err() == nil {
				t.Fatal("the lifetime has not ended")
			}
			if conn, err := net.Dial("unix", socket); err == nil {
				conn.Close()
				t.Fatal("the socket still accepts")
			}
			ended, cancel := context.WithCancel(context.Background())
			cancel()
			waited := make(chan struct{})
			go func() {
				defer close(waited)
				if err := server.WaitStopped(ended); !errors.Is(err, context.Canceled) {
					t.Errorf("WaitStopped while the request waits = %v", err)
				}
			}()
			within(t, waited, "WaitStopped does not end with its context")

			unlock()
			within(t, requested, "the request did not return")
			bounded, cancelBounded := context.WithTimeout(context.Background(), stopBound)
			defer cancelBounded()
			if err := server.WaitStopped(bounded); err != nil {
				t.Fatalf("WaitStopped = %v", err)
			}
		})
	}
}
