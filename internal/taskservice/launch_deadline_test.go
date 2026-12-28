package taskservice

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/placement"
)

// silentTimeout is the start's deadline against a peer that does not answer. It
// only has to outlast the steps before the request is sent.
const silentTimeout = 2 * time.Second

// launchPeer takes the launcher's requests in the Manager's or a Gateway's place.
type launchPeer struct{ requests atomic.Int32 }

// listenSilently is a peer that does not answer; with partial it sends the
// first bytes of a reply and no more.
func listenSilently(t *testing.T, socket string, partial bool) *launchPeer {
	t.Helper()
	return listenAnswering(t, socket, func([]byte) []byte {
		if partial {
			return []byte{0, 0}
		}
		return nil
	})
}

// listenAnswering is a peer that answers each request with answer's bytes.
func listenAnswering(t *testing.T, socket string, answer func(request []byte) []byte) *launchPeer {
	t.Helper()
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(socket, 0o600); err != nil {
		t.Fatal(err)
	}
	peer := &launchPeer{}
	done := make(chan struct{})
	var held []net.Conn
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			held = append(held, conn)
			request, err := api.ReadRequestFrame(conn)
			if err != nil {
				continue
			}
			peer.requests.Add(1)
			_, _ = conn.Write(answer(request))
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
		for _, conn := range held {
			_ = conn.Close()
		}
	})
	return peer
}

// launchDirectories makes a private root with a runtime directory and the
// sandbox bundle of "sb" under it, and the launcher's route to them.
func launchDirectories(t *testing.T, placed bool) (root string, route launcherRoute, bundleDir string) {
	t.Helper()
	root, err := os.MkdirTemp("", "ln")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	runtimeDir := filepath.Join(root, "rt")
	bundleDir = filepath.Join(root, "bundle")
	for _, directory := range []string{runtimeDir, bundleDir} {
		if err := os.Mkdir(directory, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	config := `{"ociVersion":"1.0.2","root":{"path":"rootfs"},"process":{"args":["x"]},"annotations":{"io.kubernetes.cri.container-type":"sandbox","io.kubernetes.cri.sandbox-id":"sb","io.kubernetes.cri.sandbox-memory":"0","io.kubernetes.cri.sandbox-cpu-quota":"0","io.kubernetes.cri.sandbox-cpu-period":"100000","io.kubernetes.cri.sandbox-cpu-shares":"2"}}`
	if err := os.WriteFile(filepath.Join(bundleDir, "config.json"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	route = launcherRoute{runtimeDir: runtimeDir, managerSocket: filepath.Join(runtimeDir, "manager.sock"), placement: placed}
	return root, route, bundleDir
}

var startArgs = []string{"-namespace", "k8s.io", "-id", "sb", "start"}

func requireStartDeadline(t *testing.T, err error, stage string, requests int32) {
	t.Helper()
	var launch *LaunchError
	if !errors.As(err, &launch) || launch.Reason != "deadline" || launch.Stage != stage || launch.Code != api.CodeDeadlineExceeded || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("start = %#v, want the deadline at %s", err, stage)
	}
	if requests != 1 {
		t.Fatalf("requests = %d, want the one that was sent", requests)
	}
}

// A start whose Manager takes the request and does not finish a reply ends at
// its deadline, saying which answer it waited for, and sends nothing again. A
// caller that cancels is not reported as the deadline.
func TestStartDeadline(t *testing.T) {
	for _, partial := range []bool{false, true} {
		name := "no reply"
		if partial {
			name = "part of a reply"
		}
		t.Run(name, func(t *testing.T) {
			_, route, bundleDir := launchDirectories(t, false)
			peer := listenSilently(t, route.managerSocket, partial)
			_, err := bootstrapLaunchWithin(context.Background(), silentTimeout, route, startArgs, bundleDir)
			requireStartDeadline(t, err, "bootstrap", peer.requests.Load())
		})
	}
	t.Run("canceled", func(t *testing.T) {
		_, route, bundleDir := launchDirectories(t, false)
		peer := listenSilently(t, route.managerSocket, false)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			for peer.requests.Load() == 0 && ctx.Err() == nil {
				time.Sleep(time.Millisecond)
			}
			cancel()
		}()
		_, err := bootstrapLaunchWithin(ctx, time.Minute, route, startArgs, bundleDir)
		var launch *LaunchError
		if !errors.As(err, &launch) || launch.Reason != "bootstrap_refused" || !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled start = %#v", err)
		}
	})
}

// Under placement the deadline names the placement Manager or the Gateway, and
// neither is asked again because of it. Assignments are read by root only.
func TestStartDeadlineUnderPlacement(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("placement assignments are read by root only")
	}
	t.Run("placement Manager", func(t *testing.T) {
		_, route, bundleDir := launchDirectories(t, true)
		if err := os.Mkdir(filepath.Join(route.runtimeDir, "assignments"), 0o700); err != nil {
			t.Fatal(err)
		}
		peer := listenSilently(t, route.managerSocket, false)
		_, err := bootstrapLaunchWithin(context.Background(), silentTimeout, route, startArgs, bundleDir)
		requireStartDeadline(t, err, "placement", peer.requests.Load())
	})
	// A refusal that was read is the start's error, also when the assignment it
	// makes the launcher look for is not there.
	t.Run("placement Manager's refusal", func(t *testing.T) {
		_, route, bundleDir := launchDirectories(t, true)
		if err := os.Mkdir(filepath.Join(route.runtimeDir, "assignments"), 0o700); err != nil {
			t.Fatal(err)
		}
		peer := listenAnswering(t, route.managerSocket, func(request []byte) []byte {
			message, err := api.DecodeServerMessage(request)
			if err != nil {
				t.Error(err)
				return nil
			}
			frame, err := api.EncodeServerFrame(api.Message{Version: api.ProtocolVersion, Kind: api.MessageResponse,
				RequestID: message.RequestID, Error: &api.RPCError{Code: api.CodeUnavailable}})
			if err != nil {
				t.Error(err)
			}
			return frame
		})
		_, err := bootstrapLaunchWithin(context.Background(), time.Minute, route, startArgs, bundleDir)
		var launch *LaunchError
		if !errors.As(err, &launch) || launch.Reason != "bootstrap_refused" || launch.Code != api.CodeUnavailable || peer.requests.Load() != 1 {
			t.Fatalf("refused start = %#v after %d requests", err, peer.requests.Load())
		}
	})
	t.Run("Gateway", func(t *testing.T) {
		root, route, bundleDir := launchDirectories(t, true)
		runtimeDir := route.runtimeDir
		assignments := filepath.Join(runtimeDir, "assignments")
		gatewayDir := filepath.Join(root, "runv8-gw-g1")
		for _, directory := range []string{assignments, gatewayDir} {
			if err := os.Mkdir(directory, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		socket := filepath.Join(gatewayDir, "manager.sock")
		gateway := listenSilently(t, socket, false)
		placementManager := listenSilently(t, route.managerSocket, false)
		var stat unix.Stat_t
		if err := unix.Lstat(socket, &stat); err != nil {
			t.Fatal(err)
		}
		lock, err := placement.AcquireSandboxLock(assignments, runtimeDir, "sb")
		if err != nil {
			t.Fatal(err)
		}
		defer unix.Close(lock)
		if err := placement.StoreSandboxAssignment(assignments, runtimeDir, lock, placement.SandboxAssignment{
			SandboxID: "sb", AssignmentID: "0123456789abcdef0123456789abcdef", GatewayGeneration: "fedcba9876543210fedcba9876543210",
			SocketPath: socket, SocketDev: uint64(stat.Dev), SocketIno: stat.Ino,
		}); err != nil {
			t.Fatal(err)
		}
		_, err = bootstrapLaunchWithin(context.Background(), silentTimeout, route, startArgs, bundleDir)
		requireStartDeadline(t, err, "bootstrap", gateway.requests.Load())
		if asked := placementManager.requests.Load(); asked != 0 {
			t.Fatalf("the placement Manager was asked %d times", asked)
		}
	})
}
