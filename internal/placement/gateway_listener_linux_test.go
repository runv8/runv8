package placement

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func testSocketControl(_, _ string, c syscall.RawConn) error {
	var err error
	if e := c.Control(func(fd uintptr) { err = unix.Fchmod(int(fd), 0600) }); e != nil {
		return e
	}
	return err
}

func TestGatewayActivationListener(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("assignment locks require root")
	}
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(root, "activation.sock")
	lock, err := AcquireSandboxLock(root, root, "sandbox")
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(lock)
	a := GatewayActivation{Assignment: SandboxAssignment{SandboxID: "sandbox", AssignmentID: "0123456789abcdef0123456789abcdef", GatewayGeneration: "generation", SocketPath: "/gateway.sock", SocketIno: 1}, BundleDir: "/bundle", ConfigSHA256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", ExpiryUnixNano: time.Now().Add(time.Minute).UnixNano()}
	if err := StoreSandboxAssignment(root, root, lock, a.Assignment); err != nil {
		t.Fatal(err)
	}
	results := make(chan bool, 2)
	entered := make(chan struct{}, 1)
	completed := make(chan struct{}, 1)
	handler := func(_ GatewayActivation, fds []int) error {
		for _, fd := range fds {
			unix.Close(fd)
		}
		entered <- struct{}{}
		ok := <-results
		completed <- struct{}{}
		if !ok {
			return errors.New("not registered")
		}
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s, err := ListenGatewayActivations(ctx, socket, root, root, testSocketControl, 2, time.Second, handler)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := ListenGatewayActivations(ctx, socket, root, root, testSocketControl, 1, time.Second, handler); err == nil {
		t.Fatal("existing socket replaced")
	}
	for _, registered := range []bool{false, true} {
		c, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: socket, Net: "unixpacket"})
		if err != nil {
			t.Fatal(err)
		}
		c.SetDeadline(time.Now().Add(time.Second))
		results <- registered
		if err := SendGatewayActivation(c, a, []int{lock}); err != nil {
			t.Fatal(err)
		}
		<-entered
		<-completed
		buf := make([]byte, 8)
		n, err := c.Read(buf)
		if registered && (err != nil || string(buf[:n]) != GatewayActivationACK) {
			t.Fatalf("ack: %q %v", buf[:n], err)
		}
		if !registered && err == nil {
			t.Fatal("unregistered activation acknowledged")
		}
		c.Close()
	}
	// The peer disappears after receipt but before registration completes.
	// The handler may still register, while the sender can never know the ACK.
	c, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: socket, Net: "unixpacket"})
	if err != nil {
		t.Fatal(err)
	}
	if err := SendGatewayActivation(c, a, []int{lock}); err != nil {
		t.Fatal(err)
	}
	<-entered
	c.Close()
	results <- true
	<-completed
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(socket); err != nil {
		t.Fatal(err)
	}
}
