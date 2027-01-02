package egress

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"runtime"
	"time"

	"golang.org/x/sys/unix"
)

// socketIn makes a socket in the network namespace ns: the socket stays there,
// and only the socket call is made there.
func socketIn(ns *os.File, family, kind, protocol int) (int, error) {
	type made struct {
		fd  int
		err error
	}
	done := make(chan made, 1)
	go func() {
		runtime.LockOSThread()
		fd, restored, err := socketOnThread(ns, family, kind, protocol)
		if restored {
			runtime.UnlockOSThread()
		} // else the thread stays locked and ends with the goroutine
		done <- made{fd, err}
	}()
	result := <-done
	return result.fd, result.err
}

// socketOnThread must run on a locked thread. restored is false only if the
// thread could not return to the namespace it was in.
func socketOnThread(ns *os.File, family, kind, protocol int) (fd int, restored bool, err error) {
	home, err := unix.Open("/proc/thread-self/ns/net", unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, true, fmt.Errorf("open own network namespace: %w", err)
	}
	defer unix.Close(home)
	if err := unix.Setns(int(ns.Fd()), unix.CLONE_NEWNET); err != nil {
		return -1, true, fmt.Errorf("enter Pod network namespace: %w", err)
	}
	fd, err = unix.Socket(family, kind|unix.SOCK_CLOEXEC|unix.SOCK_NONBLOCK, protocol)
	return fd, unix.Setns(home, unix.CLONE_NEWNET) == nil, err
}

func socketAddress(address netip.AddrPort) (int, unix.Sockaddr) {
	ip := address.Addr().Unmap()
	if ip.Is4() {
		return unix.AF_INET, &unix.SockaddrInet4{Port: int(address.Port()), Addr: ip.As4()}
	}
	return unix.AF_INET6, &unix.SockaddrInet6{Port: int(address.Port()), Addr: ip.As16()}
}

// over is why an attempt under ctx is over: ctx has ended, or its deadline has
// passed. It is nil while the attempt lives. The deadline is looked at too
// because the timer of a socket can end a wait for it before ctx says it is over.
func over(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// connected makes a socket of kind in ns and connects it to address. The file
// is nonblocking. It makes no socket for an attempt that is over.
func connected(ctx context.Context, ns *os.File, kind, protocol int, address netip.AddrPort) (*os.File, error) {
	if err := over(ctx); err != nil {
		return nil, &failure{failedConnect, err}
	}
	family, sockaddr := socketAddress(address)
	fd, err := socketIn(ns, family, kind, protocol)
	if err != nil {
		return nil, &failure{failedNetwork, err}
	}
	connectErr := unix.Connect(fd, sockaddr)
	socket := os.NewFile(uintptr(fd), "egress")
	switch {
	case connectErr == nil:
		return socket, nil
	case !errors.Is(connectErr, unix.EINPROGRESS):
		_ = socket.Close()
		return nil, &failure{failedConnect, connectErr}
	}
	if err := awaitConnect(ctx, socket); err != nil {
		_ = socket.Close()
		return nil, &failure{failedConnect, err}
	}
	return socket, nil
}

func awaitConnect(ctx context.Context, socket *os.File) error {
	if deadline, ok := ctx.Deadline(); ok {
		if err := socket.SetWriteDeadline(deadline); err != nil {
			return err
		}
		defer socket.SetWriteDeadline(time.Time{})
	}
	stop := context.AfterFunc(ctx, func() { _ = socket.SetWriteDeadline(time.Unix(1, 0)) })
	defer stop()
	raw, err := socket.SyscallConn()
	if err != nil {
		return err
	}
	var failed error
	err = raw.Write(func(fd uintptr) bool {
		ready := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLOUT}}
		if n, err := unix.Poll(ready, 0); n == 0 && (err == nil || errors.Is(err, unix.EINTR)) {
			return false
		}
		code, err := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_ERROR)
		if err != nil {
			failed = err
		} else if code != 0 {
			failed = unix.Errno(code)
		}
		return true
	})
	if err != nil {
		return err
	}
	return failed
}

// dial resolves host as the task's Pod does and connects to the first of its
// addresses that takes the connection.
func (e *Egress) dial(ctx context.Context, t *task, host string, port uint16) (*os.File, error) {
	ns, err := e.config.NetNS(t.sandbox)
	if err != nil {
		return nil, &failure{failedNetwork, err}
	}
	defer ns.Close()
	addresses, err := t.podNames().lookup(ctx, ns, host)
	if err != nil {
		return nil, &failure{failedResolve, err}
	}
	var last error
	for _, address := range addresses {
		socket, err := connected(ctx, ns, unix.SOCK_STREAM, unix.IPPROTO_TCP, netip.AddrPortFrom(address, port))
		if err != nil {
			last = err
			continue
		}
		raw, err := socket.SyscallConn()
		if err == nil {
			_ = raw.Control(func(fd uintptr) {
				_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NODELAY, 1)
			})
		}
		return socket, nil
	}
	return nil, last
}
