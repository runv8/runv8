//go:build linux

package launchsvc

import (
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
	"net"
	"syscall"
)

// peerConnected reports whether the other end of conn is still open. The kernel
// closes it when the process holding it ends, before that process is reaped. A
// peer that only stopped writing is still connected. It is false if conn is
// closed.
func peerConnected(conn *net.UnixConn) bool {
	raw, err := conn.SyscallConn()
	if err != nil {
		return false
	}
	var events []unix.PollFd
	var pollErr error
	if err := raw.Control(func(fd uintptr) {
		events = []unix.PollFd{{Fd: int32(fd)}}
		for {
			// POLLHUP is reported without being asked for.
			if _, pollErr = unix.Poll(events, 0); pollErr != unix.EINTR {
				return
			}
		}
	}); err != nil || pollErr != nil {
		return false
	}
	return events[0].Revents&unix.POLLHUP == 0
}

func unixPeerIdentity(conn *net.UnixConn) (PeerIdentity, error) {
	var peer PeerIdentity
	if conn == nil {
		return peer, api.ErrInvalidOwner
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return peer, err
	}
	var credential *syscall.Ucred
	var controlErr error
	if err := raw.Control(func(fd uintptr) {
		credential, controlErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}); err != nil {
		return peer, err
	}
	if controlErr != nil {
		return peer, controlErr
	}
	start, uid, err := ProcessIdentityFromProc(int(credential.Pid))
	if err != nil || uid != credential.Uid {
		return peer, api.ErrInvalidOwner
	}
	return PeerIdentity{UID: credential.Uid, PID: int(credential.Pid), StartTimeTicks: start}, nil
}
