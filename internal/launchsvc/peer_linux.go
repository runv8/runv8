//go:build linux

package launchsvc

import (
	"github.com/runv8/runv8/internal/api"
	"net"
	"syscall"
)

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
