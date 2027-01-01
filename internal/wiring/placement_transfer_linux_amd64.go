//go:build linux && amd64

package wiring

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"time"

	podfront "github.com/runv8/runv8/internal/adapters/http"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/records/placement"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/placement/domain"
	"golang.org/x/sys/unix"
)

// transferPlacement retains the caller's lock FD; its owner must close it,
// never unlock it. Both socket names are direct children of gatewayDir.
// *sent is set once the activation may have reached the Gateway: from then on
// the assignment and the lock file belong to it, not to the caller.
func transferPlacement(ctx context.Context, runtimeDir, assignmentsDir, gatewayDir, routeSocket, activationSocket string, identity gatewayIdentity, request api.BootstrapEnsureTaskServiceRequest, decision domain.Decision, netns, configSHA256 string, lockFD int, sent *bool) (result error) {
	if ctx == nil || identity.PID == 0 || identity.InvocationID == [16]byte{} {
		return errors.New("invalid gateway identity or context")
	}
	ctx, cancel := context.WithTimeout(ctx, supervisor.MaxStartupTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !filepath.IsAbs(gatewayDir) || filepath.Clean(gatewayDir) != gatewayDir || gatewayDir == "/" {
		return errors.New("invalid gateway runtime directory")
	}
	dir, err := unix.Openat2(unix.AT_FDCWD, gatewayDir, &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS})
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	if err := validatePrivateDirectoryFD(gatewayDir, dir); err != nil {
		return err
	}
	inspect := func(path string) (unix.Stat_t, error) {
		var st unix.Stat_t
		if !filepath.IsAbs(path) || filepath.Clean(path) != path || filepath.Dir(path) != gatewayDir || len(path) > 107 {
			return st, errors.New("invalid gateway socket path")
		}
		err := unix.Fstatat(dir, filepath.Base(path), &st, unix.AT_SYMLINK_NOFOLLOW)
		if err != nil {
			return st, err
		}
		if st.Mode&unix.S_IFMT != unix.S_IFSOCK || st.Mode&07777 != 0600 || st.Uid != 0 || st.Ino == 0 {
			return st, errors.New("invalid gateway socket identity")
		}
		return st, nil
	}
	route, err := inspect(routeSocket)
	if err != nil {
		return err
	}
	activation, err := inspect(activationSocket)
	if err != nil {
		return err
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unixpacket", activationSocket)
	if err != nil {
		return err
	}
	defer conn.Close()
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		return errors.New("invalid activation connection")
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return err
	}
	var peer *unix.Ucred
	var peerErr error
	if err := raw.Control(func(fd uintptr) { peer, peerErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) }); err != nil {
		return err
	}
	if peerErr != nil {
		return peerErr
	}
	if peer.Uid != 0 || peer.Pid <= 0 || uint32(peer.Pid) != identity.PID {
		return errors.New("gateway peer identity changed")
	}
	if now, err := inspect(activationSocket); err != nil || now.Dev != activation.Dev || now.Ino != activation.Ino {
		return errors.New("activation socket changed")
	}
	if now, err := inspect(routeSocket); err != nil || now.Dev != route.Dev || now.Ino != route.Ino {
		return errors.New("route socket changed")
	}
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	httpFD, err := podfront.BindPodHTTP(netns)
	if err != nil {
		return err
	}
	if httpFD != nil {
		defer httpFD.Close()
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	assignment := placement.SandboxAssignment{SandboxID: request.SandboxID, AssignmentID: hex.EncodeToString(nonce[:]), GatewayGeneration: hex.EncodeToString(identity.InvocationID[:]), SocketPath: routeSocket, SocketDev: uint64(route.Dev), SocketIno: route.Ino}
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	// Store may publish before returning a sync error; removal is guarded by
	// the full fresh assignment identity, so it cannot remove another route.
	sendAttempted := false
	defer func() {
		if !sendAttempted {
			if err := placement.RemoveSandboxAssignment(assignmentsDir, runtimeDir, lockFD, assignment); err != nil && !errors.Is(err, unix.ENOENT) && !errors.Is(err, unix.ESTALE) {
				result = errors.Join(result, fmt.Errorf("remove unpublished assignment: %w", err))
			}
		}
	}()
	if err := placement.StoreSandboxAssignment(ctx, assignmentsDir, runtimeDir, lockFD, assignment); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	if err := uc.SetDeadline(deadline); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = uc.SetDeadline(time.Now()) })
	defer stop()
	fds := []int{lockFD}
	if httpFD != nil {
		fds = append(fds, int(httpFD.Fd()))
	}
	a := placement.GatewayActivation{Assignment: assignment, BundleDir: request.BundleDir, ConfigSHA256: configSHA256, LogLevel: request.LogLevel, RuntimeHandler: request.RuntimeHandler, HostGroup: decision.Group, ByImage: decision.ByImage, ExpiryUnixNano: deadline.UnixNano(), HasHTTPFD: httpFD != nil}
	sendAttempted, err = placement.SendGatewayActivationAttempt(uc, a, fds)
	*sent = sendAttempted
	if err != nil {
		if sendAttempted {
			return fmt.Errorf("activation outcome unknown: %w", err)
		}
		return fmt.Errorf("activation send failed before write: %w", err)
	}
	buf := make([]byte, 3)
	n, _, flags, _, err := uc.ReadMsgUnix(buf, nil)
	if err != nil || flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 || string(buf[:n]) != placement.GatewayActivationACK {
		return fmt.Errorf("activation outcome unknown: invalid or missing ACK: %v", err)
	}
	return nil
}
