package wiring

import (
	"context"
	"errors"
	"fmt"
	"time"

	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/records/placement"
	"github.com/runv8/runv8/internal/adapters/roles/manager"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

func gatewayActivationHandler(lifetime context.Context, generation string, identity managerControlSocketIdentity, leases *placement.GatewayLeases, server *manager.IPCServer) placement.GatewayActivationHandler {
	return func(a placement.GatewayActivation, fds []int) (err error) {
		owned := true
		defer func() {
			if owned {
				for _, fd := range fds {
					_ = unix.Close(fd)
				}
			}
		}()
		assignment := a.Assignment
		if assignment.GatewayGeneration != generation || assignment.SocketPath != identity.Path || assignment.SocketDev != identity.Device || assignment.SocketIno != identity.Inode {
			return errors.New("gateway activation target mismatch")
		}
		lease, err := leases.Stage(a, fds)
		if err != nil {
			return err
		}
		owned = false
		committed := false
		defer func() {
			if !committed {
				err = errors.Join(err, lease.Abort())
			}
		}()
		if a.HasHTTPFD {
			if err := validateGatewayHTTPFD(fds[1]); err != nil {
				return err
			}
		}
		ctx, cancel := context.WithDeadline(lifetime, time.Unix(0, a.ExpiryUnixNano))
		defer cancel()
		called := false
		commitOK := false
		err = server.ActivateAssignedSandbox(ctx, api.BootstrapEnsureTaskServiceRequest{
			SandboxID: assignment.SandboxID, BundleDir: a.BundleDir, LogLevel: a.LogLevel,
			RuntimeHandler: a.RuntimeHandler, GatewayAssignmentID: assignment.AssignmentID,
			GatewayGeneration: assignment.GatewayGeneration,
		}, manager.Decision{Group: a.HostGroup, ByImage: a.ByImage}, func(loaded bundle.Bundle) error {
			if loaded.Identity.ConfigSHA256 != a.ConfigSHA256 || a.HasHTTPFD != (loaded.NetworkNSPath != "") {
				return errors.New("gateway activation bundle mismatch")
			}
			if !a.HasHTTPFD {
				return nil
			}
			socketNS, err := unix.IoctlRetInt(fds[1], unix.SIOCGSKNS)
			if err != nil {
				return fmt.Errorf("inspect socket network namespace: %w", err)
			}
			defer unix.Close(socketNS)
			podNS, err := unix.Open(loaded.NetworkNSPath, unix.O_RDONLY|unix.O_CLOEXEC, 0)
			if err != nil {
				return fmt.Errorf("open pod network namespace: %w", err)
			}
			defer unix.Close(podNS)
			var socketStat, podStat unix.Stat_t
			if err := unix.Fstat(socketNS, &socketStat); err != nil {
				return err
			}
			if err := unix.Fstat(podNS, &podStat); err != nil {
				return err
			}
			if socketStat.Dev != podStat.Dev || socketStat.Ino != podStat.Ino {
				return errors.New("gateway HTTP network namespace mismatch")
			}
			return nil
		}, func() {
			called = true
			commitOK = lease.Commit()
			committed = true
		})
		if err != nil {
			return err
		}
		if !called || !commitOK {
			return errors.New("gateway lease was not committed")
		}
		return nil
	}
}

func validateGatewayHTTPFD(fd int) error {
	for _, check := range []struct{ option, want int }{
		{unix.SO_TYPE, unix.SOCK_STREAM},
		{unix.SO_PROTOCOL, unix.IPPROTO_TCP},
		{unix.SO_ACCEPTCONN, 0},
	} {
		value, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, check.option)
		if err != nil || value != check.want {
			return fmt.Errorf("invalid gateway HTTP socket option %d", check.option)
		}
	}
	addr, err := unix.Getsockname(fd)
	if err != nil {
		return fmt.Errorf("inspect gateway HTTP socket: %w", err)
	}
	switch addr := addr.(type) {
	case *unix.SockaddrInet4:
		if addr.Port == 8080 {
			return nil
		}
	case *unix.SockaddrInet6:
		if addr.Port == 8080 {
			return nil
		}
	}
	return errors.New("gateway HTTP socket must be bound to TCP port 8080")
}
