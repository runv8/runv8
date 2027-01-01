package taskservice

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

func sameGatewaySocket(first, current unix.Stat_t) bool {
	return first.Ino != 0 && first.Mode&unix.S_IFMT == unix.S_IFSOCK &&
		current.Mode&unix.S_IFMT == unix.S_IFSOCK && first.Dev == current.Dev &&
		first.Ino == current.Ino && first.Uid == current.Uid && first.Uid == uint32(os.Geteuid())
}

func (s *Service) bindGatewayTaskSocket(ctx context.Context, address string) (*net.UnixListener, socketIdentity, error) {
	if s.gatewayLeases == nil {
		return nil, socketIdentity{}, errors.New("gateway socket has no assignment lease")
	}
	var listener *net.UnixListener
	var identity socketIdentity
	err := s.gatewayLeases.WithTaskSocketPublication(ctx, s.sandboxID, func(directory int, verify func() error, store func(int) error, remove func(unix.Stat_t) error) (result error) {
		if err := ctx.Err(); err != nil {
			return err
		}
		fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
		if err != nil {
			return err
		}
		transport := os.NewFile(uintptr(fd), "task socket transport")
		defer transport.Close()
		if err := unix.Fchmod(fd, 0600); err != nil {
			return err
		}
		const procFDDir = "/proc/self/fd"
		bindPath := fmt.Sprintf(procFDDir+"/%d/task.sock", directory)
		if err := unix.Bind(fd, &unix.SockaddrUnix{Name: bindPath}); err != nil {
			return err
		}
		var firstStat unix.Stat_t
		if err := unix.Fstatat(directory, "task.sock", &firstStat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return fmt.Errorf("observe bound task socket: %w", errors.Join(api.ErrUncertainCleanup, err))
		}
		if !sameGatewaySocket(firstStat, firstStat) {
			return fmt.Errorf("bound task socket identity: %w", api.ErrUncertainCleanup)
		}
		var handle *os.File
		defer func() {
			if result != nil {
				if listener != nil {
					result = errors.Join(result, listener.Close())
					listener = nil
				}
				if handle != nil {
					result = errors.Join(result, handle.Close())
				}
				if err := remove(firstStat); err != nil {
					result = errors.Join(result, fmt.Errorf("remove bound task socket: %w", errors.Join(api.ErrUncertainCleanup, err)))
				}
			}
		}()
		pathFD, err := unix.Openat(directory, "task.sock", unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return fmt.Errorf("open bound task socket: %w", err)
		}
		handle = os.NewFile(uintptr(pathFD), "task socket")
		if err := verify(); err != nil {
			return err
		}
		var held, named unix.Stat_t
		if err := unix.Fstat(pathFD, &held); err != nil {
			return err
		}
		if err := unix.Fstatat(directory, "task.sock", &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if !sameGatewaySocket(firstStat, held) || !sameGatewaySocket(firstStat, named) {
			return unix.ESTALE
		}
		// x/sys returns EOPNOTSUPP for AT_EMPTY_PATH when fchmodat2 is unavailable.
		if err := unix.Fchmodat(pathFD, "", 0600, unix.AT_EMPTY_PATH); err != nil {
			if !errors.Is(err, unix.EOPNOTSUPP) {
				return err
			}
			if err := fsguard.ChmodPinnedSocket(procFDDir, pathFD, held); err != nil {
				return fmt.Errorf("secure bound task socket permissions: %w", err)
			}
		}
		if err := unix.Fstat(pathFD, &held); err != nil {
			return err
		}
		if err := unix.Fstatat(directory, "task.sock", &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if !sameGatewaySocket(firstStat, held) || held.Mode&07777 != 0600 ||
			!sameGatewaySocket(held, named) || held.Mode != named.Mode {
			return unix.ESTALE
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := unix.Listen(fd, unix.SOMAXCONN); err != nil {
			return err
		}
		bound, err := net.FileListener(transport)
		if err != nil {
			return err
		}
		var ok bool
		listener, ok = bound.(*net.UnixListener)
		if !ok {
			_ = bound.Close()
			return errors.New("task socket listener is not Unix")
		}
		listener.SetUnlinkOnClose(false)
		if err := store(pathFD); err != nil {
			return fmt.Errorf("store task socket pin: %w", err)
		}
		if err := verify(); err != nil {
			return err
		}
		if err := unix.Fstatat(directory, "task.sock", &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if !sameGatewaySocket(firstStat, named) || named.Mode&07777 != 0600 {
			return unix.ESTALE
		}
		identity = socketIdentity{device: uint64(firstStat.Dev), inode: firstStat.Ino}
		s.address, s.socket, s.socketHandle = address, identity, handle
		return nil
	})
	if err != nil {
		return nil, socketIdentity{}, err
	}
	publishErr := ctx.Err()
	if publishErr == nil {
		publishErr = s.manager.PublishTaskServiceSocket(ctx, address, identity.device, identity.inode)
	}
	if err := publishErr; err != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), cleanupContextBudget)
		closeErr := closeTaskServiceListener(closeCtx, s, listener, nil)
		cancel()
		if closeErr == nil && !errors.Is(err, api.ErrResultUnknown) {
			_ = s.removeSocketIfSame(address, identity)
		}
		return nil, socketIdentity{}, errors.Join(err, closeErr)
	}
	return listener, identity, nil
}
