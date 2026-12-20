//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/runv8/runv8/internal/podcgroup"
	"golang.org/x/sys/unix"
)

// ErrCgroupProbeCreate identifies failure to create the startup probe in the
// Manager's own cgroup. The error also carries the underlying syscall cause.
var ErrCgroupProbeCreate = errors.New("cgroup_handle mkdir")

// The handle operations are ordinary kernel I/O, shared by startup and
// recovery.
type cgroupHandleKernel interface {
	Mkdirat(int, string, uint32) error
	NameToHandleAt(int, string, int) (unix.FileHandle, int, error)
	OpenByHandleAt(int, unix.FileHandle, int) (int, error)
	Unlinkat(int, string, int) error
	ProcessStartTime(int) (uint64, error)
	PollPidfd([]unix.PollFd, int) (int, error)
	KillCgroup(int) error
	CgroupPopulated(context.Context, int) (bool, error)
}

type realCgroupHandleKernel struct{}

func (realCgroupHandleKernel) Mkdirat(fd int, name string, mode uint32) error {
	return unix.Mkdirat(fd, name, mode)
}
func (realCgroupHandleKernel) NameToHandleAt(fd int, name string, flags int) (unix.FileHandle, int, error) {
	return unix.NameToHandleAt(fd, name, flags)
}
func (realCgroupHandleKernel) OpenByHandleAt(fd int, h unix.FileHandle, flags int) (int, error) {
	return unix.OpenByHandleAt(fd, h, flags)
}
func (realCgroupHandleKernel) Unlinkat(fd int, name string, flags int) error {
	return unix.Unlinkat(fd, name, flags)
}
func (realCgroupHandleKernel) ProcessStartTime(pid int) (uint64, error) {
	return processStartTime(pid)
}
func (realCgroupHandleKernel) PollPidfd(fds []unix.PollFd, timeout int) (int, error) {
	return unix.Poll(fds, timeout)
}
func (realCgroupHandleKernel) KillCgroup(fd int) error {
	return writeAtFile(fd, "cgroup.kill", []byte("1"))
}
func (realCgroupHandleKernel) CgroupPopulated(ctx context.Context, fd int) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return readCgroupPopulation(fd)
}

func probeOwnCgroupHandles(mount *os.File, kernel cgroupHandleKernel) error {
	membership, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return fmt.Errorf("cgroup_handle own_cgroup: %w", err)
	}
	group, err := openProcessCgroupAt(mount, membership)
	if err != nil {
		return fmt.Errorf("cgroup_handle own_cgroup: %w", err)
	}
	defer group.Close()
	return probeCgroupHandles(group, mount, kernel)
}

// The kernel's current membership selects only the empty startup probe's
// parent. It is not a recorded process path or recovery signal authority.
func openProcessCgroupAt(mount *os.File, membership []byte) (*os.File, error) {
	path := ""
	for _, line := range strings.Split(string(membership), "\n") {
		if !strings.HasPrefix(line, "0::") {
			continue
		}
		candidate := strings.TrimPrefix(line, "0::")
		if path != "" || !filepath.IsAbs(candidate) || filepath.Clean(candidate) != candidate || strings.IndexByte(candidate, 0) >= 0 {
			return nil, ErrIdentityMismatch
		}
		path = candidate
	}
	if path == "" {
		return nil, ErrIdentityMismatch
	}
	fd, err := unix.FcntlInt(mount.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	for _, part := range strings.Split(strings.TrimPrefix(path, "/"), "/") {
		if part == "" {
			continue
		}
		next, err := unix.Openat(fd, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		_ = unix.Close(fd)
		if err != nil {
			return nil, err
		}
		fd = next
	}
	var root, group unix.Stat_t
	if err := errors.Join(unix.Fstat(int(mount.Fd()), &root), unix.Fstat(fd, &group)); err != nil || root.Dev != group.Dev {
		_ = unix.Close(fd)
		return nil, errors.Join(ErrIdentityMismatch, err)
	}
	return os.NewFile(uintptr(fd), filepath.Join(mount.Name(), path)), nil
}

func captureCgroupHandle(group *os.File, kernel cgroupHandleKernel) (*podcgroup.CGIdentity, error) {
	var stat unix.Stat_t
	if err := unix.Fstat(int(group.Fd()), &stat); err != nil {
		return nil, err
	}
	h, mount, err := kernel.NameToHandleAt(int(group.Fd()), "", unix.AT_EMPTY_PATH)
	if err != nil {
		return nil, err
	}
	identity := &podcgroup.CGIdentity{
		Device: uint64(stat.Dev), Inode: stat.Ino, MountID: mount,
		HandleType: h.Type(), Handle: append([]byte(nil), h.Bytes()...),
	}
	if !matchesCgroupHandle(identity, uint64(stat.Dev), stat.Ino) {
		return nil, ErrIdentityMismatch
	}
	return identity, nil
}

func probeCgroupHandles(root, mount *os.File, kernel cgroupHandleKernel) (result error) {
	defer func() {
		if result != nil {
			result = exitFailure(handleFailureReason(result), result)
		}
	}()
	id, err := freshSpawnID()
	if err != nil {
		return fmt.Errorf("cgroup_handle name: %w", err)
	}
	name := "probe-" + id
	if err := kernel.Mkdirat(int(root.Fd()), name, 0o700); err != nil {
		return fmt.Errorf("%w: %w", ErrCgroupProbeCreate, err)
	}
	removeAttempted := false
	defer func() {
		if !removeAttempted {
			if err := kernel.Unlinkat(int(root.Fd()), name, unix.AT_REMOVEDIR); err != nil {
				result = errors.Join(result, fmt.Errorf("cgroup_handle cleanup %s: %w", filepath.Join(root.Name(), name), err))
			}
		}
	}()
	fd, err := unix.Openat(int(root.Fd()), name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return fmt.Errorf("cgroup_handle open_probe: %w", err)
	}
	group := os.NewFile(uintptr(fd), name)
	identity, err := captureCgroupHandle(group, kernel)
	closeErr := group.Close()
	if err != nil || closeErr != nil {
		return fmt.Errorf("cgroup_handle encode: %w", errors.Join(err, closeErr))
	}
	var mountStat unix.Stat_t
	if err := unix.Fstat(int(mount.Fd()), &mountStat); err != nil || uint64(mountStat.Dev) != identity.Device {
		return fmt.Errorf("cgroup_handle mount_device: %w", errors.Join(ErrIdentityMismatch, err))
	}
	h := unix.NewFileHandle(identity.HandleType, identity.Handle)
	fd, err = kernel.OpenByHandleAt(int(mount.Fd()), h, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC)
	if err != nil {
		return fmt.Errorf("cgroup_handle decode_alive: %w", err)
	}
	var decoded unix.Stat_t
	err = unix.Fstat(fd, &decoded)
	closeErr = unix.Close(fd)
	if err != nil || closeErr != nil || uint64(decoded.Dev) != identity.Device || decoded.Ino != identity.Inode {
		return fmt.Errorf("cgroup_handle decode_alive: %w", errors.Join(ErrIdentityMismatch, err, closeErr))
	}
	removeAttempted = true
	if err := kernel.Unlinkat(int(root.Fd()), name, unix.AT_REMOVEDIR); err != nil {
		return fmt.Errorf("cgroup_handle remove %s: %w", filepath.Join(root.Name(), name), err)
	}
	fd, err = kernel.OpenByHandleAt(int(mount.Fd()), h, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC)
	if fd >= 0 {
		_ = unix.Close(fd)
	}
	if err != unix.ESTALE {
		if err == nil {
			err = ErrExitUnproven
		}
		return fmt.Errorf("cgroup_handle decode_removed: %w", err)
	}
	return nil
}
