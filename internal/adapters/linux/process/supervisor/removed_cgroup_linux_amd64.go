//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
	"golang.org/x/sys/unix"
)

// Handles and PID incarnations cannot be reused across kernel boots. Only two
// valid boot cookies can establish this fact; missing or corrupt state cannot.
func differentKernelBoot(recorded, current string) bool {
	return validKernelBootID(recorded) && validKernelBootID(current) && recorded != current
}

func matchesCgroupHandle(identity *podcgroup.CGIdentity, device, inode uint64) bool {
	return identity != nil && identity.Device == device && identity.Inode == inode &&
		identity.Device != 0 && identity.Inode != 0 && identity.MountID > 0 && len(identity.Handle) != 0
}

func unprovenExit(reason string, cause error) (ExitMethod, error) {
	classified := exitFailure(reason, cause)
	if errors.Is(classified, ErrExitUnproven) {
		return "", classified
	}
	return "", errors.Join(ErrExitUnproven, classified)
}

// Preserve the failing operation's reason across Pod aggregation and callers,
// while keeping both the public unproven sentinel and original errno/cause.
type exitProofFailure struct {
	reason string
	cause  error
}

func (e *exitProofFailure) Error() string {
	return fmt.Sprintf("%v: %s", e.cause, e.reason)
}
func (e *exitProofFailure) Unwrap() error { return e.cause }
func exitFailure(reason string, cause error) error {
	var existing *exitProofFailure
	if errors.As(cause, &existing) && reason != "remove_failed" && reason != "not_empty_deadline" {
		return cause
	}
	return &exitProofFailure{reason: reason, cause: cause}
}

func handleFailureReason(err error) string {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "not_empty_deadline"
	case errors.Is(err, unix.EPERM):
		return "handle_eperm"
	case errors.Is(err, unix.EOPNOTSUPP):
		return "handle_eopnotsupp"
	case errors.Is(err, unix.ENOSYS):
		return "handle_enosys"
	case errors.Is(err, unix.EINVAL), errors.Is(err, ErrIdentityMismatch):
		return "handle_undecodable"
	default:
		return "handle_error"
	}
}

func pidFailureReason(err error) string {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "not_empty_deadline"
	case err == ErrExitUnproven:
		return "live_pid"
	default:
		return "pid_state_unreadable"
	}
}

// exitProven is the same-boot PID-and-handle predicate and the separate
// other-boot case. It never obtains signal authority from a recorded path.
func (s *Supervisor) exitProven(ctx context.Context, process ProcessRecord, kill bool) (ExitMethod, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return unprovenExit("not_empty_deadline", err)
	}
	if s == nil || s.state == nil || process.Validate() != nil || !validKernelBootID(s.state.kernelBootID) {
		return unprovenExit("record_corrupt", ErrIdentityMismatch)
	}
	if differentKernelBoot(process.KernelBootID, s.state.kernelBootID) {
		return ExitOtherBoot, nil
	}
	if process.CgroupDevice != s.state.mountDevice {
		return unprovenExit("other_device", ErrIdentityMismatch)
	}
	if s.state.mount == nil || s.state.handleKernel == nil ||
		!matchesCgroupHandle(process.CgroupIdentity, process.CgroupDevice, process.CgroupInode) {
		return unprovenExit("handle_undecodable", ErrIdentityMismatch)
	}
	if isDedicatedRecord(process) {
		return s.dedicatedExit(ctx, process, kill)
	}
	group, err := s.openRecordedCgroup(process.CgroupIdentity)
	if err != nil {
		// The real syscall boundary returns an errno. A joined or foreign
		// error containing ESTALE is not the exact kernel removal result.
		if err != unix.ESTALE {
			return unprovenExit(handleFailureReason(err), err)
		}
		if err := recordedProcessGone(ctx, process, s.state.handleKernel, false); err != nil {
			return unprovenExit(pidFailureReason(err), err)
		}
		return checkedExitMethod(ctx, ExitRemovedCgroup)
	}
	defer group.Close()
	if err := s.proveProcessGroupEmpty(ctx, group, kill, process.Identity()); err != nil {
		return unprovenExit("handle_error", err)
	}
	if err := recordedProcessGone(ctx, process, s.state.handleKernel, kill); err != nil {
		return unprovenExit(pidFailureReason(err), err)
	}
	if err := s.removeDecodedCgroup(group, process); err != nil {
		return unprovenExit("remove_failed", err)
	}
	return checkedExitMethod(ctx, ExitCgroupEmpty)
}

func checkedExitMethod(ctx context.Context, method ExitMethod) (ExitMethod, error) {
	if err := ctx.Err(); err != nil {
		return unprovenExit("not_empty_deadline", err)
	}
	return method, nil
}

// Keep exact syscall errors intact: callers may accept only raw ESTALE as
// removal evidence. This descriptor is never obtained from a recorded path.
func (s *Supervisor) openRecordedCgroup(identity *podcgroup.CGIdentity) (*os.File, error) {
	if s.state.mount == nil || s.state.handleKernel == nil || identity == nil ||
		!matchesCgroupHandle(identity, s.state.mountDevice, identity.Inode) {
		return nil, ErrIdentityMismatch
	}
	handle := unix.NewFileHandle(identity.HandleType, identity.Handle)
	fd, err := s.state.handleKernel.OpenByHandleAt(int(s.state.mount.Fd()), handle, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC)
	if err != nil {
		return nil, err
	}
	group := os.NewFile(uintptr(fd), "recorded-cgroup")
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil || uint64(stat.Dev) != identity.Device || stat.Ino != identity.Inode {
		group.Close()
		return nil, errors.Join(ErrIdentityMismatch, err)
	}
	return group, nil
}

func recordedProcessGone(ctx context.Context, process ProcessRecord, kernel cgroupHandleKernel, waitForExit bool) error {
	return recordedProcessGoneWithPidfdOpen(ctx, process, kernel, waitForExit, openPidfd)
}

func recordedProcessGoneWithPidfdOpen(ctx context.Context, process ProcessRecord, kernel cgroupHandleKernel, waitForExit bool, pidfdOpen func(int) (int, error)) error {
	if process.PID == 0 && process.StartTimeTicks == 0 {
		return nil // An intent whose child was never recorded.
	}
	start, err := kernel.ProcessStartTime(process.PID)
	// A proc stat file opened before task removal can fail its read with
	// ESRCH. This is PID absence; the separate cgroup proof is still required.
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ESRCH) {
		return nil
	}
	if err != nil {
		return err
	}
	if start != process.StartTimeTicks {
		return nil
	}
	fd, err := pidfdOpen(process.PID)
	if err == unix.EINVAL {
		// A reaper can detach the task's TGID between a successful proc
		// read and pidfd_open. EINVAL is not exit evidence: require a fresh
		// absence or a different PID incarnation, just as below a valid fd.
		// Same live identity, unreadable state and expired budget still fail.
		if canceled := ctx.Err(); canceled != nil {
			return errors.Join(err, canceled)
		}
		current, recheckErr := kernel.ProcessStartTime(process.PID)
		if errors.Is(recheckErr, os.ErrNotExist) || errors.Is(recheckErr, unix.ESRCH) ||
			(recheckErr == nil && current != process.StartTimeTicks) {
			return nil
		}
		if recheckErr != nil {
			return errors.Join(err, recheckErr)
		}
	}
	if errors.Is(err, unix.ESRCH) {
		return nil
	}
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	start, err = kernel.ProcessStartTime(process.PID)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ESRCH) {
		return nil
	}
	if err != nil {
		return err
	}
	if start != process.StartTimeTicks {
		return nil
	}
	poll := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	// An emptied cgroup can precede pidfd exit readiness. After our kill,
	// wait on this exact pidfd within the original cleanup budget. A removed
	// cgroup grants no new signal authority and keeps the one-shot live check.
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		timeout := 0
		if waitForExit {
			timeout = 20
		}
		if _, err := kernel.PollPidfd(poll, timeout); err != nil {
			if err == unix.EINTR {
				continue // Check the original context before retrying the wait.
			}
			return err
		}
		exited, err := pidfdExited(poll[0].Revents)
		if err != nil {
			return errors.Join(ErrExitUnproven, err)
		}
		if exited {
			return nil
		}
		if !waitForExit {
			return ErrExitUnproven
		}
	}
}

// Resolve the name from the decoded object, so a renamed cgroup is removed at
// its current name. The record's old path is never a fallback. The SpawnID
// lifecycle lock is held by callers; an external root changing this namespace
// concurrently is outside the trust model: root is trusted.
func (s *Supervisor) removeDecodedCgroup(group *os.File, process ProcessRecord) error {
	path, err := os.Readlink("/proc/self/fd/" + strconv.Itoa(int(group.Fd())))
	if err != nil {
		return err
	}
	relative, err := filepath.Rel(s.state.mount.Name(), path)
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, "../") || filepath.IsAbs(relative) {
		return ErrIdentityMismatch
	}
	parent, err := openAbsoluteDirectory(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer parent.Close()
	fd, err := unix.Openat(int(parent.Fd()), filepath.Base(path), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	var stat unix.Stat_t
	err = unix.Fstat(fd, &stat)
	_ = unix.Close(fd)
	if err != nil || uint64(stat.Dev) != process.CgroupDevice || stat.Ino != process.CgroupInode {
		return errors.Join(ErrIdentityMismatch, err)
	}
	return s.state.handleKernel.Unlinkat(int(parent.Fd()), filepath.Base(path), unix.AT_REMOVEDIR)
}
