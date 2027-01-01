// Package placement contains primitives for sandbox placement.
package placement

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"golang.org/x/sys/unix"
)

// sandboxLockAttempts bounds how often a caller reopens a lock file that was
// replaced between its open and its name check.
const sandboxLockAttempts = 4

// lockNameChanged reports that a lock file was unlinked or replaced after it
// was opened. The caller reopens it: the file is then either new or gone.
func lockNameChanged(err error) bool {
	return errors.Is(err, unix.ESTALE) || errors.Is(err, unix.ENOENT)
}

// contextEnded is ctx.Err with the deadline looked at too: it can have passed
// before its timer closed Done.
func contextEnded(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// AcquireSandboxPublicationLock serializes address publication and retirement
// for a sandbox. Close the returned file to release the lock. The lock is a
// flock on the sandbox's assignment record itself, so it has no file of its own
// to create or remove: the retirement removes the record while holding the
// lock, and a waiter then finds the name gone. ENOENT means the sandbox has no
// assignment (any more).
func AcquireSandboxPublicationLock(ctx context.Context, path, root, sandboxID string) (*os.File, error) {
	if ctx == nil {
		return nil, errors.New("sandbox publication lock context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir, _, err := sandboxLockDir(path, root, sandboxID)
	if err != nil {
		return nil, err
	}
	defer unix.Close(dir)
	name := sandboxID + ".assignment"
	for attempt := 1; ; attempt++ {
		fd, err := openRecord(dir, name, unix.O_RDONLY)
		if err != nil {
			return nil, err
		}
		f := os.NewFile(uintptr(fd), name)
		err = waitSandboxLock(ctx, dir, name, f)
		if err == nil {
			return f, nil
		}
		f.Close()
		if attempt >= sandboxLockAttempts || !lockNameChanged(err) {
			return nil, err
		}
	}
}

// waitSandboxLock polls for the lock while ctx has not ended, and does not give
// it once ctx has.
func waitSandboxLock(ctx context.Context, dir int, name string, f *os.File) error {
	for {
		if err := contextEnded(ctx); err != nil {
			return err
		}
		err := checkSandboxLock(dir, name, int(f.Fd()))
		if err == nil {
			return contextEnded(ctx)
		}
		if !errors.Is(err, unix.EAGAIN) {
			return err
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// takeSandboxLock is waitSandboxLock, but takes a lock that is free even when ctx
// has ended.
func takeSandboxLock(ctx context.Context, dir int, name string, f *os.File) error {
	if err := checkSandboxLock(dir, name, int(f.Fd())); !errors.Is(err, unix.EAGAIN) {
		return err
	}
	return waitSandboxLock(ctx, dir, name, f)
}

// AcquireSandboxLock opens, creating it if absent, and exclusively locks the
// named sandbox lock under path, which must be within the private root. A new
// assignment calls it. The caller owns the returned FD and releases its
// reference by closing it; it must never explicitly unlock it.
// A caller that gives the lock up while the
// sandbox has no assignment calls ReleaseUnassignedSandboxLock first. ctx's
// time is looked at before each open that can make the file, the first and every
// later one.
func AcquireSandboxLock(ctx context.Context, path, root, sandboxID string) (int, error) {
	dir, name, err := sandboxLockDir(path, root, sandboxID)
	if err != nil {
		return -1, err
	}
	defer unix.Close(dir)
	for attempt := 1; ; attempt++ {
		if err := contextEnded(ctx); err != nil {
			return -1, err
		}
		fd, err := openRecord(dir, name, unix.O_RDWR|unix.O_CREAT)
		if err != nil {
			return -1, err
		}
		if err = checkSandboxLock(dir, name, fd); err == nil {
			return fd, nil
		}
		unix.Close(fd)
		if attempt >= sandboxLockAttempts || !lockNameChanged(err) {
			return -1, err
		}
	}
}

// AcquireExistingSandboxLock locks a sandbox lock that must already exist.
// ENOENT means the sandbox is gone.
func AcquireExistingSandboxLock(path, root, sandboxID string) (int, error) {
	dir, name, err := sandboxLockDir(path, root, sandboxID)
	if err != nil {
		return -1, err
	}
	defer unix.Close(dir)
	for attempt := 1; ; attempt++ {
		fd, err := openRecord(dir, name, unix.O_RDWR)
		if err != nil {
			return -1, err
		}
		if err = checkSandboxLock(dir, name, fd); err == nil {
			return fd, nil
		}
		unix.Close(fd)
		if attempt >= sandboxLockAttempts || !lockNameChanged(err) {
			return -1, err
		}
	}
}

// AcceptSandboxLock validates and locks fd, which must come from an authenticated
// sender holding the same open file description. On success the caller owns fd;
// on error ownership remains with the caller, who must close it even if a
// validation step after flock fails. A successful flock cannot by itself prove
// that the sender previously held the lock.
func AcceptSandboxLock(path, root, sandboxID string, fd int) error {
	dir, name, err := sandboxLockDir(path, root, sandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	return checkSandboxLock(dir, name, fd)
}

// ReleaseUnassignedSandboxLock is for the holder of the sandbox lock (lockFD)
// that gives it up without an assignment behind it: the lock file goes before
// the descriptor is closed, so a failed Create leaves nothing behind. It keeps
// the file when an assignment exists, and never removes a file that has been
// replaced.
func ReleaseUnassignedSandboxLock(path, root, sandboxID string, lockFD int) error {
	dir, _, err := sandboxLockDir(path, root, sandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	if _, err := LoadSandboxAssignment(path, root, sandboxID); err == nil {
		return nil
	} else if !errors.Is(err, unix.ENOENT) {
		return err
	}
	return unlinkSandboxLock(dir, sandboxID, lockFD)
}

// unlinkSandboxLock removes the sandbox lock file while the caller holds it.
func unlinkSandboxLock(dir int, sandboxID string, lockFD int) error {
	err := unlinkHeldFile(dir, sandboxID+".lock", lockFD)
	if syncErr := unix.Fsync(dir); err == nil {
		err = syncErr
	}
	return err
}

// unlinkHeldFile unlinks name only while it still names the regular file fd
// holds.
func unlinkHeldFile(dir int, name string, fd int) error {
	var held, named unix.Stat_t
	if err := unix.Fstat(fd, &held); err != nil {
		return err
	}
	if err := unix.Fstatat(dir, name, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return err
	}
	if held.Dev != named.Dev || held.Ino != named.Ino || named.Mode&unix.S_IFMT != unix.S_IFREG || named.Nlink != 1 {
		return fmt.Errorf("sandbox lock name changed: %w", unix.ESTALE)
	}
	if err := unix.Unlinkat(dir, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}
	return nil
}

func sandboxLockDir(path, root, id string) (int, string, error) {
	if os.Geteuid() != 0 || !fsguard.ValidID(id) {
		return -1, "", unix.EINVAL
	}
	dir, err := privatedir.Open(path, root)
	return dir, id + ".lock", err
}

func checkSandboxLock(dir int, name string, fd int) error {
	st, err := sandboxLockStat(fd)
	if err != nil {
		return err
	}
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return err
	}
	return checkRecordName(dir, name, st)
}

func sandboxLockStat(fd int) (st unix.Stat_t, err error) {
	if err := unix.Fstat(fd, &st); err != nil {
		return st, err
	}
	if st.Nlink == 0 {
		return st, fmt.Errorf("sandbox lock removed: %w", unix.ESTALE)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&0o7777 != 0o600 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return st, fmt.Errorf("invalid sandbox lock: %w", unix.EPERM)
	}
	return st, nil
}

func checkRecordName(dir int, name string, st unix.Stat_t) error {
	var named unix.Stat_t
	if err := unix.Fstatat(dir, name, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if st.Dev != named.Dev || st.Ino != named.Ino || named.Mode != st.Mode || named.Uid != st.Uid || named.Nlink != 1 {
		return fmt.Errorf("record name changed: %w", unix.ESTALE)
	}
	return nil
}
