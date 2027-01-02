//go:build linux && amd64

package wiring

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const managerWriterLockPollInterval = 10 * time.Millisecond

type managerRuntimeWriterLock struct {
	mu           sync.Mutex
	fd           int
	runtimeDirFD int
	runtimePath  string
	runtimeDev   uint64
	runtimeIno   uint64
	closed       bool
}

// acquireManagerRuntimeWriterLock takes the writer lock of runtimeDir. While
// another process holds it, it waits until ctx ends. held is that directory
// where the caller has it open, and -1 otherwise: the lock is made in no other.
func acquireManagerRuntimeWriterLock(ctx context.Context, runtimeDir string, held int) (*managerRuntimeWriterLock, error) {
	if ctx == nil {
		return nil, errors.New("manager writer-lock context is nil")
	}
	if err := checkManagerContext(ctx); err != nil {
		return nil, err
	}
	if !cleanAbsolutePath(runtimeDir) || runtimeDir == string(os.PathSeparator) {
		return nil, errors.New("manager runtime directory path is not a clean absolute directory")
	}
	var runtimeDirFD int
	var err error
	if held >= 0 {
		runtimeDirFD, err = unix.FcntlInt(uintptr(held), unix.F_DUPFD_CLOEXEC, 3)
	} else {
		runtimeDirFD, err = openAbsoluteDirectoryNoFollow(runtimeDir)
	}
	if err != nil {
		return nil, fmt.Errorf("open manager runtime directory without following symlinks: %w", err)
	}
	if err := validatePrivateDirectoryFD(runtimeDir, runtimeDirFD); err != nil {
		_ = unix.Close(runtimeDirFD)
		return nil, err
	}
	runtimeDev, runtimeIno, err := managerDirectoryIdentity(runtimeDirFD)
	if err != nil {
		_ = unix.Close(runtimeDirFD)
		return nil, err
	}
	if err := verifyManagerDirectoryPath(runtimeDir, runtimeDirFD, runtimeDev, runtimeIno); err != nil {
		_ = unix.Close(runtimeDirFD)
		return nil, err
	}

	if err := checkManagerContext(ctx); err != nil {
		_ = unix.Close(runtimeDirFD)
		return nil, err
	}
	fd, err := openManagerWriterLockFile(runtimeDirFD)
	if err != nil {
		_ = unix.Close(runtimeDirFD)
		return nil, err
	}
	locked := false
	defer func() {
		if !locked {
			_ = unix.Close(fd)
			_ = unix.Close(runtimeDirFD)
		}
	}()
	if err := validateManagerWriterLockIdentity(runtimeDirFD, fd); err != nil {
		return nil, err
	}
	if err := checkManagerContext(ctx); err != nil {
		return nil, err
	}

	for {
		if err := checkManagerContext(ctx); err != nil {
			return nil, err
		}
		err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			locked = true
			if err := checkManagerContext(ctx); err != nil {
				_ = unix.Flock(fd, unix.LOCK_UN)
				locked = false
				return nil, err
			}
			break
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EAGAIN) {
			return nil, fmt.Errorf("acquire manager runtime writer lock: %w", err)
		}
		timer := time.NewTimer(managerWriterLockPollInterval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return nil, checkManagerContext(ctx)
		case <-timer.C:
		}
	}
	if err := validateManagerWriterLockIdentity(runtimeDirFD, fd); err != nil {
		_ = unix.Flock(fd, unix.LOCK_UN)
		locked = false
		return nil, err
	}
	if err := verifyManagerDirectoryPath(runtimeDir, runtimeDirFD, runtimeDev, runtimeIno); err != nil {
		_ = unix.Flock(fd, unix.LOCK_UN)
		locked = false
		return nil, err
	}
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
	if err != nil {
		_ = unix.Flock(fd, unix.LOCK_UN)
		locked = false
		return nil, fmt.Errorf("inspect manager writer lock descriptor flags: %w", err)
	}
	if flags&unix.FD_CLOEXEC == 0 {
		_ = unix.Flock(fd, unix.LOCK_UN)
		locked = false
		return nil, errors.New("manager writer lock descriptor is not close-on-exec")
	}
	if err := checkManagerContext(ctx); err != nil {
		_ = unix.Flock(fd, unix.LOCK_UN)
		locked = false
		return nil, err
	}
	return &managerRuntimeWriterLock{
		fd: fd, runtimeDirFD: runtimeDirFD,
		runtimePath: runtimeDir, runtimeDev: runtimeDev, runtimeIno: runtimeIno,
	}, nil
}

// lockCommonRuntimeDir takes the lock that keeps a single Manager and Gateways apart: a flock of the
// common runtime directory itself, exclusive (how is unix.LOCK_EX) for a single Manager, which empties
// that directory, and shared (unix.LOCK_SH) for a Gateway, which runs on what the placement Manager
// keeps there. It does not wait. fd is the open directory at path; the lock lasts as long as it stays
// open. It rests on the directory not being replaced by another while a process holds the lock.
func lockCommonRuntimeDir(path string, fd, how int) error {
	err := unix.Flock(fd, how|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return fmt.Errorf("the common runtime directory %s is in use: make sure that the Gateways, or the earlier Manager, have stopped: %w", path, err)
	}
	if err != nil {
		return fmt.Errorf("lock the common runtime directory %s: %w", path, err)
	}
	device, inode, err := managerDirectoryIdentity(fd)
	if err != nil {
		return err
	}
	return verifyManagerDirectoryPath(path, fd, device, inode)
}

func managerDirectoryIdentity(fd int) (uint64, uint64, error) {
	var metadata unix.Stat_t
	if err := unix.Fstat(fd, &metadata); err != nil {
		return 0, 0, fmt.Errorf("stat pinned manager runtime directory: %w", err)
	}
	if metadata.Mode&unix.S_IFMT != unix.S_IFDIR {
		return 0, 0, errors.New("pinned manager runtime path is not a directory")
	}
	return uint64(metadata.Dev), metadata.Ino, nil
}

func verifyManagerDirectoryPath(path string, pinnedFD int, device, inode uint64) error {
	if !cleanAbsolutePath(path) {
		return errors.New("manager runtime path is not a canonical absolute directory")
	}
	pinnedDevice, pinnedInode, err := managerDirectoryIdentity(pinnedFD)
	if err != nil {
		return err
	}
	if pinnedDevice != device || pinnedInode != inode {
		return errors.New("pinned manager runtime directory identity changed")
	}
	pathFD, err := openAbsoluteDirectoryNoFollow(path)
	if err != nil {
		return fmt.Errorf("reopen manager runtime path without following symlinks: %w", err)
	}
	defer unix.Close(pathFD)
	if err := validatePrivateDirectoryFD(path, pathFD); err != nil {
		return err
	}
	pathDevice, pathInode, err := managerDirectoryIdentity(pathFD)
	if err != nil {
		return err
	}
	if pathDevice != device || pathInode != inode {
		return errors.New("manager runtime pathname no longer names the locked directory")
	}
	return nil
}

// openWriterLockName opens the name of the writer lock in the directory open as
// dirFD. It refuses a name something is mounted on (EXDEV): a Manager that
// reaches the directory without that mount would lock another file.
func openWriterLockName(dirFD, flags int, mode uint64) (int, error) {
	return unix.Openat2(dirFD, managerRuntimeWriterLockName, &unix.OpenHow{
		Flags:   uint64(flags | unix.O_CLOEXEC | unix.O_NOFOLLOW),
		Mode:    mode,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
}

func openManagerWriterLockFile(runtimeDirFD int) (int, error) {
	const flags = unix.O_RDWR | unix.O_NONBLOCK
	fd, err := openWriterLockName(runtimeDirFD, flags|unix.O_CREAT|unix.O_EXCL, 0o600)
	if errors.Is(err, unix.EEXIST) {
		fd, err = openWriterLockName(runtimeDirFD, flags, 0)
	}
	if errors.Is(err, unix.EXDEV) {
		return -1, fmt.Errorf("something is mounted on %s: %w", managerRuntimeWriterLockName, err)
	}
	if err != nil {
		return -1, fmt.Errorf("open stable manager writer lock file: %w", err)
	}
	var info unix.Stat_t
	if err := unix.Fstat(fd, &info); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("stat manager writer lock file: %w", err)
	}
	if err := validateManagerWriterLockStat(&info); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	return fd, nil
}

// checkNoManagerWriter takes the writer lock of the runtime directory open as
// runtimeDirFD once, without waiting, and gives it up again: it succeeds only
// where no Manager holds that lock. It makes no file, so it fails where there is
// none.
func checkNoManagerWriter(runtimeDirFD int) error {
	fd, err := openWriterLockName(runtimeDirFD, unix.O_RDWR|unix.O_NONBLOCK, 0)
	if err != nil {
		return fmt.Errorf("open the writer lock: %w", err)
	}
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		err = fmt.Errorf("take the writer lock: %w", err)
	} else {
		err = validateManagerWriterLockIdentity(runtimeDirFD, fd)
		// Unlocked, not only closed: a child being started may still have a copy of fd.
		_ = unix.Flock(fd, unix.LOCK_UN)
	}
	_ = unix.Close(fd)
	return err
}

func validateManagerWriterLockIdentity(runtimeDirFD, fd int) error {
	var opened unix.Stat_t
	if err := unix.Fstat(fd, &opened); err != nil {
		return fmt.Errorf("stat manager writer lock descriptor: %w", err)
	}
	if err := validateManagerWriterLockStat(&opened); err != nil {
		return err
	}
	named, err := openWriterLockName(runtimeDirFD, unix.O_PATH, 0)
	if err != nil {
		return fmt.Errorf("open stable manager writer lock pathname: %w", err)
	}
	var pathInfo unix.Stat_t
	err = unix.Fstat(named, &pathInfo)
	_ = unix.Close(named)
	if err != nil {
		return fmt.Errorf("stat stable manager writer lock pathname: %w", err)
	}
	if err := validateManagerWriterLockStat(&pathInfo); err != nil {
		return err
	}
	if opened.Dev != pathInfo.Dev || opened.Ino != pathInfo.Ino {
		return errors.New("manager writer lock pathname no longer names the opened inode")
	}
	return nil
}

func validateManagerWriterLockStat(info *unix.Stat_t) error {
	if info.Mode&unix.S_IFMT != unix.S_IFREG ||
		info.Mode&0o7777 != 0o600 ||
		info.Uid != uint32(os.Geteuid()) ||
		info.Nlink != 1 {
		return errors.New("manager writer lock must be a private effective-UID-owned regular 0600 file with one link")
	}
	return nil
}

func (lock *managerRuntimeWriterLock) Close() error {
	if lock == nil {
		return nil
	}
	lock.mu.Lock()
	if lock.closed {
		lock.mu.Unlock()
		return nil
	}
	lock.closed = true
	fd, runtimeDirFD := lock.fd, lock.runtimeDirFD
	lock.fd, lock.runtimeDirFD = -1, -1
	lock.runtimePath, lock.runtimeDev, lock.runtimeIno = "", 0, 0
	lock.mu.Unlock()

	var closeErr error
	// The directory first, which gives up a single Manager's lock on it
	// (lockCommonRuntimeDir): the next one waits for the writer lock and then
	// takes that one without waiting.
	if runtimeDirFD >= 0 {
		if err := unix.Close(runtimeDirFD); err != nil {
			closeErr = fmt.Errorf("close pinned manager runtime directory: %w", err)
		}
	}
	if fd >= 0 {
		if err := unix.Flock(fd, unix.LOCK_UN); err != nil && closeErr == nil {
			closeErr = fmt.Errorf("release manager runtime writer lock: %w", err)
		}
		if err := unix.Close(fd); err != nil && closeErr == nil {
			closeErr = fmt.Errorf("close manager runtime writer lock: %w", err)
		}
	}
	return closeErr
}
