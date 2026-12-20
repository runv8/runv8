//go:build linux && amd64

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

// errLogOptionRefused marks a --log path that is refused at start like any
// other invalid option: an operator error, not an
// observation failure.
var errLogOptionRefused = errors.New("invalid --log file")

// openLogFile opens the --log file once: O_WRONLY|O_APPEND|O_CREAT|O_CLOEXEC|
// O_NOFOLLOW, mode 0640 when it creates it. It returns errLogOptionRefused
// for an existing file that is not a regular file, is owned by another UID or
// is writable by group or others, or a symbolic link. Any other failure of the
// first open (ENOSPC, EROFS, EIO, a missing parent) is an I/O failure: the
// caller logs to stderr instead and starts as usual.
func openLogFile(path string) (*os.File, error) {
	return openLogFileAt(unix.AT_FDCWD, path, path)
}

func openGatewayLogFile(path string) (*os.File, error) {
	fd, err := openAbsoluteDirectoryNoFollow(filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("%w: cannot open parent directory: %v", errLogOptionRefused, err)
	}
	defer unix.Close(fd)
	return openLogFileAt(fd, filepath.Base(path), path)
}

func openLogFileAt(dirfd int, name, path string) (*os.File, error) {
	var before unix.Stat_t
	exists := false
	if err := unix.Fstatat(dirfd, name, &before, unix.AT_SYMLINK_NOFOLLOW); err == nil {
		exists = true
		if err := checkLogFile(&before); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, unix.ENOENT) {
		return nil, &os.PathError{Op: "lstat", Path: path, Err: err}
	}
	fd, err := unix.Openat(dirfd, name, unix.O_WRONLY|unix.O_APPEND|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0o640)
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, fmt.Errorf("%w: a symbolic link", errLogOptionRefused)
		}
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	var after unix.Stat_t
	if err := unix.Fstat(fd, &after); err != nil {
		_ = unix.Close(fd)
		return nil, &os.PathError{Op: "fstat", Path: path, Err: err}
	}
	if exists && (after.Dev != before.Dev || after.Ino != before.Ino) {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("%w: replaced while opened", errLogOptionRefused)
	}
	if !exists {
		if err := unix.Fchmod(fd, 0o640); err != nil {
			_ = unix.Close(fd)
			return nil, &os.PathError{Op: "fchmod", Path: path, Err: err}
		}
		after.Mode = after.Mode&^0o7777 | 0o640
	}
	if err := checkLogFile(&after); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func checkLogFile(stat *unix.Stat_t) error {
	switch {
	case stat.Mode&unix.S_IFMT == unix.S_IFLNK:
		return fmt.Errorf("%w: a symbolic link", errLogOptionRefused)
	case stat.Mode&unix.S_IFMT != unix.S_IFREG:
		return fmt.Errorf("%w: not a regular file", errLogOptionRefused)
	case int(stat.Uid) != os.Geteuid():
		return fmt.Errorf("%w: owned by another user", errLogOptionRefused)
	case stat.Mode&0o022 != 0:
		return fmt.Errorf("%w: writable by group or others", errLogOptionRefused)
	}
	return nil
}

// logOpenErrno is the errno of an I/O failure of the first open.
func logOpenErrno(err error) syscall.Errno {
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	return 0
}
