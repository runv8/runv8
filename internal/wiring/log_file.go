//go:build linux && amd64

package wiring

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// errLogOptionRefused marks a --log path that is refused at start like any
// other invalid option: an operator error, not an
// observation failure.
var errLogOptionRefused = errors.New("invalid --log file")

// errLogMoved: the file is no longer at its name.
var errLogMoved = errors.New("the --log file has another name now")

// openLogFile opens the --log file of options once, to append to it, and makes it
// with mode 0640 when there is none. It returns errLogOptionRefused for an existing file that is not a regular file, is owned
// by another UID or is writable by group or others, or a symbolic link, for one
// whose place is refused, and for a file of runv8 under another name, which
// nothing is written to. A place is refused by the path as it is written before
// anything is opened (checkLogName), and by what is there of the way to it
// (checkLogPlace), so that a start before a directory is there answers as one
// after what is missing has been made as ordinary directories. Any other
// failure (ENOSPC, EROFS, EIO, a missing parent, a place or a policy that
// cannot be looked at, a mounted file without a name) is an I/O failure: the
// caller logs to stderr instead and starts as usual, and nothing is written to
// the path. A Gateway follows no symbolic link on the way to the file, and
// refuses a parent directory it cannot open. If the startup context ends,
// startup fails.
func openLogFile(ctx context.Context, options managerOptions) (*os.File, error) {
	path := options.logPath
	if err := checkLogName(options); err != nil {
		return nil, err
	}
	var dirfd int
	var err error
	if options.gateway {
		if dirfd, err = openAbsoluteDirectoryNoFollow(filepath.Dir(path)); err != nil {
			return nil, fmt.Errorf("%w: cannot open parent directory: %v", errLogOptionRefused, err)
		}
	} else if dirfd, err = unix.Open(filepath.Dir(path), unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0); errors.Is(err, unix.ENOENT) {
		return nil, checkAbsentLogPlace(options)
	} else if err != nil {
		return nil, &os.PathError{Op: "open", Path: filepath.Dir(path), Err: err}
	}
	defer unix.Close(dirfd)
	for {
		file, err := openLogFileAt(ctx, options, dirfd)
		// EEXIST: another Manager made the file meanwhile. It is judged as one
		// that is there, and so is what a rotation left at the name.
		if !errors.Is(err, unix.EEXIST) && !errors.Is(err, errLogMoved) {
			return file, err
		}
		if err := checkManagerContext(ctx); err != nil {
			return nil, &os.PathError{Op: "open", Path: path, Err: err}
		}
	}
}

// openLogFileAt judges and opens the --log file in its directory, open as dirfd.
func openLogFileAt(ctx context.Context, options managerOptions, dirfd int) (*os.File, error) {
	path, name := options.logPath, filepath.Base(options.logPath)
	// This holds the file that is there and does not open it.
	there, err := unix.Openat(dirfd, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) {
		there = -1
	} else if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	fd := -1
	if err = checkLogPlace(options, dirfd, name, there); err == nil {
		fd, err = openJudgedLog(ctx, dirfd, name, there)
	}
	if there >= 0 {
		_ = unix.Close(there)
	}
	if errors.Is(err, errLogOptionRefused) {
		return nil, err
	}
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(fd), path), nil
}

// openJudgedLog opens the file held as there, or makes name in the directory
// open as dirfd where there is none.
func openJudgedLog(ctx context.Context, dirfd int, name string, there int) (int, error) {
	if err := checkManagerContext(ctx); err != nil {
		return -1, err
	}
	const flags = unix.O_WRONLY | unix.O_APPEND | unix.O_CLOEXEC
	var fd int
	var err error
	if there >= 0 {
		// O_NONBLOCK: it does not wait for a lease that another program holds.
		fd, err = unix.Open(fmt.Sprintf("/proc/self/fd/%d", there), flags|unix.O_NONBLOCK, 0)
	} else if fd, err = unix.Openat(dirfd, name, flags|unix.O_NOFOLLOW|unix.O_CREAT|unix.O_EXCL, 0o640); err == nil {
		// The umask does not decide its mode.
		if err = unix.Fchmod(fd, 0o640); err != nil {
			_ = unix.Close(fd)
		}
	}
	if err != nil {
		return -1, err
	}
	// Its owner and mode as they are now that it is open.
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err == nil {
		err = checkLogFile(&st)
	}
	if err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	return fd, nil
}

// checkAbsentLogPlace judges a --log whose directory cannot be opened for want
// of something on the way to it, at the place it would have if the names not yet
// there were made as ordinary directories. It answers the refusal of that place,
// else why there is no directory. Nothing is made, or opened to be written, from
// what it finds.
func checkAbsentLogPlace(options managerOptions) error {
	path := options.logPath
	dirfd, absent, err := walkPath(filepath.Dir(path))
	if err != nil {
		return &os.PathError{Op: "open", Path: filepath.Dir(path), Err: err}
	}
	defer unix.Close(dirfd)
	if err := checkLogPlace(options, dirfd, filepath.Join(absent, filepath.Base(path)), -1); err != nil {
		return err
	}
	return &os.PathError{Op: "open", Path: filepath.Dir(path), Err: unix.ENOENT}
}

func logIsConfigured(options managerOptions, path string) error {
	return fmt.Errorf("%w: --log %s is or overlaps %s, %w", errLogOptionRefused, options.logPath, path, errReservedName)
}

// logIsLinked refuses a log that can be a file of runv8 in directory.
func logIsLinked(directory string) error {
	return fmt.Errorf("%w: --log has more than one hard link, in the filesystem of %s", errLogOptionRefused, directory)
}

// logDirectories are the directories whose files the program keeps under names
// of its own: the runtime directory, that of the socket, for a Gateway that of
// its placement Manager, and those the units give the other Managers.
func logDirectories(options managerOptions) []string {
	return runtimeDirectories(options.runtimeDir, filepath.Dir(options.managerSocket), options.placementDir)
}

// checkLogName judges the --log path as it is written.
func checkLogName(options managerOptions) error {
	// Its directory can be the runtime directory of a Manager under another name.
	if base := filepath.Base(options.logPath); reservedRuntimeName(base) {
		return fmt.Errorf("%w: --log must not be named %s, %w", errLogOptionRefused, base, errReservedName)
	}
	for _, configured := range configuredPaths(options) {
		if options.logPath == configured || pathWithin(configured, options.logPath) || pathWithin(options.logPath, configured) {
			return logIsConfigured(options, configured)
		}
	}
	for _, directory := range logDirectories(options) {
		if options.logPath != directory && !pathWithin(directory, options.logPath) {
			continue
		}
		inside, err := filepath.Rel(directory, options.logPath)
		if err != nil {
			return err
		}
		if err := checkLogInDirectory(options, directory, inside); err != nil {
			return err
		}
	}
	return nil
}

// checkLogPlace judges where the --log file is: the name inside below the
// directory open as dirfd, and the file itself, held as there, or -1 for none.
// Whatever names lead there, it may not be at, above or below one of
// configuredPaths, nor have a refused name in one of logDirectories. The mounts
// are those that are there when it looks. The file may not be one that is
// configured, and a file with another hard link is refused where that can be a
// file of runv8.
func checkLogPlace(options managerOptions, dirfd int, inside string, there int) error {
	table, err := readMountTable()
	if err != nil {
		return err
	}
	at, _, err := table.placeOf(dirfd)
	if err != nil {
		return err
	}
	places := []place{{at.device, filepath.Join(at.path, inside)}}
	var file unix.Stat_t
	if there >= 0 {
		if err := unix.Fstat(there, &file); err != nil {
			return &os.PathError{Op: "fstat", Path: options.logPath, Err: err}
		}
		if err := checkLogFile(&file); err != nil {
			return err
		}
		// Without its name the count of its links says nothing of another one.
		var named unix.Stat_t
		if err := unix.Fstatat(dirfd, inside, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil && !errors.Is(err, unix.ENOENT) {
			return &os.PathError{Op: "fstatat", Path: options.logPath, Err: err}
		} else if err != nil || named.Dev != file.Dev || named.Ino != file.Ino {
			return errLogMoved
		}
		for _, configured := range configuredPaths(options) {
			var st unix.Stat_t
			if err := unix.Stat(configured, &st); err == nil && st.Dev == file.Dev && st.Ino == file.Ino {
				return logIsConfigured(options, configured)
			} else if err != nil && !errors.Is(err, unix.ENOENT) && !errors.Is(err, unix.ENOTDIR) {
				return &os.PathError{Op: "stat", Path: configured, Err: err}
			}
		}
		// Something else than its directory can be mounted on its name.
		at, _, err := table.placeOf(there)
		if err != nil {
			return err
		}
		places = append(places, at)
	}
	for i, at := range places {
		linked := i > 0 && file.Nlink > 1
		for _, configured := range configuredPaths(options) {
			names, mounts, err := table.namesBelow(configured, at)
			if err != nil {
				return err
			}
			own, _, err := table.find(configured)
			if err != nil {
				return err
			}
			_, above := relativeWithin(at.path, own.path)
			if len(names) > 0 || above && at.device == own.device {
				return logIsConfigured(options, configured)
			}
			if linked && configured == options.crioExitsDir && slices.Contains(mounts, ".") {
				return logIsLinked(configured)
			}
		}
		for _, root := range logDirectories(options) {
			names, mounts, err := table.namesBelow(root, at)
			if err != nil {
				return err
			}
			for _, name := range names {
				if err := checkLogInDirectory(options, root, name); err != nil {
					return err
				}
			}
			for _, mount := range mounts {
				if top, _, _ := strings.Cut(mount, string(filepath.Separator)); linked && (top == "." || reservedRuntimeName(top)) {
					return logIsLinked(root)
				}
			}
		}
	}
	return nil
}

// checkLogInDirectory judges a --log at the name inside root, one of
// logDirectories, "." for root itself. It keeps off the names used there: the
// directory's own, the socket, the policy and the names every layout reserves,
// as one layout can follow another in the same directory. A Manager that clears
// its runtime directory at start keeps no log directly in it either, and a
// Gateway, which starts with nothing in its own, none anywhere in it. (parseArgs
// refuses the written path of any log there; a Manager accepts another name for a
// subdirectory of the administrator's.) In the directories the units give,
// "manager.sock" is reserved whatever the socket.
func checkLogInDirectory(options managerOptions, root, inside string) error {
	socket, policy := options.managerSocket, options.policyFile
	switch {
	case root != options.runtimeDir:
		// Another Manager's, or one that can be, with the names a unit gives.
		socket, policy = filepath.Join(root, "manager.sock"), filepath.Join(root, prestartPolicyName)
	case !options.placement && (options.gateway || !strings.Contains(inside, string(filepath.Separator))):
		return fmt.Errorf("%w: --log must be outside --runtime-dir", errLogOptionRefused)
	}
	named := filepath.Join(root, inside)
	if named == root {
		return fmt.Errorf("%w: --log is the directory %s", errLogOptionRefused, root)
	}
	top, _, _ := strings.Cut(inside, string(filepath.Separator))
	overlaps := func(other string) bool {
		return named == other || pathWithin(named, other) || pathWithin(other, named)
	}
	if reservedRuntimeName(top) ||
		prestartReplaces(named, false) || overlaps(socket) || overlaps(policy) ||
		top == "manager.sock" && slices.Contains(prestartDirectories, root) {
		return fmt.Errorf("%w: --log must not use %s in %s, %w", errLogOptionRefused, inside, root, errReservedName)
	}
	return nil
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
