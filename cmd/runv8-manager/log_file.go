//go:build linux && amd64

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/runv8/runv8/internal/criruntime"
	"golang.org/x/sys/unix"
)

// errLogOptionRefused marks a --log path that is refused at start like any
// other invalid option: an operator error, not an
// observation failure.
var errLogOptionRefused = errors.New("invalid --log file")

// maxLogLinks bounds the symbolic links walkLogDirectory follows on the way to
// the --log file, as the kernel bounds those it follows itself.
const maxLogLinks = 40

// openLogFile opens the --log file of options once: O_WRONLY|O_APPEND|O_CLOEXEC|
// O_NOFOLLOW, made with mode 0640 when there is none. It returns
// errLogOptionRefused for an existing file that is not a regular file, is owned
// by another UID or is writable by group or others, or a symbolic link, for one
// whose place is refused, and for a policy file under another name, which
// nothing is written to. A place is refused by the path as it is written before
// anything is opened (checkLogName), and by what is there of the way to it
// (checkLogPlace), so that a start before a directory is there answers as one
// after what is missing has been made as ordinary directories. Any other
// failure (ENOSPC, EROFS, EIO, a missing parent, a place or a policy that
// cannot be looked at) is an I/O failure: the caller logs to stderr instead and
// starts as usual, and nothing is written to the path. A Gateway follows no
// symbolic link on the way to the file, and refuses a parent directory it
// cannot open.
func openLogFile(options managerOptions) (*os.File, error) {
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
	if err := checkLogPlace(options, dirfd, filepath.Base(path)); err != nil {
		return nil, err
	}
	file, err := openLogFileAt(dirfd, filepath.Base(path), path)
	if err != nil {
		return nil, err
	}
	if err := checkLogNotPolicy(options, file); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

// checkAbsentLogPlace judges a --log whose directory cannot be opened for want
// of something on the way to it, at the place it would have if the names not yet
// there were made as ordinary directories. It answers the refusal of that place,
// else why there is no directory. Nothing is made, or opened to be written, from
// what it finds.
func checkAbsentLogPlace(options managerOptions) error {
	path := options.logPath
	dirfd, absent, err := walkLogDirectory(filepath.Dir(path))
	if err != nil {
		return &os.PathError{Op: "open", Path: filepath.Dir(path), Err: err}
	}
	defer unix.Close(dirfd)
	if err := checkLogPlace(options, dirfd, filepath.Join(absent, filepath.Base(path))); err != nil {
		return err
	}
	return &os.PathError{Op: "open", Path: filepath.Dir(path), Err: unix.ENOENT}
}

// walkLogDirectory walks the absolute path of a directory by hand, name by name,
// to where the names not yet there would be if they were made as ordinary
// directories. It returns, open, the deepest directory reached and the names
// below it that are not there. ".." takes back the last of those names, or else
// leads to the parent of the directory reached. A symbolic link is followed where it is met, at most
// maxLogLinks of them (ELOOP, as the kernel).
func walkLogDirectory(path string) (_ int, _ string, err error) {
	const flags = unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC
	at, err := unix.Open("/", flags, 0)
	if err != nil {
		return -1, "", err
	}
	// enter replaces the directory held by name below it.
	enter := func(name string) error {
		next, err := unix.Openat(at, name, flags|unix.O_NOFOLLOW, 0)
		if err == nil {
			_ = unix.Close(at)
			at = next
		}
		return err
	}
	defer func() {
		if err != nil {
			_ = unix.Close(at)
		}
	}()
	var absent []string
	target := make([]byte, unix.PathMax)
	names, links := strings.Split(path, "/"), 0
	for len(names) > 0 {
		name := names[0]
		names = names[1:]
		switch {
		case name == "" || name == ".":
			continue
		case name == ".." && len(absent) > 0:
			absent = absent[:len(absent)-1]
			continue
		case len(absent) > 0:
			absent = append(absent, name)
			continue
		case name != "..":
			n, linkErr := unix.Readlinkat(at, name, target)
			switch {
			case linkErr == nil:
				if links++; links > maxLogLinks {
					return -1, "", unix.ELOOP
				}
				followed := string(target[:n])
				names = append(strings.Split(followed, "/"), names...)
				if filepath.IsAbs(followed) {
					if err := enter("/"); err != nil {
						return -1, "", err
					}
				}
				continue
			case errors.Is(linkErr, unix.ENOENT):
				absent = append(absent, name)
				continue
			case !errors.Is(linkErr, unix.EINVAL): // EINVAL: not a link
				return -1, "", linkErr
			}
		}
		if err := enter(name); err != nil {
			return -1, "", err
		}
	}
	return at, filepath.Join(absent...), nil
}

// checkLogNotPolicy refuses the opened --log file when it is one of policyFiles
// under whatever name.
func checkLogNotPolicy(options managerOptions, file *os.File) error {
	var opened, policy unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &opened); err != nil {
		return &os.PathError{Op: "fstat", Path: file.Name(), Err: err}
	}
	for _, name := range policyFiles(options) {
		switch err := unix.Stat(name, &policy); {
		case errors.Is(err, unix.ENOENT):
			// There is none: one made later under the name was refused by name.
		case err != nil:
			return &os.PathError{Op: "stat", Path: name, Err: err}
		case policy.Dev == opened.Dev && policy.Ino == opened.Ino:
			return logIsPolicy(options)
		}
	}
	return nil
}

func logIsPolicy(options managerOptions) error {
	return fmt.Errorf("%w: --log %s is a policy file, %w", errLogOptionRefused, options.logPath, errReservedName)
}

// logDirectories are the directories whose files the program keeps under names
// of its own: the runtime directory, for a Gateway that of its placement
// Manager, and those the units give the other Managers.
func logDirectories(options managerOptions) []string {
	directories := []string{options.runtimeDir}
	for _, other := range append([]string{options.placementDir}, prestartDirectories...) {
		if other != "" && !slices.Contains(directories, other) {
			directories = append(directories, other)
		}
	}
	return directories
}

// checkLogName judges the --log path as it is written.
func checkLogName(options managerOptions) error {
	for _, policy := range policyFiles(options) {
		if options.logPath == policy || pathWithin(policy, options.logPath) {
			return logIsPolicy(options)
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

// checkLogPlace judges the place of the --log file, named inside below the
// directory open as dirfd: whether it is one of policyFiles, or one of
// logDirectories or below it, under whatever name that directory was reached.
func checkLogPlace(options managerOptions, dirfd int, inside string) error {
	directory, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", dirfd))
	if err != nil {
		return err
	}
	// What is judged below is the pathname: it has to name the open directory.
	var held, named unix.Stat_t
	if err := unix.Fstat(dirfd, &held); err != nil {
		return &os.PathError{Op: "fstat", Path: directory, Err: err}
	}
	if err := unix.Stat(directory, &named); err != nil {
		return &os.PathError{Op: "stat", Path: directory, Err: err}
	}
	if held.Dev != named.Dev || held.Ino != named.Ino {
		return fmt.Errorf("the directory of --log is no longer at %s", directory)
	}
	for _, policy := range policyFiles(options) {
		name, below, err := nameBelow(directory, inside, filepath.Dir(policy))
		if err != nil {
			return err
		}
		if base := filepath.Base(policy); below && (name == base || pathWithin(base, name)) {
			return logIsPolicy(options)
		}
	}
	for _, root := range logDirectories(options) {
		name, below, err := nameBelow(directory, inside, root)
		if err != nil {
			return err
		}
		if below {
			if err := checkLogInDirectory(options, root, name); err != nil {
				return err
			}
		}
	}
	return nil
}

// nameBelow answers the name, relative to path, of the file named inside below
// directory, when it is at path or below it. path need not be there: the two are
// compared at the nearest of path and its parents that is, with directory and
// its parents, by the directories they are.
func nameBelow(directory, inside, path string) (string, bool, error) {
	there, rest := path, "."
	var wanted unix.Stat_t
	for {
		err := unix.Stat(there, &wanted)
		if err == nil {
			break
		}
		if !errors.Is(err, unix.ENOENT) || there == string(filepath.Separator) {
			return "", false, &os.PathError{Op: "stat", Path: there, Err: err}
		}
		there, rest = filepath.Dir(there), filepath.Join(filepath.Base(there), rest)
	}
	for name, at := inside, directory; ; {
		var st unix.Stat_t
		if err := unix.Stat(at, &st); err != nil {
			return "", false, &os.PathError{Op: "stat", Path: at, Err: err}
		}
		if st.Dev == wanted.Dev && st.Ino == wanted.Ino {
			relative, err := filepath.Rel(rest, name)
			if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
				return "", false, err
			}
			return relative, true, nil
		}
		if at == string(filepath.Separator) {
			return "", false, nil
		}
		name, at = filepath.Join(filepath.Base(at), name), filepath.Dir(at)
	}
}

// checkLogInDirectory judges a --log at the name inside root, one of
// logDirectories, "." for root itself. A Manager that empties its runtime
// directory at start keeps no log there, and nor does a Gateway in its own. In
// a placement Manager's directory, and in another Manager's, a log keeps off the
// names used there: the directory's own, the socket, the policy and the names
// every layout reserves, as a single Manager uses the same directory.
func checkLogInDirectory(options managerOptions, root, inside string) error {
	socket, policy := options.managerSocket, options.policyFile
	switch {
	case root != options.runtimeDir:
		// Another Manager's, with the names its unit gives.
		socket, policy = filepath.Join(root, "manager.sock"), filepath.Join(root, prestartPolicyName)
	case !options.placement:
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
	if reservedRuntimeName(top, layoutsAll) || top == criruntime.MarkerDirectory ||
		prestartReplaces(named, false) || overlaps(socket) || overlaps(policy) {
		return fmt.Errorf("%w: --log must not use %s in %s, %w", errLogOptionRefused, inside, root, errReservedName)
	}
	return nil
}

func openLogFileAt(dirfd int, name, path string) (*os.File, error) {
	const flags = unix.O_WRONLY | unix.O_APPEND | unix.O_CLOEXEC | unix.O_NOFOLLOW
	var before, after unix.Stat_t
	// Made here, or else opened as the file that is there, which is judged.
	fd, err := unix.Openat(dirfd, name, flags|unix.O_CREAT|unix.O_EXCL, 0o640)
	created := err == nil
	if errors.Is(err, unix.EEXIST) {
		if err := unix.Fstatat(dirfd, name, &before, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return nil, &os.PathError{Op: "lstat", Path: path, Err: err}
		}
		if err := checkLogFile(&before); err != nil {
			return nil, err
		}
		// Without waiting for a reader, should a FIFO have taken the name.
		fd, err = unix.Openat(dirfd, name, flags|unix.O_NONBLOCK, 0)
	}
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, fmt.Errorf("%w: a symbolic link", errLogOptionRefused)
		}
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	// The umask does not decide the mode of a file made here.
	if created {
		if err := unix.Fchmod(fd, 0o640); err != nil {
			_ = unix.Close(fd)
			return nil, &os.PathError{Op: "fchmod", Path: path, Err: err}
		}
	}
	if err := unix.Fstat(fd, &after); err != nil {
		_ = unix.Close(fd)
		return nil, &os.PathError{Op: "fstat", Path: path, Err: err}
	}
	if !created && (after.Dev != before.Dev || after.Ino != before.Ino) {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("%w: replaced while opened", errLogOptionRefused)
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
