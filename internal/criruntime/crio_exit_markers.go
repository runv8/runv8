package criruntime

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// MarkerDirectory is the name, in the directory the markers are kept in, of the
// directory of markers. It has a directory for each run of a Manager that made
// markers: the run's boot ID, or GatewayRun for a Gateway, whose markers are in
// the placement Manager's runtime directory and so outlive it. Every access goes
// through descriptors of these directories, which belong to this user alone.
//
// A Manager holds an exclusive flock of its run's directory from before its
// first marker until its process ends. So whoever else takes that lock, and
// finds the directory still at its name, knows that whoever left a marker there
// has ended, and no more: the directory can be that of a run which has only just
// made it, still empty and not yet locked, and a child which was forked and has
// not run its program yet can keep the lock a while after the process.
const MarkerDirectory = "crio-exits"

// GatewayRun names the run of one invocation of a Gateway instance.
func GatewayRun(instance, invocation string) string { return instance + "." + invocation }

// SplitGatewayRun reports whether run is a Gateway's, and names its instance and
// invocation.
func SplitGatewayRun(run string) (instance, invocation string, ok bool) {
	instance, invocation, ok = strings.Cut(run, ".")
	if !ok || !isRunID(instance) || !isRunID(invocation) {
		return "", "", false
	}
	return instance, invocation, true
}

// isRunID reports whether value is 32 lowercase hexadecimal digits, as a boot
// ID, a Gateway instance and an invocation ID are.
func isRunID(value string) bool {
	return len(value) == 32 && strings.Trim(value, "0123456789abcdef") == ""
}

// ErrNotMarker is an entry in a run's directory that is not a marker. It stays
// where it is and nothing is told of it.
var ErrNotMarker = errors.New("not a marker of a container's exit")

// ExitMarkers is MarkerDirectory, held open.
type ExitMarkers struct{ fd int }

// OpenExitMarkers opens the MarkerDirectory of the directory open as rootFD,
// making it when it is not there.
func OpenExitMarkers(rootFD int) (*ExitMarkers, error) {
	fd, err := openOwnDirectory(rootFD, MarkerDirectory, true)
	if err != nil {
		return nil, err
	}
	return &ExitMarkers{fd: fd}, nil
}

func (s *ExitMarkers) Close() error { return unix.Close(s.fd) }

// openOwnDirectory opens the directory name in the one open as parentFD, which
// only this user may use: no symlink is followed and no mount crossed.
func openOwnDirectory(parentFD int, name string, create bool) (int, error) {
	failed := func(op string, err error) (int, error) {
		return -1, &os.PathError{Op: op, Path: name, Err: err}
	}
	if create {
		if err := unix.Mkdirat(parentFD, name, 0o700); err != nil && !errors.Is(err, unix.EEXIST) {
			return failed("mkdir", err)
		}
	}
	fd, err := unix.Openat2(parentFD, name, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return failed("open", err)
	}
	var st unix.Stat_t
	err = unix.Fstat(fd, &st)
	switch {
	case err != nil:
	case st.Mode&^(unix.S_ISGID|0o700) != unix.S_IFDIR || st.Uid != uint32(os.Geteuid()):
		err = errors.New("not a private directory of this user")
	case st.Mode != unix.S_IFDIR|0o700:
		// The umask took something away when it was made, or the parent directory
		// gave it its setgid bit, by this process or by one that ended before it
		// got here.
		err = unix.Fchmod(fd, 0o700)
	}
	if err != nil {
		_ = unix.Close(fd)
		return failed("open", err)
	}
	return fd, nil
}

// listAt returns the names in the directory open as dirFD, from its start.
func listAt(dirFD int) ([]string, error) {
	fd, err := unix.Openat(dirFD, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	directory := os.NewFile(uintptr(fd), MarkerDirectory)
	defer directory.Close()
	return directory.Readdirnames(-1)
}

// stillAt reports whether name, in the directory open as parentFD, is still the
// directory open as fd.
func stillAt(parentFD int, name string, fd int) (bool, error) {
	var held, named unix.Stat_t
	if err := unix.Fstat(fd, &held); err != nil {
		return false, &os.PathError{Op: "stat", Path: name, Err: err}
	}
	err := unix.Fstatat(parentFD, name, &named, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, &os.PathError{Op: "stat", Path: name, Err: err}
	}
	return held.Dev == named.Dev && held.Ino == named.Ino, nil
}

// lockOwnRun makes the directory of the run of this process and locks it. The
// descriptor is a plain number, and nothing in this process closes it. It waits
// for a teller that looks at the new directory, which may also remove it as
// empty.
func (s *ExitMarkers) lockOwnRun(run string) (int, error) {
	// Of a directory with another name nothing would ever be told.
	if !isRun(run) {
		return -1, fmt.Errorf("%q is not the name of a run", run)
	}
	for {
		fd, err := openOwnDirectory(s.fd, run, true)
		if errors.Is(err, unix.ENOENT) {
			continue // removed between its making and its opening
		}
		if err != nil {
			return -1, err
		}
		if err = unix.Flock(fd, unix.LOCK_EX); err != nil {
			err = &os.PathError{Op: "flock", Path: run, Err: err}
		}
		same := false
		if err == nil {
			same, err = stillAt(s.fd, run, fd)
		}
		var names []string
		if same {
			names, err = listAt(fd)
		}
		if err == nil && len(names) > 0 {
			err = fmt.Errorf("the directory of the markers of this run, %s, is not empty", run)
		}
		if err == nil && same {
			return fd, nil
		}
		_ = unix.Close(fd)
		if err != nil {
			return -1, err
		}
	}
}

// visit does work on the directory of run, a run that has ended: it takes the
// run's lock without waiting, and removes the directory if work left it empty.
// Every look at another run's markers goes through here. busy is a run that is
// going, or one another teller works on. gone is a run with no directory, now
// or once work was done.
func (s *ExitMarkers) visit(run string, work func(runFD int) error) (busy, gone bool, err error) {
	fd, err := openOwnDirectory(s.fd, run, false)
	if errors.Is(err, unix.ENOENT) {
		return false, true, nil
	}
	if err != nil {
		return false, false, err
	}
	// Closing gives the lock up.
	defer unix.Close(fd)
	err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return true, false, nil
	}
	if err != nil {
		return false, false, &os.PathError{Op: "flock", Path: run, Err: err}
	}
	if same, err := stillAt(s.fd, run, fd); !same || err != nil {
		return false, err == nil, err
	}
	err = work(fd)
	switch rmErr := unix.Unlinkat(s.fd, run, unix.AT_REMOVEDIR); {
	case rmErr == nil || errors.Is(rmErr, unix.ENOENT):
		return false, true, err
	case !errors.Is(rmErr, unix.ENOTEMPTY):
		return false, false, errors.Join(err, &os.PathError{Op: "rmdir", Path: run, Err: rmErr})
	}
	return false, false, err
}

// isRun reports whether name is that of a run: a boot ID or a GatewayRun.
func isRun(name string) bool {
	_, _, gateway := SplitGatewayRun(name)
	return gateway || isRunID(name)
}

// Runs returns the names of the runs that have a directory.
func (s *ExitMarkers) Runs() ([]string, error) {
	names, err := listAt(s.fd)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(names, func(name string) bool { return !isRun(name) }), nil
}

// againSuffix ends the name of the second file of a Create's marker.
const againSuffix = ".again"

// markerID returns the container ID in a marker's name,
// <id>@<owner session>.<create sequence>.
func markerID(name string) (string, bool) {
	id, rest, ok := strings.Cut(name, "@")
	owner, sequence, dotted := strings.Cut(rest, ".")
	n, err := strconv.ParseUint(sequence, 10, 64)
	if !ok || !dotted || !isName(id) || !isName(owner) || err != nil || n == 0 || strconv.FormatUint(n, 10) != sequence {
		return "", false
	}
	return id, true
}

// againID returns the container ID in the name of a second file, and the name of
// the marker it belongs to.
func againID(name string) (id, marker string, ok bool) {
	marker, ok = strings.CutSuffix(name, againSuffix)
	if !ok {
		return "", "", false
	}
	id, ok = markerID(marker)
	return id, marker, ok
}

// isName reports whether value is spelled as a task ID and an owner session are
// (fsguard.ValidID, which this package cannot import).
func isName(value string) bool {
	return value != "" && len(value) <= 128 && strings.Trim(value, "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_-") == ""
}

// checkMarker answers ErrNotMarker unless the entry name of the run open as
// runFD is as createMarker makes a marker, whatever the umask took from its mode.
func checkMarker(runFD int, name string) error {
	if _, ok := markerID(name); !ok {
		return fmt.Errorf("%q: %w", name, ErrNotMarker)
	}
	var st unix.Stat_t
	if err := unix.Fstatat(runFD, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return &os.PathError{Op: "stat", Path: name, Err: err}
	}
	if st.Mode&^0o600 != unix.S_IFREG || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 || st.Size != 0 {
		return fmt.Errorf("%q: %w", name, ErrNotMarker)
	}
	return nil
}

// createMarker makes the empty file name, which must not be there. runv8 does
// not open it again, so its mode is left as the umask makes it.
func createMarker(runFD int, name string) error {
	fd, err := unix.Openat(runFD, name, unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return &os.PathError{Op: "open", Path: name, Err: err}
	}
	// The empty file is there: a failure to close it takes nothing back.
	_ = unix.Close(fd)
	return nil
}

// exitsDirectory is CRI-O's exits directory, opened for one pass of telling. err
// is why it could not be opened, which every step that needs it answers.
type exitsDirectory struct {
	fd   int
	path string
	err  error
}

func openExitsDirectory(path string) exitsDirectory {
	fd, err := unix.Open(path, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return exitsDirectory{fd: -1, path: path, err: &os.PathError{Op: "open", Path: path, Err: err}}
	}
	return exitsDirectory{fd: fd, path: path}
}

func (e exitsDirectory) close() {
	if e.err == nil {
		_ = unix.Close(e.fd)
	}
}

// tellMarker renames the marker name of the run open as runFD to its container's
// ID in exits, over what has that name there: it is that container's, and only a
// new file is an event CRI-O sees. Nothing there is opened. A directory there,
// like an exits directory that is not there or on another mount (EXDEV), is a
// failure. told is false without a failure when the marker is no longer there:
// another has told it, or it was forgotten.
func tellMarker(runFD int, name string, exits exitsDirectory) (told bool, err error) {
	id, ok := markerID(name)
	if !ok {
		return false, fmt.Errorf("%q: %w", name, ErrNotMarker)
	}
	if err = exits.err; err == nil {
		err = unix.Renameat(runFD, name, exits.fd, id)
		if err == nil {
			return true, nil
		}
	}
	var st unix.Stat_t
	if errors.Is(unix.Fstatat(runFD, name, &st, unix.AT_SYMLINK_NOFOLLOW), fs.ErrNotExist) {
		return false, nil
	}
	return false, &os.LinkError{Op: "rename", Old: name, New: filepath.Join(exits.path, id), Err: err}
}

// tellMarkers tells the exit of every marker among names, the entries of the run
// open as runFD, whose containers have all ended, and calls told with each it
// told. left counts what is to be tried again, and err is then the first
// failure. An entry that is not a marker is not counted; with nothing left, err
// names one.
func tellMarkers(runFD int, names []string, exits exitsDirectory, told func(name string)) (left int, err error) {
	var first, invalid error
	for _, name := range names {
		if _, _, second := againID(name); second {
			continue
		}
		err := checkMarker(runFD, name)
		if errors.Is(err, fs.ErrNotExist) {
			continue // gone since it was listed
		}
		done := false
		if err == nil {
			done, err = tellMarker(runFD, name, exits)
		}
		switch {
		case errors.Is(err, ErrNotMarker):
			invalid = err
		case err != nil:
			left++
			if first == nil {
				first = err
			}
		case done:
			told(name)
		}
	}
	if left > 0 {
		return left, first
	}
	return 0, invalid
}

// The waits between two attempts to tell the exits that could not be told,
// doubling from the first to the last.
const (
	tellFirstRetry = 100 * time.Millisecond
	tellLastRetry  = time.Second
)

// TellWithin tells the markers of every run that has ended, once, and tries
// again those of them that could not be told, in passes which begin within that
// long of the call. A run that is going is not waited for. The second files
// stay: a teller exchanges them.
func (s *ExitMarkers) TellWithin(exitsDir string, within time.Duration) error {
	deadline := time.Now().Add(within)
	runs, err := s.Runs()
	if err != nil {
		return err
	}
	var other error // what is not tried again
	for delay := tellFirstRetry; ; delay = min(2*delay, tellLastRetry) {
		var again []string
		var first error
		count := 0
		exits := openExitsDirectory(exitsDir)
		for _, run := range runs {
			left := 0
			_, _, err := s.visit(run, func(runFD int) error {
				names, err := listAt(runFD)
				if err != nil {
					left = 1
					return err
				}
				left, err = tellMarkers(runFD, names, exits, func(string) {})
				return err
			})
			switch {
			case left > 0:
				again, count = append(again, run), count+left
				if first == nil {
					first = err
				}
			case err != nil:
				other = errors.Join(other, err)
			}
		}
		exits.close()
		if first == nil {
			return other
		}
		// Not slept for when the next pass would be too late.
		if time.Until(deadline) > delay {
			time.Sleep(delay)
			if time.Now().Before(deadline) {
				runs = again
				continue
			}
		}
		if errors.Is(first, syscall.EXDEV) {
			first = fmt.Errorf("the exits directory is on another mount than the markers: %w", first)
		}
		return errors.Join(other, fmt.Errorf("%d containers not told to CRI-O: %w", count, first))
	}
}

// removeMarker removes the marker; one that is not there is removed already.
func removeMarker(runFD int, name string) error {
	if err := unix.Unlinkat(runFD, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return &os.PathError{Op: "unlink", Path: name, Err: err}
	}
	return nil
}
