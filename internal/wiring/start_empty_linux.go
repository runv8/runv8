//go:build linux

package wiring

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
	"github.com/runv8/runv8/internal/adapters/records/placement"
)

// startEmpty prepares the Manager to serve with no history: every task service and
// Front lives in the Manager and dies with it, containerd drops their sandboxes,
// and kubelet recreates the Pods, so nothing on disk or in the supervisor subtree
// can still be answered for. It runs after the writer lock is held and the policy
// is read. The old cgroups of the supervisor subtree are listed once, a few names
// at a time, and, before the runtime directory is wiped, each is taken up before
// more are listed: killed, and removed at once when no process is read in it, so
// that what a start that runs out of time has removed is not left for the next
// (one that ran out before removing any leaves as many). Those left are given a
// second to empty; an old Host that did not take
// the kill, or is still there after that second, can still write into it. The
// runtime directory itself, the lock file and the copies of the policy and of the
// config file stay, and so does a directory in it that runv8 does not make. Only the
// listed cgroups are ever killed: the subtree root is where this Manager starts
// its own Hosts. A cgroup that does not empty in time, or an entry that cannot
// be removed, is logged and does not fail start_empty. emptying holds, by name,
// the cgroups directly below the supervisor subtree that took cgroup.kill and
// are still being emptied in the background; the Manager's check for unknown
// populated cgroups leaves those out. A cgroup whose cgroup.kill write failed is
// not among them: its processes may go on running, so that check judges it.
// emptied, if not nil, is closed once that background work has ended, which ctx
// makes it do. startup is the context of the start: once its time has passed, no
// further cgroup of the subtree is listed or taken up and start_empty fails. The
// sandbox scopes of earlier builds are listed and taken up by the background work
// only, so that they neither hold up the start nor fail it. No released version
// made them.
func startEmpty(ctx, startup context.Context, options managerOptions, lock *managerRuntimeWriterLock, log *diaglog.Writer, scope *startupCgroup) (emptying map[string]supervisor.CgroupID, emptied <-chan struct{}, err error) {
	inTime := func() error {
		if err := checkManagerContext(startup); err != nil {
			return fmt.Errorf("start_empty: the start ran out of time emptying the cgroups of an earlier run: %w", err)
		}
		return nil
	}
	// The wipe keeps the policy file by its name there.
	if filepath.Dir(filepath.Clean(options.policyFile)) != filepath.Clean(lock.runtimePath) {
		return nil, nil, fmt.Errorf("start_empty: the policy file must sit directly in the runtime directory")
	}
	// spare reports whether the start has more time left than the rest of it
	// is given.
	spare := func() bool {
		deadline, bounded := startup.Deadline()
		return inTime() == nil && (!bounded || time.Until(deadline) > startReserve)
	}
	var found startCgroups
	var listed []*oldCgroup
	if scope.reclaim {
		if err := eachCgroup(scope.root, inTime, func(name string) {
			// The pass over listed below tries the tree again and reports any
			// read or removal that still fails.
			if cgroup, _ := found.take(startup, scope.root, filepath.Join(scope.canonical, name)); cgroup != nil {
				listed = append(listed, cgroup)
			}
		}, func(err error) {
			found.count(err, false, nil)
			fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroups not listed: %v\n", err)
		}); err != nil {
			return nil, nil, err
		}
	}
	// scopes lists the sandbox scopes of earlier builds, for the background work.
	// The dedicated Manager touches no cgroup but its own subtree: the Hosts of
	// the Pods it served are in their Pods' cgroups and are ended through the
	// journal.
	var scopes func(context.Context) []string
	if !options.dedicated {
		scopes = func(ctx context.Context) []string { return oldSandboxScopes(ctx, "/sys/fs/cgroup/kubepods.slice") }
	}
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline) && spare() && anyPopulated(startup, listed); {
		time.Sleep(10 * time.Millisecond)
	}
	var left []*oldCgroup
	emptying = make(map[string]supervisor.CgroupID)
	for _, cgroup := range listed {
		if err := inTime(); err != nil {
			return nil, nil, err
		}
		state, cause := cgroup.remove(startup)
		populated := false
		if state == nil {
			populated, state = cgroup.populated(startup)
		}
		found.count(state, populated, cgroup.killErr)
		if isCgroupDone(state) {
			cgroup.reportReplaced(state)
			continue
		}
		if state != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroup not checked: %v\n", state)
		}
		if cause != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroup tree %s not removed yet: %v\n", cgroup.path, cause)
		}
		left = append(left, cgroup)
		if cgroup.killErr == nil {
			emptying[filepath.Base(cgroup.path)] = cgroup.id
		}
	}
	found.emit(log)
	// A start out of time begins neither the background work nor the wipe.
	if err := inTime(); err != nil {
		return nil, nil, err
	}
	if len(left) > 0 || scopes != nil {
		var retryRoot *os.File
		if len(left) > 0 {
			fd, err := unix.FcntlInt(scope.root.Fd(), unix.F_DUPFD_CLOEXEC, 0)
			if err != nil {
				return nil, nil, fmt.Errorf("start_empty: retain supervisor subtree for background retry: %w", err)
			}
			retryRoot = os.NewFile(uintptr(fd), scope.canonical)
			for _, cgroup := range left {
				cgroup.root = retryRoot
			}
		}
		done := make(chan struct{})
		emptied = done
		go func() {
			defer close(done)
			if retryRoot != nil {
				defer retryRoot.Close()
			}
			retryEmptyCgroups(ctx, left, scopes, log)
		}()
	}
	// The wipe lists and removes through the directory the writer lock holds, not
	// through its pathname, which could by now name another directory.
	// removeWithinMount then works relative to that directory, follows no symlink
	// and crosses no mount below it.
	removed, failed := 0, 0
	fd, err := unix.Openat(lock.runtimeDirFD, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, emptied, fmt.Errorf("start_empty: open the runtime directory: %w", err)
	}
	directory := os.NewFile(uintptr(fd), lock.runtimePath)
	// later has task-services and assignments, when they are there: they go
	// after every other name (removeTasksAndAssignments).
	later := make(map[string]bool)
	err = eachName(startup, directory, func(name string) error {
		// The copy of the config file is this start's, published before the wipe.
		if name == managerRuntimeWriterLockName || name == filepath.Base(options.policyFile) || name == configCopyName {
			return nil
		}
		if name == "task-services" || name == "assignments" {
			later[name] = true
			return nil
		}
		// The journal stays, and so does what the earlier run left for the container
		// runtime, which is this run's to tell. A directory that runv8 does not make
		// stays too: it can be the runtime directory of another Manager.
		path := filepath.Join(lock.runtimePath, name)
		if slices.Contains(clearedDirectories, name) && !slices.Contains(options.keptNames, name) {
			if removeWithinMount(startup, fd, name, path) {
				removed++
			} else {
				failed++
			}
		} else if gone, err := removeNonDirectory(startup, fd, name); err != nil {
			failed++
			fmt.Fprintf(os.Stderr, "runv8-manager start_empty: remove %s: %v\n", path, err)
		} else if gone {
			removed++
		}
		return nil
	})
	if err == nil {
		gone, left := removeTasksAndAssignments(startup, fd, lock.runtimePath, later, options.dedicated)
		removed, failed = removed+gone, failed+left
		err = checkManagerContext(startup)
	}
	_ = directory.Close()
	if err != nil {
		return nil, emptied, fmt.Errorf("start_empty: clear the runtime directory: %w", err)
	}
	// The log has no event for the runtime entries; their counts are on stderr.
	// The counts of trees are of the supervisor subtree's: the sandbox scopes are
	// taken up in the background.
	fmt.Fprintf(os.Stderr, "runv8-manager start_empty: removed %d top-level runtime entries (%d failed), %d cgroup trees emptied, %d not checked, %d left for background retry\n", removed, failed, found.gone, found.unchecked, len(left))
	return emptying, emptied, nil
}

// removeTasksAndAssignments removes task-services and then assignments, as far
// as later has them, from the runtime directory open as runtimeFD, and counts
// which of them are gone. The order is for a start that ends part way and is
// followed by one of the Gateway layout: a Gateway's reclaim starts from the
// records in assignments, so it never reclaims a task directory without them.
// So the task directories go first, of each its task.sock before the rest (a
// socket without its probe directory is refused), and the records after them, in
// an order of their own (removeAssignments). task-services itself goes last, as
// a record names it by its inode, and stays when assignments does, which counts
// as no failure of its own.
func removeTasksAndAssignments(ctx context.Context, runtimeFD int, runtimePath string, later map[string]bool, dedicated bool) (removed, failed int) {
	count := func(gone bool) {
		if gone {
			removed++
		} else {
			failed++
		}
	}
	tasks := filepath.Join(runtimePath, "task-services")
	tasksGone, tasksEmptied := false, false
	if later["task-services"] {
		tasksGone, tasksEmptied = emptyTaskServices(ctx, runtimeFD, tasks)
	}
	assignmentsGone := true
	if later["assignments"] {
		path := filepath.Join(runtimePath, "assignments")
		if dedicated {
			assignmentsGone = removeAssignments(ctx, runtimeFD, path)
		} else {
			assignmentsGone = removeSingleAssignments(ctx, runtimeFD, runtimePath, path)
		}
		count(assignmentsGone)
	}
	switch {
	case !later["task-services"]:
	case tasksGone || !tasksEmptied:
		count(tasksGone)
	case assignmentsGone:
		count(removeWithinMount(ctx, runtimeFD, "task-services", tasks))
	}
	return removed, failed
}

// removeSingleAssignments runs under the single Manager's exclusive lock on
// the common runtime directory. The assignments directory stays when anything
// could not be removed or an earlier launcher is still publishing.
func removeSingleAssignments(ctx context.Context, runtimeFD int, root, path string) bool {
	directory, gone := openOrRemove(ctx, runtimeFD, "assignments", path)
	if directory == nil {
		return gone
	}
	defer directory.Close()
	fd := int(directory.Fd())
	emptied := placement.ClearSingleAssignments(ctx, directory, root, func(name string) bool {
		return removeWithinMount(ctx, fd, name, filepath.Join(path, name))
	}, func(name string, err error) {
		reportLeft(ctx, filepath.Join(path, name), err)
	})
	if !emptied || checkManagerContext(ctx) != nil {
		return false
	}
	if err := unlinkEmptyAssignments(runtimeFD, fd); err != nil && !errors.Is(err, unix.ENOENT) {
		reportLeft(ctx, path, err)
		return false
	}
	return true
}

func unlinkEmptyAssignments(runtimeFD, assignmentsFD int) error {
	var held, named unix.Stat_t
	if err := unix.Fstat(assignmentsFD, &held); err != nil {
		return err
	}
	if err := unix.Fstatat(runtimeFD, "assignments", &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if held.Dev != named.Dev || held.Ino != named.Ino || named.Mode&unix.S_IFMT != unix.S_IFDIR {
		return unix.ESTALE
	}
	return unix.Unlinkat(runtimeFD, "assignments", unix.AT_REMOVEDIR)
}

// removeAssignments removes assignments, whose pathname is path, from the
// directory open as runtimeFD, and reports whether it is gone. What is in it is
// listed first and then removed one name at a time in the order of
// placement.RemovalRank.
func removeAssignments(ctx context.Context, runtimeFD int, path string) bool {
	directory, gone := openOrRemove(ctx, runtimeFD, "assignments", path)
	if directory == nil {
		return gone
	}
	var names []string
	err := eachName(ctx, directory, func(name string) error {
		names = append(names, name)
		return nil
	})
	if err != nil {
		// What was listed still goes, in order, unless ctx has ended.
		reportLeft(ctx, path, err)
	}
	slices.SortStableFunc(names, func(a, b string) int {
		return cmp.Compare(placement.RemovalRank(a), placement.RemovalRank(b))
	})
	emptied := err == nil
	for _, name := range names {
		if checkManagerContext(ctx) != nil {
			emptied = false
			break
		}
		emptied = removeWithinMount(ctx, int(directory.Fd()), name, filepath.Join(path, name)) && emptied
	}
	_ = directory.Close()
	return emptied && removeWithinMount(ctx, runtimeFD, "assignments", path)
}

// emptyTaskServices removes what is in task-services, whose pathname is path,
// below the directory open as runtimeFD, and leaves task-services itself, unless
// it is no directory: then it goes at once (gone). emptied reports that nothing
// is left in the directory. Where the task.sock of a task directory cannot be
// removed, the rest of that task directory stays too.
func emptyTaskServices(ctx context.Context, runtimeFD int, path string) (gone, emptied bool) {
	directory, gone := openOrRemove(ctx, runtimeFD, "task-services", path)
	if directory == nil {
		return gone, false
	}
	fd := int(directory.Fd())
	emptied = true
	err := eachName(ctx, directory, func(name string) error {
		child := filepath.Join(path, name)
		task, gone := openOrRemove(ctx, fd, name, child)
		if task != nil {
			gone = removeTaskSocket(ctx, int(task.Fd()), child)
			_ = task.Close()
			gone = gone && removeWithinMount(ctx, fd, name, child)
		}
		emptied = gone && emptied
		return nil
	})
	_ = directory.Close()
	if err != nil {
		reportLeft(ctx, path, err)
	}
	return false, emptied && err == nil
}

// removeTaskSocket removes task.sock from the task directory open as taskFD,
// whose pathname is path, and reports whether there is none. A directory of that
// name stays.
func removeTaskSocket(ctx context.Context, taskFD int, path string) bool {
	if checkManagerContext(ctx) != nil {
		return false
	}
	if err := unix.Unlinkat(taskFD, "task.sock", 0); err != nil && !errors.Is(err, unix.ENOENT) {
		reportLeft(ctx, filepath.Join(path, "task.sock"), err)
		return false
	}
	return true
}

// openOrRemove opens name, in the directory open as parentFD, for what is in it
// to be removed, if it is a directory; anything else it removes at once. With no
// directory to empty it returns nil and reports whether name is gone. It follows
// no symlink and crosses no mount. A directory that cannot be opened stays, and
// is named on stderr. path is name's pathname. Once ctx has ended it removes
// nothing.
func openOrRemove(ctx context.Context, parentFD int, name, path string) (directory *os.File, gone bool) {
	if checkManagerContext(ctx) != nil {
		return nil, false
	}
	switch err := unix.Unlinkat(parentFD, name, 0); {
	case err == nil, errors.Is(err, unix.ENOENT):
		return nil, true
	case !errors.Is(err, unix.EISDIR):
		reportLeft(ctx, path, err)
		return nil, false
	}
	fd, err := unix.Openat2(parentFD, name, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_XDEV,
	})
	switch {
	case errors.Is(err, unix.ENOENT):
		return nil, true
	case errors.Is(err, unix.EXDEV):
		err = errors.New("something is mounted on it")
	}
	if err != nil {
		reportLeft(ctx, path, err)
		return nil, false
	}
	return os.NewFile(uintptr(fd), path), false
}

// reportLeft names on stderr what could not be removed, unless ctx has ended:
// what stays then is the end's doing.
func reportLeft(ctx context.Context, path string, err error) {
	if checkManagerContext(ctx) == nil {
		fmt.Fprintf(os.Stderr, "runv8-manager start_empty: remove %s: %v\n", path, err)
	}
}

// removeWithinMount removes name, and everything below it, from the directory
// open as parentFD without crossing a mount, so that nothing mounted below the
// runtime directory, a bind mount of the same filesystem included, is removed
// through it: openat2 refuses to open a directory something is mounted on, and
// unlinkat refuses to remove a name something is mounted on. Such a name stays,
// and so do the directories above it. It reports whether name is gone; what
// could not be removed is named on stderr. path is name's pathname. Once ctx has
// ended it removes nothing more.
func removeWithinMount(ctx context.Context, parentFD int, name, path string) bool {
	directory, gone := openOrRemove(ctx, parentFD, name, path)
	if directory == nil {
		return gone
	}
	defer directory.Close()
	emptied := true
	if err := eachName(ctx, directory, func(child string) error {
		emptied = removeWithinMount(ctx, int(directory.Fd()), child, filepath.Join(path, child)) && emptied
		return nil
	}); err != nil {
		reportLeft(ctx, path, err)
		return false
	}
	if !emptied {
		return false
	}
	if err := unix.Unlinkat(parentFD, name, unix.AT_REMOVEDIR); err != nil && !errors.Is(err, unix.ENOENT) {
		reportLeft(ctx, path, err)
		return false
	}
	return true
}

// removeNonDirectory removes name from the directory open as parentFD unless it
// is a directory. At the journal's name, or at one kept for the container
// runtime, too, anything else is an older Manager socket or stray object. The
// name may become a directory before the unlink: unlinkat(2) with no flags
// refuses a directory (EISDIR) and never recurses. A name that is gone is not a
// failure, and nor is the end of ctx, after which it removes nothing; any other
// error is the caller's to report.
func removeNonDirectory(ctx context.Context, parentFD int, name string) (removed bool, err error) {
	var st unix.Stat_t
	err = unix.Fstatat(parentFD, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	if err == nil && st.Mode&unix.S_IFMT != unix.S_IFDIR && checkManagerContext(ctx) == nil {
		err = unix.Unlinkat(parentFD, name, 0)
		removed = err == nil
	}
	if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.EISDIR) {
		err = nil
	}
	return removed, err
}

// eachName calls do with every name in directory, until do fails or ctx ends: it
// asks before each call and after each read, the last one included.
func eachName(ctx context.Context, directory *os.File, do func(name string) error) error {
	for {
		names, readErr := directory.Readdirnames(256)
		for _, name := range names {
			if err := checkManagerContext(ctx); err != nil {
				return err
			}
			if err := do(name); err != nil {
				return err
			}
		}
		if err := checkManagerContext(ctx); err != nil {
			return err
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, unix.ENOENT) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

// cgroupDirectories lists the cgroups directly below dir by path, none when dir
// is not there. With an error it returns those it could list.
func cgroupDirectories(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, unix.ENOENT) {
		return nil, nil
	}
	var dirs []string
	for _, entry := range entries {
		if entry.IsDir() {
			dirs = append(dirs, filepath.Join(dir, entry.Name()))
		}
	}
	return dirs, err
}

// startReserve is what of the start's time the rest of the start is given: a
// cgroup is waited for only while more than this is left.
const startReserve = time.Second

// cgroupBatch is how many entries of the supervisor subtree are read at once.
const cgroupBatch = 64

// eachCgroup calls take with every cgroup directly below dir, reading only
// cgroupBatch entries before it has taken those up; none is there when dir is
// not. It answers inTime's error, asked before the open, each read and each
// take. A dir that cannot be listed is given to failed, after what could be
// listed.
func eachCgroup(root *os.File, inTime func() error, take func(string), failed func(error)) error {
	if err := inTime(); err != nil {
		return err
	}
	fd, err := supervisor.OpenCgroupAt(int(root.Fd()), ".", unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		if !errors.Is(err, unix.ENOENT) {
			failed(err)
		}
		return nil
	}
	directory := os.NewFile(uintptr(fd), root.Name())
	defer directory.Close()
	for {
		if err := inTime(); err != nil {
			return err
		}
		entries, err := directory.ReadDir(cgroupBatch)
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			if err := inTime(); err != nil {
				return err
			}
			take(entry.Name())
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				failed(err)
			}
			return nil
		}
	}
}

// oldSandboxScopes lists, below kubepods, the runv8-sandbox-*.scope cgroups that
// earlier builds made in a Pod's cgroup. No directory is listed once ctx ends.
func oldSandboxScopes(ctx context.Context, kubepods string) []string {
	list := func(dir string) []string {
		if checkManagerContext(ctx) != nil {
			return nil
		}
		dirs, err := cgroupDirectories(dir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroups not listed: %v\n", err)
		}
		return dirs
	}
	var scopes []string
	add := func(dirs []string) {
		for _, dir := range dirs {
			if name := filepath.Base(dir); strings.HasPrefix(name, "runv8-sandbox-") && strings.HasSuffix(name, ".scope") {
				scopes = append(scopes, dir)
			}
		}
	}
	for _, first := range list(kubepods) {
		for _, second := range list(first) {
			add([]string{second})
			add(list(second))
		}
	}
	return scopes
}

// oldCgroup is one cgroup of an earlier run, listed at start and known by the
// identity its directory had when first opened. No descriptor is held: each
// operation opens the name again (in) and acts only while it still is that
// directory, so that a cgroup made later under the same name is left alone.
// Between the listing and that first open the name is taken on trust: only runv8
// makes cgroups of these names, those below its subtree each under a new random
// one, and it no longer makes the scopes of sandboxes.
type oldCgroup struct {
	root    *os.File // borrowed pinned subtree; nil for a legacy sandbox scope
	path    string
	id      supervisor.CgroupID
	killErr error // why the last write of cgroup.kill failed
}

// The two ways a listed cgroup is no longer under its name.
var (
	errCgroupAbsent   = errors.New("the cgroup is no longer there")
	errCgroupReplaced = errors.New("another cgroup has its name")
)

// open opens the listed directory and returns its identity.
func (c *oldCgroup) open() (int, supervisor.CgroupID, error) {
	var st unix.Stat_t
	var fd int
	var err error
	if c.root == nil {
		fd, err = unix.Open(c.path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	} else {
		fd, err = supervisor.OpenCgroupAt(int(c.root.Fd()), filepath.Base(c.path), unix.O_RDONLY|unix.O_DIRECTORY)
	}
	if err != nil {
		return -1, supervisor.CgroupID{}, &os.PathError{Op: "open", Path: c.path, Err: err}
	}
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, supervisor.CgroupID{}, &os.PathError{Op: "fstat", Path: c.path, Err: err}
	}
	return fd, supervisor.CgroupID{Device: uint64(st.Dev), Inode: st.Ino}, nil
}

// in calls use with the listed cgroup's directory, open. It answers
// errCgroupAbsent or errCgroupReplaced, and does not call use, when the name is
// no longer that directory. Every operation on a listed cgroup goes through it:
// ctx is looked at before the open and again before use, and its error is the
// answer. An end of ctx between such a look and the system call after it is not
// seen.
func (c *oldCgroup) in(ctx context.Context, use func(dirFD int) error) error {
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	fd, id, err := c.open()
	if errors.Is(err, unix.ENOENT) {
		return errCgroupAbsent
	}
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	if id != c.id {
		return errCgroupReplaced
	}
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	return use(fd)
}

// done answers errCgroupAbsent or errCgroupReplaced once the name is no longer
// the listed directory, and nil while it is or when that cannot be judged.
func (c *oldCgroup) done(ctx context.Context) error {
	err := c.in(ctx, func(int) error { return nil })
	if isCgroupDone(err) {
		return err
	}
	return nil
}

func isCgroupDone(err error) bool {
	return errors.Is(err, errCgroupAbsent) || errors.Is(err, errCgroupReplaced)
}

// kill writes cgroup.kill. A write that failed because the listed cgroup is no
// longer under its name answers as done does; any other failure is in killErr.
// A directory without cgroup.kill is such a failure.
func (c *oldCgroup) kill(ctx context.Context) (done error) {
	c.killErr = c.in(ctx, func(dirFD int) error { return c.writeKill(ctx, dirFD) })
	if c.killErr == nil {
		return nil
	}
	if done = c.done(ctx); done == nil && checkManagerContext(ctx) == nil {
		fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroup.kill %s: %v\n", c.path, c.killErr)
	}
	return done
}

func (c *oldCgroup) writeKill(ctx context.Context, dirFD int) error {
	path := filepath.Join(c.path, "cgroup.kill")
	// Without O_CREATE: an absent control file is a failed kill.
	var file *os.File
	var err error
	if c.root == nil {
		var fd int
		fd, err = unix.Openat(dirFD, "cgroup.kill", unix.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err == nil {
			file = os.NewFile(uintptr(fd), path)
		}
	} else {
		file, err = supervisor.OpenCgroupControl(dirFD, "cgroup.kill", unix.O_WRONLY)
	}
	if err != nil {
		return &os.PathError{Op: "open", Path: path, Err: err}
	}
	if err := checkManagerContext(ctx); err != nil {
		return errors.Join(err, file.Close())
	}
	_, err = file.WriteString("1")
	return errors.Join(err, file.Close())
}

// anyPopulated reports whether a process is read in one of cgroups; false once
// ctx ends.
func anyPopulated(ctx context.Context, cgroups []*oldCgroup) bool {
	for _, cgroup := range cgroups {
		if ctx.Err() != nil {
			return false
		}
		if populated, err := cgroup.populated(ctx); err == nil && populated {
			return true
		}
	}
	return false
}

// populated reads whether the listed cgroup holds a process. An error says that
// it could not be read.
func (c *oldCgroup) populated(ctx context.Context) (populated bool, err error) {
	err = c.in(ctx, func(dirFD int) error {
		var err error
		if c.root == nil {
			populated, err = supervisor.CgroupPopulation(dirFD)
		} else {
			populated, err = supervisor.StartupCgroupPopulation(dirFD)
		}
		if err != nil {
			return &os.PathError{Op: "read", Path: filepath.Join(c.path, "cgroup.events"), Err: err}
		}
		return nil
	})
	if err != nil {
		// A cgroup removed while it was read is gone, not unreadable.
		if done := c.done(ctx); done != nil {
			return false, done
		}
	}
	return populated, err
}

// reportReplaced names on stderr a tree left alone because another cgroup has
// its name; it is in no count.
func (c *oldCgroup) reportReplaced(done error) {
	if errors.Is(done, errCgroupReplaced) {
		fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroup %s left alone: %v\n", c.path, done)
	}
}

// remove removes every cgroup below the listed one, deepest first, then its
// name, and answers in done as the method done does; while the name is still the
// listed directory, cause is the first failure that kept something in place.
// Each is removed only while its name is the directory that was opened. Between
// that comparison and the rmdir a new, empty cgroup could take the name; none
// does, as no name of these trees is used twice. ctx is looked at as in does,
// and again before each directory below is listed, before its name is read for
// that comparison and just before each rmdir.
func (c *oldCgroup) remove(ctx context.Context) (done, cause error) {
	cause = c.in(ctx, func(dirFD int) error { return c.removeCgroupsBelow(ctx, dirFD, c.path) })
	if err := c.in(ctx, func(int) error {
		if c.root == nil {
			return unix.Rmdir(c.path)
		}
		return unix.Unlinkat(int(c.root.Fd()), filepath.Base(c.path), unix.AT_REMOVEDIR)
	}); err != nil && cause == nil {
		cause = &os.PathError{Op: "rmdir", Path: c.path, Err: err}
	}
	if done = c.done(ctx); done != nil {
		return done, nil
	}
	return nil, cause
}

// removeCgroupsBelow removes the cgroups below the one open as dirFD, which path
// names, and returns the first failure other than one found already gone.
func (c *oldCgroup) removeCgroupsBelow(ctx context.Context, dirFD int, path string) (first error) {
	failed := func(op, name string, err error) {
		if first == nil && err != nil && !errors.Is(err, unix.ENOENT) {
			first = &os.PathError{Op: op, Path: name, Err: err}
		}
	}
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	// A descriptor of its own, which lists the directory from its start.
	open := func(parent int, name string) (int, error) {
		if c.root == nil {
			return unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		}
		return supervisor.OpenCgroupAt(parent, name, unix.O_RDONLY|unix.O_DIRECTORY)
	}
	fd, err := open(dirFD, ".")
	if err != nil {
		failed("open", path, err)
		return first
	}
	directory := os.NewFile(uintptr(fd), path)
	defer directory.Close()
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	entries, err := directory.ReadDir(-1)
	failed("list", path, err)
	stopped := func() bool {
		err := checkManagerContext(ctx)
		if first == nil {
			first = err
		}
		return err != nil
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if stopped() {
			break
		}
		name := filepath.Join(path, entry.Name())
		child, err := open(fd, entry.Name())
		if err != nil {
			failed("open", name, err)
			continue
		}
		if err := c.removeCgroupsBelow(ctx, child, name); first == nil {
			first = err
		}
		var opened, named unix.Stat_t
		if stopped() {
			_ = unix.Close(child)
			break
		}
		if err := unix.Fstat(child, &opened); err != nil {
			failed("fstat", name, err)
		} else if !stopped() {
			if err := c.statCgroupName(fd, entry.Name(), &named); err != nil {
				failed("fstatat", name, err)
			} else if opened.Dev == named.Dev && opened.Ino == named.Ino && !stopped() {
				failed("rmdir", name, unix.Unlinkat(fd, entry.Name(), unix.AT_REMOVEDIR))
			}
		}
		_ = unix.Close(child)
	}
	return first
}

func (c *oldCgroup) statCgroupName(parent int, name string, stat *unix.Stat_t) error {
	if c.root == nil {
		return unix.Fstatat(parent, name, stat, unix.AT_SYMLINK_NOFOLLOW)
	}
	fd, err := supervisor.OpenCgroupAt(parent, name, unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	return unix.Fstat(fd, stat)
}

// startCgroups counts what start_empty found of the cgroup trees it listed.
// Each tree is in one count at most: emptied and gone, still holding processes,
// or not checked. One whose name another cgroup has, and one left with no
// process read in it, are in none: they are on stderr only. No log record
// carries the count of those not checked: each is named on stderr, and the
// start's summary there counts those of the supervisor subtree.
type startCgroups struct {
	gone             int   // the directory is no longer there
	killed, unkilled int   // read as populated, after cgroup.kill was written or failed
	unchecked        int   // could not be opened or read, or a directory could not be listed
	killErr          error // the first failure among the unkilled
}

// take opens the cgroup at path, kills it, and removes its tree at once when no
// process is read in it, and counts it then. It returns the tree that is still
// to be emptied, or nil; with it, why the population could not be read or the
// tree not removed, if that was tried.
func (c *startCgroups) take(ctx context.Context, root *os.File, path string) (left *oldCgroup, cause error) {
	cgroup := &oldCgroup{root: root, path: path}
	fd, id, err := cgroup.open()
	if errors.Is(err, unix.ENOENT) {
		c.count(errCgroupAbsent, false, nil)
		return nil, nil
	}
	if err != nil {
		// Without its identity it is not touched again; the check before the
		// first Host judges what is below the supervisor subtree.
		c.count(err, false, nil)
		fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroup not checked: %v\n", err)
		return nil, nil
	}
	_ = unix.Close(fd)
	cgroup.id = id
	done := cgroup.kill(ctx)
	if done == nil {
		populated, err := cgroup.populated(ctx)
		switch {
		case isCgroupDone(err):
			done = err
		case err != nil:
			cause = err
		case !populated:
			done, cause = cgroup.remove(ctx)
		}
	}
	if done == nil {
		return cgroup, cause
	}
	c.count(done, false, nil)
	cgroup.reportReplaced(done)
	return nil, nil
}

// count adds one tree, with err as kill, remove or populated answered it,
// populated as read and killErr as kill left it.
func (c *startCgroups) count(err error, populated bool, killErr error) {
	switch {
	case errors.Is(err, errCgroupAbsent):
		c.gone++
	case errors.Is(err, errCgroupReplaced):
	case err != nil:
		c.unchecked++
	case !populated:
	case killErr == nil:
		c.killed++
	default:
		c.unkilled++
		if c.killErr == nil {
			c.killErr = killErr
		}
	}
}

// records are the log records of the counts. A count of zero has none, and
// there is none of the trees not checked.
func (c startCgroups) records() []diag.Record {
	var records []diag.Record
	if c.gone > 0 {
		r := diag.New(diag.LevelInfo, diag.EventCgroupEmptyConfirmed)
		r.Op, r.Result, r.Reason = "start", diag.ResultOK, "start_empty"
		r.Int(diag.FieldCount, int64(c.gone))
		records = append(records, r)
	}
	notEmpty := func(count int) diag.Record {
		r := diag.New(diag.LevelWarn, diag.EventCgroupNotEmpty)
		r.Op, r.Result, r.Reason, r.Scope, r.Next = "start", diag.ResultFailed, "start_empty", diag.ScopeProcess, diag.NextRetry
		r.Int(diag.FieldCount, int64(count))
		return r
	}
	if c.killed > 0 {
		records = append(records, notEmpty(c.killed))
	}
	if c.unkilled > 0 {
		r := notEmpty(c.unkilled)
		r.Str(diag.FieldMethod, "cgroup.kill")
		diag.Classify(c.killErr).Apply(&r)
		records = append(records, r)
	}
	return records
}

func (c startCgroups) emit(log *diaglog.Writer) {
	for _, r := range c.records() {
		log.Emit(r)
	}
}

// retryEmptyCgroups works only on the cgroups listed at start and the sandbox
// scopes, never on the supervisor subtree root. scopes, if not nil, lists the
// scopes, which are taken up first; what is left of them waits for no second to
// empty and is not counted again, as the subtree's trees are by the start. It
// ends when none of them is left, or ctx is done.
func retryEmptyCgroups(ctx context.Context, left []*oldCgroup, scopes func(context.Context) []string, log *diaglog.Writer) {
	if scopes != nil && ctx.Err() == nil {
		var found startCgroups
		for _, path := range scopes(ctx) {
			if ctx.Err() != nil {
				return
			}
			cgroup, cause := found.take(ctx, nil, path)
			if cause != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroup tree %s not removed yet: %v\n", path, cause)
			}
			if cgroup != nil {
				left = append(left, cgroup)
			}
		}
		found.emit(log)
	}
	for delay := time.Second; len(left) > 0; delay = min(2*delay, time.Minute) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		var still []*oldCgroup
		gone := 0
		for _, cgroup := range left {
			if ctx.Err() != nil {
				return
			}
			// A failed kill is on stderr.
			done, cause := cgroup.kill(ctx), error(nil)
			if done == nil {
				done, cause = cgroup.remove(ctx)
			}
			switch {
			case errors.Is(done, errCgroupAbsent):
				gone++
			case done != nil:
				cgroup.reportReplaced(done)
			default:
				still = append(still, cgroup)
				fmt.Fprintf(os.Stderr, "runv8-manager start_empty: cgroup tree %s not removed yet: %v\n", cgroup.path, cause)
			}
		}
		startCgroups{gone: gone}.emit(log)
		left = still
	}
}

// dumpOnSignal: on SIGUSR1 the Manager writes, from one dump of one moment,
// group-blockers.list (every closed group and the first condition that keeps
// it closed; once the Manager exists), rows.jsonl (one {"name","record"} per
// line) and then rows.list (the same names, sorted), each replacing its file in
// the runtime directory by a rename, so that a reader sees one dump of it
// whole. stop begins no
// further dump; wait, after stop, waits for the one being written, so that
// nothing is written once the runtime directory is given up.
func dumpOnSignal(runtimeDir string, dump func() (map[string][]byte, []string, bool)) (stop func(), wait func(context.Context) error) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGUSR1)
	stopping, done := make(chan struct{}), make(chan struct{})
	stop = sync.OnceFunc(func() {
		// Stopping first: a dump ending meanwhile must not begin another.
		close(stopping)
		signal.Stop(signals)
	})
	wait = func(ctx context.Context) error {
		// An ended dump is joined even when the time for waiting has run out.
		select {
		case <-done:
			return nil
		default:
		}
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// The staging file is made anew. Whatever has its name is removed, never
	// opened and truncated, and nothing is written when it cannot be removed, as
	// when something is mounted on it. A dump that fails leaves the one before
	// it and no staging file, and says why on standard error.
	staged := func(name string, lines []string) error {
		tmp := filepath.Join(runtimeDir, dumpStagingName(name))
		if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		_, err = file.WriteString(strings.Join(lines, "\n") + "\n")
		if err = errors.Join(err, file.Close()); err == nil {
			err = os.Rename(tmp, filepath.Join(runtimeDir, name))
		}
		if err != nil {
			err = errors.Join(err, os.Remove(tmp))
		}
		return err
	}
	write := func(name string, lines []string) {
		if err := staged(name, lines); err != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager: dump %s: %v\n", name, err)
		}
	}
	go func() {
		for {
			select {
			case <-stopping:
			case <-signals:
			}
			// A stop wins over a signal that is already queued.
			select {
			case <-stopping:
				close(done)
				return
			default:
			}
			records, blockers, managed := dump()
			if managed {
				write(dumpBlockersName, blockers)
			}
			names := make([]string, 0, len(records))
			var lines []string
			for name, data := range records {
				if line, err := json.Marshal(struct {
					Name   string          `json:"name"`
					Record json.RawMessage `json:"record"`
				}{name, data}); err == nil {
					lines = append(lines, string(line))
					names = append(names, name)
				}
			}
			sort.Strings(names)
			write(dumpRowsName, lines)
			write(dumpRowNamesName, names)
		}
	}()
	return stop, wait
}
