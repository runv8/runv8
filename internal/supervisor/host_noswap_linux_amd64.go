//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

var errHostTasksChanging = errors.New("Host task set changed during census")

// Normal thread creation/exit can invalidate a snapshot. Retry only that
// observation, within the caller's existing admission budget; never retry a
// complete snapshot that actually observed migration or a policy mismatch.
func retryHostTaskCensus(ctx context.Context, check func() error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := check()
		if !errors.Is(err, errHostTasksChanging) {
			if err == nil {
				return ctx.Err()
			}
			return err
		}
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// configureHostCgroup runs on the owned leaf before clone/COMMIT. Missing
// swap accounting is a startup failure, never an unenforced compatibility mode.
func configureHostCgroup(fd int, memoryMax uint64) error {
	for _, control := range []struct{ name, value string }{
		{"memory.max", strconv.FormatUint(memoryMax, 10)},
		{"memory.swap.max", "0"},
	} {
		if err := writeAtFile(fd, control.name, []byte(control.value)); err != nil {
			return fmt.Errorf("set Host %s: %w", control.name, err)
		}
		data, err := readAtFile(fd, control.name, 128)
		if err != nil {
			return fmt.Errorf("read Host %s: %w", control.name, err)
		}
		if strings.TrimSpace(string(data)) != control.value {
			return fmt.Errorf("Host %s readback did not match configured limit", control.name)
		}
	}
	return nil
}

// CheckHostNoSwap is a read-only admission check that reads liveness on the
// way and gives the Supervisor's three answers: proven not live
// (ErrNotLive), another process (ErrIdentityMismatch), or could not tell
// (ErrLivenessUnknown, or any other error). It holds the exact recorded leaf
// while reading its policy and membership.
// Trusted native writers maintain the policy; hostile-root races and an
// escaped/compromised Host are outside this guarantee, as for memory.max.
func (s *Supervisor) CheckHostNoSwap(ctx context.Context, identity ProcessIdentity) error {
	if s == nil || s.state == nil || ctx == nil || identity.Validate() != nil || identity.Role != RoleHost {
		return ErrIdentityMismatch
	}
	lock := s.lockFor(identity.SpawnID)
	for !lock.TryLock() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	defer lock.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	process, err := s.loadRecord(identity)
	if err != nil {
		return err
	}
	if err := recordStateLiveness(process.State); err != nil {
		return err
	}
	managed := s.managedFor(identity)
	s.state.mu.Lock()
	ready := managed != nil && readySeen(s.state.active, managed, identity)
	s.state.mu.Unlock()
	if !ready {
		return ErrNotLive
	}
	pidfd, owned, err := s.pidfdFor(identity, managed)
	if err != nil {
		return err
	}
	if owned {
		defer syscall.Close(pidfd)
	}
	if err := incarnationLive(pidfd, identity.PID, identity.StartTimeTicks); err != nil {
		return err
	}
	if err := s.verifyRoot(); err != nil {
		// The Supervisor's own cgroup root says nothing about this Host.
		return fmt.Errorf("%w: cgroup root: %v", ErrLivenessUnknown, err)
	}
	leaf, err := s.verifyCgroupIdentity(process)
	if err != nil {
		return err
	}
	defer leaf.Close()
	// The leaf lies below the Supervisor's own subtree for a shared Host and
	// below the Pod's cgroup for a dedicated one: cgroupBase names where.
	_, leafPath, ok := s.cgroupBase(process.CgroupPath)
	if !ok {
		return ErrIdentityMismatch
	}
	expected, err := cgroupProcPath(leafPath)
	if err != nil {
		return err
	}
	censusErr := retryHostTaskCensus(ctx, func() error {
		return checkHostNoSwapFiles(ctx, int(leaf.Fd()), process.PID, expected, "/proc")
	})
	// The final pidfd poll runs whatever the census found: a proof it gives
	// (not live, another start time) answers before a census that could not
	// tell.
	liveErr := incarnationLive(pidfd, identity.PID, identity.StartTimeTicks)
	if errors.Is(liveErr, ErrNotLive) || errors.Is(liveErr, ErrIdentityMismatch) {
		return liveErr
	}
	if censusErr != nil {
		return censusErr
	}
	if liveErr != nil {
		return liveErr
	}
	return ctx.Err()
}

func checkHostNoSwapFiles(ctx context.Context, leafFD, pid int, expected, procRoot string) error {
	if ctx == nil || pid <= 0 || expected == "" {
		return ErrIdentityMismatch
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tasks, err := os.Open(filepath.Join(procRoot, strconv.Itoa(pid), "task"))
	if err != nil {
		// An absent or unreadable task list is no proof without the pidfd,
		// which CheckHostNoSwap polls after this census.
		return fmt.Errorf("%w: open task list: %v", ErrLivenessUnknown, err)
	}
	defer tasks.Close()
	// A task list that cannot be read or is empty says nothing the pidfd
	// confirms (CheckHostNoSwap checks it after this census).
	before, err := hostTaskNames(tasks)
	if err != nil || len(before) == 0 {
		return errors.Join(ErrLivenessUnknown, err)
	}
	var threads map[string]bool
	for _, name := range []string{"cgroup.procs", "cgroup.threads"} {
		data, err := readAtFile(leafFD, name, 1<<20)
		if err != nil {
			return fmt.Errorf("%w: read %s: %v", ErrLivenessUnknown, name, err)
		}
		// A list read whole but not made of IDs says nothing; one made of
		// IDs that lacks the Host's names another membership.
		members := make(map[string]bool)
		for _, member := range strings.Fields(string(data)) {
			if id, err := strconv.Atoi(member); err != nil || id <= 0 {
				return fmt.Errorf("%w: malformed %s", ErrLivenessUnknown, name)
			}
			members[member] = true
		}
		if name == "cgroup.threads" {
			threads = members
		} else if !members[strconv.Itoa(pid)] {
			return ErrIdentityMismatch
		}
	}
	for _, tid := range before {
		if err := ctx.Err(); err != nil {
			return err
		}
		fd, err := syscall.Openat(int(tasks.Fd()), tid, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
				return errHostTasksChanging
			}
			return fmt.Errorf("%w: open task %s: %v", ErrLivenessUnknown, tid, err)
		}
		data, readErr := readAtFile(fd, "cgroup", 4096)
		closeErr := syscall.Close(fd)
		if readErr != nil || closeErr != nil {
			if (errors.Is(readErr, os.ErrNotExist) || errors.Is(readErr, syscall.ESRCH)) && closeErr == nil {
				return errHostTasksChanging
			}
			return errors.Join(ErrLivenessUnknown, readErr, closeErr)
		}
		// The unified row names the thread's cgroup; a file without one
		// says nothing.
		unified, matched := false, false
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "0::") {
				unified = true
				matched = matched || line == "0::"+expected
			}
		}
		if !unified {
			return fmt.Errorf("%w: task %s has no unified cgroup row", ErrLivenessUnknown, tid)
		}
		if !matched {
			return ErrIdentityMismatch
		}
		if !threads[tid] {
			return errHostTasksChanging
		}
	}
	if _, err := tasks.Seek(0, io.SeekStart); err != nil {
		return err
	}
	after, err := hostTaskNames(tasks)
	if err != nil {
		return err
	}
	if strings.Join(before, ",") != strings.Join(after, ",") {
		return errHostTasksChanging
	}
	data, err := readAtFile(leafFD, "memory.swap.max", 128)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(data)) != "0" {
		return errors.New("Host memory.swap.max drift refused admission")
	}
	return ctx.Err()
}

func hostTaskNames(tasks *os.File) ([]string, error) {
	entries, err := tasks.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		n, err := strconv.Atoi(entry.Name())
		if err != nil || n <= 0 || strconv.Itoa(n) != entry.Name() || !entry.IsDir() {
			return nil, fmt.Errorf("%w: unexpected task entry", ErrLivenessUnknown)
		}
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	return names, nil
}
