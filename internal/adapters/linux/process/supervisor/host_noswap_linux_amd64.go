//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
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
		data, err := readCgroupControlAt(fd, control.name)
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
	return s.checkProcessObservation(ctx, identity, func(process ProcessRecord) error {
		return s.observeHostNoSwap(ctx, process)
	})
}

func (s *Supervisor) observeHostNoSwap(ctx context.Context, process ProcessRecord) error {
	if err := ctx.Err(); err != nil {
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
	expected, err := s.expectedCgroupPath(process)
	if err != nil {
		return err
	}
	return retryHostTaskCensus(ctx, func() error {
		return checkHostNoSwapFiles(ctx, int(leaf.Fd()), process.PID, expected, "/proc")
	})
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
	found, err := cgroupHasPID(ctx, leafFD, pid)
	if err != nil {
		return fmt.Errorf("%w: read cgroup.procs: %w", ErrLivenessUnknown, err)
	}
	if !found {
		return ErrIdentityMismatch
	}
	threads := make(map[int]bool, len(before))
	for _, tid := range before {
		id, _ := strconv.Atoi(tid) // hostTaskNames validated it.
		threads[id] = false
	}
	err = walkCgroupIDs(ctx, leafFD, "cgroup.threads", func(tid int) bool {
		if _, wanted := threads[tid]; wanted {
			threads[tid] = true
		}
		return true
	})
	if err != nil {
		return fmt.Errorf("%w: read cgroup.threads: %w", ErrLivenessUnknown, err)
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
		data, readErr := readKernelControlAt(fd, "cgroup", unix.PROC_SUPER_MAGIC)
		closeErr := syscall.Close(fd)
		if readErr != nil || closeErr != nil {
			if (errors.Is(readErr, os.ErrNotExist) || errors.Is(readErr, syscall.ESRCH)) && closeErr == nil {
				return errHostTasksChanging
			}
			return errors.Join(ErrLivenessUnknown, readErr, closeErr)
		}
		if err := checkCgroupPath(data, expected); err != nil {
			return fmt.Errorf("task %s cgroup membership: %w", tid, err)
		}
		id, _ := strconv.Atoi(tid)
		if !threads[id] {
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
	if !slices.Equal(before, after) {
		return errHostTasksChanging
	}
	data, err := readCgroupControlAt(leafFD, "memory.swap.max")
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
