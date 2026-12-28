//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"

	"golang.org/x/sys/unix"
)

// errorDescriptor polls POLLERR: the writing end of a pipe with no reader.
func errorDescriptor(t *testing.T) int {
	t.Helper()
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = read.Close()
	t.Cleanup(func() { _ = write.Close() })
	return int(write.Fd())
}

// hangupDescriptor polls POLLHUP without POLLIN: the reading end of an empty
// pipe with no writer.
func hangupDescriptor(t *testing.T) int {
	t.Helper()
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = write.Close()
	t.Cleanup(func() { _ = read.Close() })
	return int(read.Fd())
}

// closedDescriptor is a number no descriptor of this process has: POLLNVAL.
const closedDescriptor = 1 << 30

// Only POLLIN says that the process of a pidfd has exited. Every other answer
// of poll is an error, never an exit and never a process still running.
func TestPollPidfdAnswersOnlyAnExitAsAnExit(t *testing.T) {
	for _, test := range []struct {
		name string
		fd   int
	}{
		{"POLLERR", errorDescriptor(t)},
		{"POLLHUP alone", hangupDescriptor(t)},
		{"POLLNVAL", closedDescriptor},
	} {
		t.Run(test.name, func(t *testing.T) {
			exited, err := pollPidfd(test.fd, 0)
			if exited || err == nil {
				t.Fatalf("pollPidfd = %v, %v; want no answer and an error", exited, err)
			}
		})
	}
}

// A running process is not reported as ended when its descriptor answers
// something else than an exit.
func TestIncarnationLiveCannotTellFromAnErrorEvent(t *testing.T) {
	start, err := processStartTime(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	err = incarnationLive(errorDescriptor(t), os.Getpid(), start)
	if !errors.Is(err, ErrLivenessUnknown) || errors.Is(err, ErrNotLive) {
		t.Fatalf("incarnationLive = %v; want %v", err, ErrLivenessUnknown)
	}
}

// removedProcess answers, for the process of a cgroup already removed, a live
// start time and the given events.
type removedProcess struct {
	realCgroupHandleKernel
	start   uint64
	revents int16
}

func (k removedProcess) ProcessStartTime(int) (uint64, error) { return k.start, nil }

func (k removedProcess) PollPidfd(descriptors []unix.PollFd, _ int) (int, error) {
	descriptors[0].Revents = k.revents
	return 1, nil
}

// An error event beside POLLIN proves nothing about a recorded process either.
func TestRecordedProcessGoneNeedsAPlainExit(t *testing.T) {
	record := ProcessRecord{PID: os.Getpid(), StartTimeTicks: 1}
	open := func(int) (int, error) { return unix.Open(os.DevNull, unix.O_RDONLY|unix.O_CLOEXEC, 0) }
	for _, test := range []struct {
		revents int16
		gone    bool
	}{
		{unix.POLLIN, true},
		{unix.POLLIN | unix.POLLHUP, true},
		{unix.POLLIN | unix.POLLERR, false},
		{unix.POLLIN | unix.POLLNVAL, false},
		{unix.POLLERR, false},
		{0, false},
	} {
		err := recordedProcessGoneWithPidfdOpen(context.Background(), record, removedProcess{start: 1, revents: test.revents}, false, open)
		if (err == nil) != test.gone || err != nil && !errors.Is(err, ErrExitUnproven) {
			t.Errorf("events %#x: %v; want gone %v", test.revents, err, test.gone)
		}
	}
}

// The pidfd of a child in each of its three states. The child ends when its
// input is closed, and each state is waited for, not slept for.
func TestPollPidfdOfAChild(t *testing.T) {
	command := exec.Command("cat")
	input, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	reaped := false
	t.Cleanup(func() {
		_ = input.Close()
		if !reaped {
			_ = command.Wait()
		}
	})
	pidfd, err := openPidfd(command.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(pidfd)
	want := func(state string, wanted bool) {
		t.Helper()
		exited, err := pollPidfd(pidfd, 0)
		if err != nil || exited != wanted {
			t.Fatalf("%s: pollPidfd = %v, %v; want %v", state, exited, err, wanted)
		}
	}
	want("running", false)
	if err := input.Close(); err != nil {
		t.Fatal(err)
	}
	for {
		err = unix.Waitid(unix.P_PID, command.Process.Pid, nil, unix.WEXITED|unix.WNOWAIT, nil)
		if err != unix.EINTR {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	want("exited, not reaped", true)
	reaped = true
	if err := command.Wait(); err != nil {
		t.Fatal(err)
	}
	want("reaped", true)
}
