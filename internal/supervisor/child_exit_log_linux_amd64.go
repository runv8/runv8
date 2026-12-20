//go:build linux && amd64

package supervisor

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"

	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/diaglog"
	"golang.org/x/sys/unix"
)

// A reaped status belongs only to the clone created by Spawn. The ready
// channel supplies its admitted identity or closes on a failed startup.
type childExitLog struct {
	ready            chan ProcessIdentity
	mu               sync.Mutex
	possiblySignaled bool
}

func (l *childExitLog) wait(command *exec.Cmd, writer *diaglog.Writer) {
	_ = command.Wait()
	if command.ProcessState == nil {
		return
	}
	identity, ready := <-l.ready
	if !ready {
		return
	}
	status := command.ProcessState.Sys().(syscall.WaitStatus)
	r := diag.New(diag.LevelInfo, diag.EventProcessExitObserved)
	r.Component, r.Op, r.Result = diag.ComponentSupervisor, "exit", diag.ResultOK
	processSubject(&r, identity)
	reason := "unexpected_exit"
	if status.Signaled() {
		r.Int(diag.FieldSignal, int64(status.Signal()))
		reason = "unexpected_signal"
	} else {
		r.Int(diag.FieldExitCode, int64(status.ExitStatus()))
	}
	writer.Emit(r)
	l.mu.Lock()
	possiblySignaled := l.possiblySignaled
	l.mu.Unlock()
	if status.ExitStatus() == 0 || (possiblySignaled && status.Signal() == syscall.SIGKILL) {
		return
	}
	r.Event, r.Level, r.Result = diag.EventProcessExitUnexpected, diag.LevelWarn, diag.ResultLost
	r.Reason, r.Scope, r.Next = reason, diag.ScopeProcess, diag.NextOperator
	writer.Emit(r)
}

// Check membership in the exact group being signalled, then check the original
// pidfd. A successful write to an empty group supplies no explanation for a
// leader's death. Inconclusive probes leave a successful signal as a possible
// cause. The log lock lets the reaper see the result of a signal it raced.
func (s *Supervisor) observeChildKill(ctx context.Context, identity ProcessIdentity, group *os.File, signal func() error) error {
	send := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return signal()
	}
	child := s.managedFor(identity)
	if child == nil || child.exitLog == nil {
		return send()
	}
	if group != nil {
		member, err := groupContainsPID(group, identity.PID)
		if err == nil && !member {
			return send()
		}
	}
	l := child.exitLog
	l.mu.Lock()
	defer l.mu.Unlock()
	s.state.mu.Lock()
	possiblyLive := false
	if activeIncarnation(s.state.active, identity) == child && child.pidfd >= 0 {
		poll := []unix.PollFd{{Fd: int32(child.pidfd), Events: unix.POLLIN}}
		_, err := unix.Poll(poll, 0)
		possiblyLive = err != nil || poll[0].Revents&(unix.POLLIN|unix.POLLHUP) == 0
	}
	s.state.mu.Unlock()
	signalErr := send()
	if possiblyLive && signalErr == nil {
		l.possiblySignaled = true
	}
	return signalErr
}

func groupContainsPID(group *os.File, pid int) (bool, error) {
	data, err := readAtFile(int(group.Fd()), "cgroup.procs", 1<<20)
	if err != nil {
		return false, err
	}
	want := strconv.Itoa(pid)
	for _, member := range bytes.Fields(data) {
		if string(member) == want {
			return true, nil
		}
	}
	return false, nil
}
