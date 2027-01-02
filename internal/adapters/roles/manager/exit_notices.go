package manager

import (
	"context"
	"errors"
	"syscall"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/criruntime"
)

// The container runtime is told of exits it would not learn of otherwise
// (criruntime.ExitNotices). A Create is prepared in the hold that records its
// task, and told once published and its exit confirmed. Only a Create that did
// not succeed for the container runtime is forgotten: a failed one before its
// answer, an aborted one by its AbortCreate. Once the forgetting has succeeded,
// nothing more is told of it. A Delete tries to tell what is still untold before
// it answers, and succeeds also when it could not: that is tried again.

func container(key hostproto.TaskKey) criruntime.Container {
	return criruntime.Container{ID: key.TaskID, Owner: key.Generation.OwnerSession, Sequence: key.Generation.CreateSequence}
}

// tellExitLocked tells of task once its Create is published and its exit
// confirmed, unless an AbortCreate came for it; each of the two calls it,
// whichever is last.
func (m *Manager) tellExitLocked(task *taskRecord) {
	if !task.untold && createPublished(task) && taskExitConfirmed(task) {
		m.exits.Ended(container(task.Key))
	}
}

func (m *Manager) forgetExit(c criruntime.Container) error {
	err := m.exits.Forget(c)
	if err != nil {
		m.warnExitNotice(err, 1)
	}
	return err
}

// ExitNoticeFailed is the record that making, telling or forgetting markers
// failed: count is the number of failures, at least 1, and Next is NextRetry,
// that another attempt can succeed, which a caller may replace. For a
// criruntime.RepeatedExit it is the record that one container's exit file was
// exchanged count times, and Next is NextNone.
func ExitNoticeFailed(err error, count int) diag.Record {
	var repeated criruntime.RepeatedExit
	if errors.As(err, &repeated) {
		r := diag.New(diag.LevelWarn, diag.EventTaskExitFileRepeated)
		r.Result, r.Scope, r.Next = diag.ResultUnknown, diag.ScopeTask, diag.NextNone
		r.Set(diag.IDTask, repeated.ID)
		r.Int(diag.FieldCount, int64(count))
		return r
	}
	r := diag.New(diag.LevelWarn, diag.EventTaskExitFileFailed)
	r.Result, r.Scope, r.Next = diag.ResultFailed, diag.ScopeProcess, diag.NextRetry
	if errors.Is(err, syscall.EXDEV) {
		r.Reason = "other_mount"
	}
	r.Int(diag.FieldCount, int64(count))
	diag.Classify(err, managerSentinels...).Apply(&r)
	return r
}

// warnExitNotice leaves the record of ExitNoticeFailed.
func (m *Manager) warnExitNotice(err error, count int) {
	m.emit(context.Background(), ExitNoticeFailed(err, count))
}
