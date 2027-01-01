package manager

import (
	"context"
	"strconv"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// These observations retain settled facts after their transient records have
// been retired. They never expose an owner session, full TaskKey or bundle.
func deleteFact(event, sandbox string, incarnation uint64, key hostproto.TaskKey) diag.Record {
	r := diag.New(diag.LevelInfo, event)
	r.Op, r.Result = "delete", diag.ResultOK
	r.Set(diag.IDSandbox, sandbox).Set(diag.IDSandboxIncarnation, strconv.FormatUint(incarnation, 10))
	if key.TaskID != "" {
		r.Set(diag.IDTask, key.TaskID).SetNum(diag.NumCreateSeq, int64(key.Generation.CreateSequence))
	}
	return r
}

func (m *Manager) logDeleteRequested(ctx context.Context, target deleteTarget, intent deleteRequestRow) {
	r := deleteFact(diag.EventTaskDeleteRequested, target.sandbox, target.incarnation, target.key)
	if intent.Source == deleteSourceCLI {
		r.Op = api.MethodDeleteDead
	}
	r.Str(diag.FieldSource, string(intent.Source))
	m.emit(ctx, r)
}

// warnAnswerUnstored records that the answer of target's Delete is not known to be
// stored, and why. A Delete that comes again and the sweep find the same for as
// long as that lasts, so the Manager leaves at most one such record in
// orphanSweepInterval, of whichever task was the first.
func (m *Manager) warnAnswerUnstored(target deleteTarget, err error) {
	now := time.Now()
	last := m.unstoredWarned.Load()
	if last != nil && now.Sub(*last) < orphanSweepInterval || !m.unstoredWarned.CompareAndSwap(last, &now) {
		return
	}
	r := deleteFact(diag.EventTaskDeleteStoreFailed, target.sandbox, target.incarnation, target.key)
	r.Level, r.Result, r.Scope, r.Next = diag.LevelWarn, diag.ResultFailed, diag.ScopeTask, diag.NextRetry
	diag.Classify(err, managerSentinels...).Apply(&r)
	m.emit(context.Background(), r)
}

func deleteExitFields(r *diag.Record, exit api.Exit, sandboxPID int) {
	r.SetNum(diag.NumSubjectPID, int64(sandboxPID)).Int(diag.FieldExitCode, int64(exit.Code)).
		Int(diag.FieldExitSeconds, exit.ExitedAt.Unix()).Int(diag.FieldExitNanos, int64(exit.ExitedAt.Nanosecond()))
}

func (m *Manager) logTombstoneRecordedLocked(row tombstoneRow) {
	if row.BundleIdentity == nil || row.Exit == nil || !row.Exit.Confirmed || row.Exit.ExitedAt.IsZero() {
		return
	}
	r := deleteFact(diag.EventTaskTombstoneRecorded, row.SandboxID, row.SandboxIncarnation, row.Key)
	deleteExitFields(&r, apiExit(*row.Exit), row.SandboxPID)
	phase := "terminal"
	if row.Finalized {
		phase = "finalized"
	}
	r.Str(diag.FieldPhase, phase)
	if intent, ok := m.deleteRequests[row.Key]; ok {
		r.Str(diag.FieldSource, string(intent.Source))
	}
	m.emitLocked(r)
}

// Called only after sendResponse returned nil, before the accepted call's
// lease is released. The API result is the exact frame that was written.
func (call *deleteCall) logAnswered(ctx context.Context, response api.DeleteDeadResponse) {
	m := call.manager
	m.mu.Lock()
	defer m.mu.Unlock()
	r := deleteFact(diag.EventTaskDeleteAnswered, call.lifetime.row.SandboxID, call.lifetime.row.Incarnation, call.key)
	r.Op = api.MethodDeleteDead
	deleteExitFields(&r, response.Exit, response.SandboxPID)
	r.Str(diag.FieldSource, string(deleteSourceCLI)).Str(diag.FieldCode, "OK").Str(diag.FieldWrite, "written")
	m.emit(ctx, r)
}

func (m *Manager) logSandboxRetirementBegunLocked(row sandboxRetirement) {
	r := deleteFact(diag.EventSandboxRetirementBegun, row.SandboxID, row.Incarnation, hostproto.TaskKey{})
	r.Set(diag.IDGroup, m.groupOf(row.SandboxID)).Str(diag.FieldRetirementPhase, row.Phase)
	m.emitLocked(r)
}

func (m *Manager) logSandboxRetiredLocked(row sandboxRetirement) {
	r := deleteFact(diag.EventSandboxRetired, row.SandboxID, row.Incarnation, hostproto.TaskKey{})
	m.emitLocked(r)
}
