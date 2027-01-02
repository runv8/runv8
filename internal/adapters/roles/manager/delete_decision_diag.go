package manager

import (
	"context"
	"math"
	"strconv"

	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// The caller holds m.mu. Assignment precedes every logger/enqueue check, so
// missing observations cannot reuse a decision number. Exhaustion makes the
// observation unavailable; it never changes an API result or cleanup state.
func (m *Manager) nextDeleteDecisionSeqLocked() uint64 {
	if m.deleteDecisionSeq >= math.MaxInt64 {
		return 0
	}
	m.deleteDecisionSeq++
	return m.deleteDecisionSeq
}

func (m *Manager) deleteDecisionFactLocked(event, sandbox, task string, sequence uint64) diag.Record {
	r := diag.New(diag.LevelInfo, event)
	r.Op = api.MethodDeleteDead
	r.Set(diag.IDSandbox, sandbox).Set(diag.IDTask, task).SetNum(diag.NumDecisionSeq, int64(sequence))
	lifetime := m.sandboxLifetimes[sandbox]
	present, abandoned, retiring := lifetime != nil, false, false
	if lifetime != nil {
		abandoned, retiring = lifetime.row.Abandoned, lifetime.row.Retiring
		r.Set(diag.IDSandboxIncarnation, strconv.FormatUint(lifetime.row.Incarnation, 10))
	}
	phase := string(m.sandboxRetirements[sandbox].Phase)
	if phase == "" {
		phase = "none"
	}
	r.Str(diag.FieldLifetimePresent, strconv.FormatBool(present)).
		Str(diag.FieldAbandoned, strconv.FormatBool(abandoned)).
		Str(diag.FieldRetiring, strconv.FormatBool(retiring)).Str(diag.FieldRetirementPhase, phase)
	return r
}

// Snapshot the actual decision, not a later unlocked lookup. Only public IDs
// and existing RPC correlation enter this fact; no TaskKey/owner capability.
func (m *Manager) logDeleteRefusedLocked(ctx context.Context, request api.DeleteDeadRequest, reason string) {
	sequence := m.nextDeleteDecisionSeqLocked()
	if sequence == 0 {
		return
	}
	r := m.deleteDecisionFactLocked(diag.EventTaskDeleteRefused, request.SandboxID, request.TaskID, sequence)
	r.Result, r.Reason = diag.ResultRefused, reason
	m.emit(ctx, r)
}

// The original lifetime and manifest were captured by the memory-drop caller
// under the same mutex. Only the history of a sandbox that was not abandoned can certify the pruning;
// no inferred incarnation is attached to an absent lifetime.
func (m *Manager) logSandboxRecordsPrunedLocked(row sandboxRetirement, lifetime *sandboxLifetime) {
	sequence := m.nextDeleteDecisionSeqLocked()
	if sequence == 0 || lifetime == nil || lifetime.row.Abandoned || !lifetime.row.Retiring ||
		row.Orphan || row.Phase != sandboxRetirementPruning || row.Incarnation != lifetime.row.Incarnation {
		return
	}
	r := m.deleteDecisionFactLocked(diag.EventSandboxRecordsPruned, row.SandboxID, "", sequence)
	r.Op, r.Result = "delete", diag.ResultOK
	r.Set(diag.IDSandboxIncarnation, strconv.FormatUint(row.Incarnation, 10))
	m.emit(context.Background(), r)
}
