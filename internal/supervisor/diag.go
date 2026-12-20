package supervisor

import (
	"context"
	"errors"
	"strconv"

	"github.com/runv8/runv8/internal/diag"
)

func processRole(r *diag.Record, identity ProcessIdentity) {
	switch identity.Role {
	case RoleHost:
		r.Str(diag.FieldRole, string(identity.Role)).Set(diag.IDGroup, identity.SubjectID)
	}
}

func processSubject(r *diag.Record, identity ProcessIdentity) {
	processRole(r, identity)
	if identity.PID > 0 && identity.StartTimeTicks > 0 {
		r.SetNum(diag.NumSubjectPID, int64(identity.PID)).SetNum(diag.NumSubjectStart, int64(identity.StartTimeTicks))
	}
}

func (s *Supervisor) logSpawnFact(event string, identity ProcessIdentity, stage string) {
	writer := s.state.cfg.Diag
	if writer == nil {
		return
	}
	level := diag.LevelInfo
	if event == diag.EventSpawnGate {
		if !writer.Debug() {
			return
		}
		level = diag.LevelDebug
	}
	r := diag.New(level, event)
	r.Component, r.Op, r.Result = diag.ComponentSupervisor, "spawn", diag.ResultOK
	processSubject(&r, identity)
	if stage != "" {
		r.Str(diag.FieldStage, stage)
	}
	if event == diag.EventSpawnStarted {
		r.Int(diag.FieldCgroupDevice, int64(identity.CgroupDevice)).Int(diag.FieldCgroupInode, int64(identity.CgroupInode))
	}
	writer.Emit(r)
}

func (s *Supervisor) logSpawnFailed(identity ProcessIdentity, stage string, err error) {
	r := diag.New(diag.LevelWarn, diag.EventSpawnFailed)
	r.Component, r.Op, r.Result = diag.ComponentSupervisor, "spawn", diag.ResultFailed
	r.Reason, r.Scope, r.Next = "startup_failed", diag.ScopeProcess, diag.NextOperator
	if errors.Is(err, ErrUncertainSpawn) {
		r.Result, r.Next = diag.ResultUnknown, diag.NextUnknownOutcome
	}
	processSubject(&r, identity)
	r.Str(diag.FieldStage, stage)
	diag.Classify(err,
		diag.Sentinel{Err: ErrInvalidConfig, Class: diag.ClassInvalidConfig},
		diag.Sentinel{Err: ErrInvalidProcess, Class: diag.ClassInvalidConfig},
		diag.Sentinel{Err: ErrIdentityMismatch, Class: diag.ClassIdentityMismatch},
		diag.Sentinel{Err: ErrUncertainSpawn, Class: diag.ClassUncertain},
	).Apply(&r)
	s.state.cfg.Diag.Emit(r)
}

func (s *Supervisor) logSpawnReadyDeadline(identity ProcessIdentity, stage string, err error) {
	if s.state.cfg.Diag == nil || !errors.Is(err, context.DeadlineExceeded) {
		return
	}
	r := diag.New(diag.LevelWarn, diag.EventDeadlineExpired)
	r.Component, r.Op, r.Result = diag.ComponentSupervisor, "spawn", diag.ResultExpired
	r.Reason, r.Scope, r.Next = "deadline", diag.ScopeProcess, diag.NextOperator
	processSubject(&r, identity)
	r.Str(diag.FieldMethod, "spawn").Str(diag.FieldStage, stage)
	s.state.cfg.Diag.Emit(r)
}

// fenceLogKey scopes diagnostics from shared proof helpers to the Fence call.
// The value grants no authority to signal or retire a process.
type fenceLogKey struct{}

func (s *Supervisor) logFenceFact(event string, identity ProcessIdentity, method string) {
	if s.state.cfg.Diag == nil {
		return
	}
	r := diag.New(diag.LevelInfo, event)
	r.Component, r.Op, r.Result = diag.ComponentSupervisor, "fence", diag.ResultOK
	if event == diag.EventCgroupNotEmpty {
		r.Level, r.Result = diag.LevelWarn, diag.ResultFailed
		r.Reason, r.Scope, r.Next = "exit_unproven", diag.ScopeProcess, diag.NextOperator
	}
	processSubject(&r, identity)
	if method != "" {
		r.Str(diag.FieldMethod, method)
	}
	s.state.cfg.Diag.Emit(r)
}

func (s *Supervisor) logExitUnconfirmed(identity ProcessIdentity, err error) {
	if s.state.cfg.Diag == nil {
		return
	}
	r := diag.New(diag.LevelWarn, diag.EventExitUnconfirmed)
	r.Component, r.Op, r.Result = diag.ComponentSupervisor, "fence", diag.ResultUnknown
	r.Reason, r.Scope, r.Next = "exit_unproven", diag.ScopeProcess, diag.NextUnknownOutcome
	processSubject(&r, identity)
	diag.Classify(err, diag.Sentinel{Err: ErrExitUnproven, Class: diag.ClassExitUnproven}).Apply(&r)
	s.state.cfg.Diag.Emit(r)
}

// logLifecycle counts exit facts independently of the writer and queues the
// committed lifecycle fact (spawn, exit proof, exit acknowledgement).
// The record carries the role, subject, PID, start time and proof method.
func (s *Supervisor) logLifecycle(event string, identity ProcessIdentity, proof *ProcessExitProof, replayed bool) {
	if s == nil || s.state == nil {
		return
	}
	if s.state.cfg.Diag == nil {
		return
	}
	r := diag.New(diag.LevelInfo, event)
	r.Component, r.Result = diag.ComponentSupervisor, diag.ResultOK
	switch event {
	case diag.EventSpawnCommitted:
		r.Op = "spawn"
	case diag.EventProcessExitProven:
		r.Op = "fence"
	default:
		r.Op = "acknowledge"
	}
	processRole(&r, identity)
	r.SetNum(diag.NumSubjectPID, int64(identity.PID)).SetNum(diag.NumSubjectStart, int64(identity.StartTimeTicks))
	if proof != nil {
		r.Str(diag.FieldMethod, string(proof.Method))
		if event == diag.EventProcessExitProven {
			switch proof.Method {
			case ExitCgroupEmpty:
				r.Reason = "emptied"
			case ExitRemovedCgroup:
				r.Reason = "removed_cgroup"
			case ExitOtherBoot:
				r.Reason = "other_boot"
			}
		}
	}
	if event != diag.EventSpawnCommitted {
		r.Str(diag.FieldReplayed, strconv.FormatBool(replayed))
	}
	s.state.cfg.Diag.Emit(r)
}
