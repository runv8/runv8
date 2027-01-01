//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"

	"golang.org/x/sys/unix"
)

// checkProcessObservation pins the managed pidfd across a potentially long
// observation. The lifecycle lock covers the snapshot and its validation;
// Fence and exit acknowledgement can run during the observation itself.
func (s *Supervisor) checkProcessObservation(ctx context.Context, identity ProcessIdentity, observe func(ProcessRecord) error) error {
	unlock, locked := s.state.observations.LockUnless(identity.SpawnID, ctx.Done(), nil)
	if !locked {
		return ctx.Err()
	}
	defer unlock()
	process, managed, pidfd, err := s.pinObservation(ctx, identity)
	if err != nil {
		return err
	}
	defer unix.Close(pidfd)
	if err := incarnationLive(pidfd, identity.PID, identity.StartTimeTicks); err != nil {
		return err
	}
	observationErr := observe(process)
	return s.finishObservation(ctx, identity, process, managed, pidfd, observationErr)
}

func (s *Supervisor) pinObservation(ctx context.Context, identity ProcessIdentity) (ProcessRecord, *managedProcess, int, error) {
	unlock, locked := s.state.locks.LockUnless(identity.SpawnID, ctx.Done(), nil)
	if !locked {
		return ProcessRecord{}, nil, -1, ctx.Err()
	}
	defer unlock()
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	process, managed, err := s.liveRecordLocked(ctx, identity)
	if err != nil {
		return ProcessRecord{}, nil, -1, err
	}
	fd, err := unix.FcntlInt(uintptr(managed.pidfd), unix.F_DUPFD_CLOEXEC, 0)
	return process, managed, fd, err
}

func (s *Supervisor) finishObservation(ctx context.Context, identity ProcessIdentity, process ProcessRecord, managed *managedProcess, pidfd int, observationErr error) error {
	unlock, locked := s.state.locks.LockUnless(identity.SpawnID, ctx.Done(), nil)
	if locked {
		defer unlock()
	}
	// The pinned pidfd can prove exit even if the census or the lock wait
	// exhausted the observation budget.
	liveErr := incarnationLive(pidfd, identity.PID, identity.StartTimeTicks)
	if errors.Is(liveErr, ErrNotLive) || errors.Is(liveErr, ErrIdentityMismatch) {
		return liveErr
	}
	if !locked {
		return ctx.Err()
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	current, active, err := s.liveRecordLocked(ctx, identity)
	if err != nil {
		return err
	}
	if active != managed {
		return ErrNotLive
	}
	// The table keeps immutable, owned copies of the record and its fields.
	if current != process {
		return ErrIdentityMismatch
	}
	if observationErr != nil {
		return observationErr
	}
	return liveErr
}

// liveRecordLocked verifies the lifecycle state under state.mu. Its record
// is for read-only use within the observation, so the stored pointers can
// also identify the same record on the final check.
func (s *Supervisor) liveRecordLocked(ctx context.Context, identity ProcessIdentity) (ProcessRecord, *managedProcess, error) {
	if err := ctx.Err(); err != nil {
		return ProcessRecord{}, nil, err
	}
	if s.state.closed {
		return ProcessRecord{}, nil, ErrNotLive
	}
	process, ok := s.state.records[identity.SpawnID]
	if !ok {
		return ProcessRecord{}, nil, ErrUnknownProcess
	}
	if !validProcessRecord(process) || !recordNamesIdentity(process, identity) {
		return ProcessRecord{}, nil, ErrIdentityMismatch
	}
	if err := recordStateLiveness(process.State); err != nil {
		return ProcessRecord{}, nil, err
	}
	managed := activeIncarnation(s.state.active, identity)
	if managed == nil || !managed.ready || managed.pidfd < 0 {
		return ProcessRecord{}, nil, ErrNotLive
	}
	return process, managed, nil
}
