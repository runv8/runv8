//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"reflect"
	"syscall"
)

// ConfirmFailedRetired verifies inactive failed-start resources but retains the
// record, allowing owned filesystem consumers to retire before Forget.
// Pass a bounded context and an exact record as Process returned it. The owner must
// already have stopped and joined all spawn/registration producers for it.
func (s *Supervisor) ConfirmFailedRetired(ctx context.Context, expected ProcessRecord) (FailedStartRetiredEvidence, error) {
	if err := s.validateFailedRetired(ctx, expected); err != nil {
		return FailedStartRetiredEvidence{}, err
	}
	lock := s.lockFor(expected.SpawnID)
	lock.Lock()
	defer lock.Unlock()
	current, err := s.loadExactFailedRetired(expected)
	if err != nil {
		return FailedStartRetiredEvidence{}, err
	}
	if err := s.confirmFailedRetiredInactive(ctx, current); err != nil {
		return FailedStartRetiredEvidence{}, err
	}
	return FailedStartRetiredEvidence{record: current, valid: true}, nil
}

func (s *Supervisor) validateFailedRetired(ctx context.Context, expected ProcessRecord) error {
	if ctx == nil {
		return ErrInvalidConfig
	}
	if s == nil || s.state == nil || expected.Validate() != nil {
		return ErrIdentityMismatch
	}
	if expected.State != StateFailedRetired {
		return ErrExitUnproven
	}
	if expected.ExitProof != nil && !proofMatches(*expected.ExitProof, expected.Identity()) {
		return ErrIdentityMismatch
	}
	return ctx.Err()
}

// Caller holds the SpawnID lock. Absence is never inactivity evidence.
func (s *Supervisor) loadExactFailedRetired(expected ProcessRecord) (ProcessRecord, error) {
	current, err := s.getRecord(expected.SpawnID)
	if errors.Is(err, ErrNotFound) {
		return ProcessRecord{}, ErrUnknownProcess
	}
	if err != nil {
		return ProcessRecord{}, err
	}
	if !reflect.DeepEqual(current, expected) {
		return ProcessRecord{}, ErrIdentityMismatch
	}
	return current, nil
}

func (s *Supervisor) confirmFailedRetiredInactive(ctx context.Context, current ProcessRecord) error {
	if differentKernelBoot(current.KernelBootID, s.state.kernelBootID) {
		s.closeActive(current.SpawnID)
		return ctx.Err()
	}
	if err := recordedPIDGone(ctx, current, s.state.handleKernel); err != nil {
		return err
	}
	if current.CgroupInode != 0 {
		if err := s.removeProcessCgroup(ctx, current); err != nil {
			return err
		}
	} else {
		if err := s.verifyRoot(); err != nil {
			return err
		}
		fd, _, err := s.openCgroup(current.CgroupPath)
		if err == nil {
			_ = fd.Close()
			return ErrExitUnproven
		}
		if !errors.Is(err, syscall.ENOENT) {
			return err
		}
	}
	s.closeActive(current.SpawnID)
	return ctx.Err()
}
