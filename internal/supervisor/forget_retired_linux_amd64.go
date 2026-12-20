//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
)

// ForgetRetired removes a receipt only after its exact process was acknowledged.
// The owner must retire every mapping and proof consumer before calling it.
// It shares the SpawnID lock with Fence and AcknowledgeExit, so a late replay
// cannot recreate the record after deletion. An absent record is idempotent.
func (s *Supervisor) ForgetRetired(ctx context.Context, identity ProcessIdentity) error {
	if ctx == nil {
		return ErrInvalidConfig
	}
	if s == nil || s.state == nil || identity.Validate() != nil {
		return ErrIdentityMismatch
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	lock := s.lockFor(identity.SpawnID)
	lock.Lock()
	defer lock.Unlock()
	process, err := s.loadRecord(identity)
	if errors.Is(err, ErrUnknownProcess) {
		// Already forgotten: forgetting again is idempotent.
		s.removeRecord(identity.SpawnID)
		return nil
	}
	if err != nil {
		return err
	}
	if process.State != StateRetired || process.ExitProof == nil || !proofMatches(*process.ExitProof, identity) {
		return ErrExitUnproven
	}
	// Fence removes the cgroup before publishing its saved evidence. Recheck
	// those resources after an interrupted ACK before discarding the receipt.
	if err := s.removeProcessCgroup(ctx, process); err != nil {
		return err
	}
	s.closeActive(identity.SpawnID)
	if err := ctx.Err(); err != nil {
		return err
	}
	s.removeRecord(identity.SpawnID)
	return nil
}
