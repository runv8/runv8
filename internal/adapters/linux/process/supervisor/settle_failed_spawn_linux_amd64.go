//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"

	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"golang.org/x/sys/unix"
)

// SettleFailedSpawn settles the spawn of a failed or uncertain start by its
// SpawnID, from this Supervisor's own record; the caller needs no identity
// beyond the ID. The owner must have stopped every producer of the spawn (the
// start has returned).
//
// A record with a complete identity (committed, or a rollback that proved the
// process exit) is fenced as Fence does: its cgroup is emptied, the exit is
// proven, and the ProcessExitedEvidence is returned for the owner to
// acknowledge. Any other record had no complete process: its cgroup, when one
// was made, is emptied and removed, the record becomes failed-retired, and nil
// evidence is returned; the owner then retires its consumers and calls
// ForgetFailedRetired. A record already forgotten had its resources confirmed
// inactive first, so it also returns nil evidence.
func (s *Supervisor) SettleFailedSpawn(ctx context.Context, spawnID string) (Evidence, error) {
	if s == nil || s.state == nil || len(spawnID) != spawnIDLength || !isLowerHex(spawnID) {
		return nil, ErrIdentityMismatch
	}
	if ctx == nil {
		return nil, ErrInvalidConfig
	}
	process, err := s.getRecord(spawnID)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	switch {
	case process.State == StateCommitted || process.State == StateFenced || process.State == StateRetired ||
		process.State == StateFailedRetired && process.ExitProof != nil && process.Role == RoleHost:
		return s.Fence(ctx, process.Identity())
	case process.State == StateIntent || process.State == StateFailedRetired:
	default:
		return nil, ErrCorrupt
	}
	unlock := s.state.locks.Lock(spawnID)
	defer unlock()
	current, err := s.getRecord(spawnID)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if current.State != process.State {
		return nil, ErrIdentityMismatch // changed under the caller: settle again
	}
	cleanupCtx, cancel := context.WithTimeout(ctx, s.state.cleanupTimeout)
	defer cancel()
	if current.State == StateFailedRetired {
		if err := s.confirmFailedRetiredInactive(cleanupCtx, current); err != nil {
			s.logExitUnconfirmed(current.Identity(), err)
			return nil, err
		}
		return nil, nil
	}
	// An intent: no process was committed. A clone, if one ran, is inside the
	// recorded cgroup, which is emptied and removed as a rollback does. With no
	// recorded cgroup handle no clone was made (the clone needs it): an empty
	// directory left at the record's path is removed by its private name, and
	// the kernel refuses a populated one.
	if current.CgroupInode != 0 && current.CgroupIdentity != nil {
		probe := current
		probe.PID = 0 // an intent records no start ticks: its PID, if any, is no identity
		method, err := s.exitProven(cleanupCtx, probe, true)
		if err != nil {
			s.logExitUnconfirmed(current.Identity(), err)
			return nil, err
		}
		if method == ExitCgroupEmpty {
			s.logFenceFact(diag.EventCgroupEmptyConfirmed, current.Identity(), string(method))
		}
	} else if isDedicatedRecord(current) {
		// No Host was committed: the generation is the journal's, and ends when
		// its lock is free and the system proves it over. Its unit's cgroup is
		// systemd's and is never removed here.
		if !settleGeneration(cleanupCtx, s.state.cfg.DedicatedJournal, spawnID) {
			s.logExitUnconfirmed(current.Identity(), ErrExitUnproven)
			return nil, ErrExitUnproven
		}
	} else {
		if err := s.verifyRoot(); err != nil {
			return nil, err
		}
		err := s.state.handleKernel.Unlinkat(int(s.state.root.Fd()), current.CgroupPath, unix.AT_REMOVEDIR)
		if err != nil && !errors.Is(err, unix.ENOENT) {
			s.logExitUnconfirmed(current.Identity(), err)
			return nil, errors.Join(ErrExitUnproven, err)
		}
	}
	current.State, current.PID, current.StartTimeTicks, current.ExitProof = StateFailedRetired, 0, 0, nil
	s.putRecord(current)
	if err := s.confirmFailedRetiredInactive(cleanupCtx, current); err != nil {
		s.logExitUnconfirmed(current.Identity(), err)
		return nil, err
	}
	return nil, nil
}
