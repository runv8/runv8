package hostpool

import (
	"context"
	"errors"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/supervisor"
)

// FailedStart returns the group's retained failed Host start: the identity
// Spawn returned (complete, partial with only its SpawnID, or empty when no
// spawn was made) and the HostID of its socket directory ("" when no
// allocation note was made). A failed start is retained only while something
// of it is in doubt; ok is false for any other entry.
func (p *Pool) FailedStart(group string) (identity supervisor.ProcessIdentity, hostID string, ok bool) {
	if p == nil {
		return supervisor.ProcessIdentity{}, "", false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	startup := p.groups[group]
	if !hostStartupPublished(startup) || startup.err == nil || startup.backend != nil {
		return supervisor.ProcessIdentity{}, "", false
	}
	return startup.identity, startup.hostID, true
}

// RetireFailedStart settles a retained failed start that left no process:
// its spawn, if any, was settled by the Supervisor (SettleFailedSpawn
// returned no evidence), so every record of the HostID is failed-retired.
// The Host's socket directory is retired by the pool's note (removed, or
// confirmed absent), the records are forgotten, and the group's entry is
// dropped. An error leaves the entry for a later attempt.
func (p *Pool) RetireFailedStart(ctx context.Context, group, hostID string) error {
	if p == nil || ctx == nil {
		return api.ErrFailedPrecondition
	}
	p.mu.Lock()
	startup := p.groups[group]
	valid := hostStartupPublished(startup) && startup.err != nil && startup.backend == nil && startup.hostID == hostID &&
		(startup.identity.SpawnID == "" || startup.identity.SubjectID == hostID)
	p.mu.Unlock()
	if !valid {
		return api.ErrFailedPrecondition
	}
	if hostID != "" {
		if err := p.retireFailedHostDirectory(ctx, hostID); err != nil {
			return err
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.groups[group] == startup {
		delete(p.groups, group)
	}
	return nil
}

func (p *Pool) retireFailedHostDirectory(ctx context.Context, hostID string) error {
	if row, noted := p.hostDirectory(hostID); noted {
		// The note names the directory: it is retired as a startup cleanup
		// does, and its failed-retired writers are forgotten.
		cleanupCtx, cancel := context.WithTimeout(ctx, supervisor.MaxCleanupTimeout)
		defer cancel()
		writers, err := p.confirmHostDirectoryWriters(cleanupCtx, row)
		if err != nil {
			return err
		}
		for _, writer := range writers {
			if writer.record.State != supervisor.StateFailedRetired || !writer.failed.Matches(writer.record) {
				return api.ErrUncertainCleanup
			}
		}
		if err := p.cleanupUnreadyHostDirectory(cleanupCtx, row); err != nil && !errors.Is(err, supervisor.ErrNotFound) {
			return err
		}
		for _, writer := range writers {
			if err := p.spawn.ForgetFailedRetired(cleanupCtx, writer.record); err != nil {
				return err
			}
		}
	}
	// No note (an earlier cleanup removed the directory and its note): forget
	// the records it left, then confirm the directory is absent.
	cleanupCtx, cancel := context.WithTimeout(ctx, supervisor.MaxCleanupTimeout)
	defer cancel()
	processes, err := p.spawn.Processes(supervisor.RoleHost, hostID)
	if err != nil {
		return err
	}
	for _, process := range processes {
		if process.State != supervisor.StateFailedRetired {
			return api.ErrUncertainCleanup
		}
		proof, err := p.spawn.ConfirmFailedRetired(cleanupCtx, process)
		if err != nil {
			return err
		}
		if !proof.Matches(process) {
			return api.ErrUncertainCleanup
		}
		if err := p.spawn.ForgetFailedRetired(cleanupCtx, process); err != nil {
			return err
		}
	}
	return p.failedHostDirectoryAbsent(hostID)
}
