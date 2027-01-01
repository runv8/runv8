package hostpool

import (
	"context"
	"errors"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// RetireFailedStart settles what a failed start that left no process left of
// hostID: its spawn, if any, was settled by the Supervisor (SettleFailedSpawn
// returned no evidence), so every record of the HostID is failed-retired.
// The Host's socket directory is retired by the pool's note (removed, or
// confirmed absent) and the records are forgotten. It goes by the HostID
// alone, not by any pool entry. An error leaves the rest for a later attempt.
func (p *Pool) RetireFailedStart(ctx context.Context, hostID string) error {
	if p == nil || ctx == nil || hostID == "" {
		return api.ErrFailedPrecondition
	}
	return p.retireFailedHostDirectory(ctx, hostID)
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
