package manager

import (
	"context"
	"time"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/node/usecase/recover"
)

// A dead owner channel is not exit evidence. This lifecycle-owned watcher
// stops that exact TaskService run and settles its tasks even if the CRI never
// reaches bootstrap or CLI delete. Each retry retains the original lifetime.
func (m *Manager) finishLostOwner(owner *ownerCapability, lifetime *sandboxLifetime, identity rolerun.Identity) {
	recover.FinishLostOwner(recover.OwnerLoss[rolerun.Ended]{
		Current: func() bool {
			m.mu.Lock()
			current := !m.poisoned && lifetime != nil && m.owners[owner.session] == owner &&
				m.taskServices[owner.sandbox] == identity && m.sandboxLifetimes[owner.sandbox] == lifetime &&
				lifetime.row.OwnerSession == owner.session && !lifetime.row.Retiring
			m.mu.Unlock()
			return current
		},
		WatcherContext: func() context.Context { return owner.watcher.context(m) },
		AttemptTimeout: supervisor.MaxCleanupTimeout,
		RetryDelay:     100 * time.Millisecond,
		Stop: func(ctx context.Context) (rolerun.Ended, error) {
			return m.deps.Runs.Stop(ctx, identity)
		},
		Matches: func(proof rolerun.Ended) bool { return proof.Matches(identity) },
		Retire:  func(proof rolerun.Ended) error { return m.retireTaskServiceContacts(identity, proof) },
		Fence: func(ctx context.Context) error {
			if lifetime == nil {
				return nil
			}
			return m.fenceSandboxAfterTaskServiceLossWithinIncarnation(ctx, owner.sandbox, lifetime)
		},
	})
}
