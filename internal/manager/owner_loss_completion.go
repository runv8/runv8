package manager

import (
	"context"
	"github.com/runv8/runv8/internal/rolerun"
	"time"

	"github.com/runv8/runv8/internal/supervisor"
)

// A dead owner channel is not exit evidence. This lifecycle-owned watcher
// stops that exact TaskService run and settles its tasks even if the CRI never
// reaches bootstrap or CLI delete. Each retry retains the original lifetime.
func (m *Manager) finishLostOwner(owner *ownerCapability, lifetime *sandboxLifetime, identity rolerun.Identity) {
	for {
		m.mu.Lock()
		current := !m.poisoned && lifetime != nil && m.owners[owner.session] == owner && m.taskServices[owner.sandbox] == identity && m.sandboxLifetimes[owner.sandbox] == lifetime && lifetime.row.OwnerSession == owner.session && !lifetime.row.Retiring
		m.mu.Unlock()
		if !current || owner.watcher.context(m).Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(owner.watcher.context(m), supervisor.MaxCleanupTimeout)
		proof, err := m.deps.Runs.Stop(ctx, identity)
		if err == nil && proof.Matches(identity) {
			err = m.retireTaskServiceContacts(identity, proof)
			if err == nil && lifetime != nil {
				err = m.fenceSandboxAfterTaskServiceLossWithinIncarnation(ctx, owner.sandbox, lifetime)
			}
		} else if err == nil {
			err = ErrUncertainCleanup
		}
		cancel()
		if err == nil {
			return
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-owner.watcher.context(m).Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
