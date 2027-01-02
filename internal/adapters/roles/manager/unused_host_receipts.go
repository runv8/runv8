package manager

import (
	"context"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
)

// The last step of the end of a Host no task was ever bound to
// (host_end.go): its Supervisor record is forgotten once its exit is
// acknowledged, its endpoints cleaned and its pool entry released. There is no
// startup pass: the supervisor's table is in memory and a Manager restart
// starts empty. A sandbox manifest owns its own receipts; this step never
// takes them.

// sandboxRetirementNamesHostLocked reports whether a sandbox retirement's
// manifest names identity.
func (m *Manager) sandboxRetirementNamesHostLocked(identity supervisor.ProcessIdentity) bool {
	for _, row := range m.sandboxRetirements {
		for _, process := range row.Processes {
			if process == identity {
				return true
			}
		}
		for _, host := range row.Hosts {
			if host.Identity == identity {
				return true
			}
		}
	}
	return false
}

func (m *Manager) forgetUnusedHostReceipt(ctx context.Context, life *hostLife) error {
	if err := m.lockHostExit(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	identity := life.identity
	err := m.unusedHostReceiptReadyLocked(life)
	server := m.retirementIPC
	m.mu.Unlock()
	m.unlockHostExit()
	if err != nil {
		return err
	}
	if server == nil {
		return ErrFailedPrecondition
	}
	if err := m.quiesceHostEvents(ctx, identity); err != nil {
		return err
	}
	// Producer joins run without Manager.mu. Recheck after that gap; the
	// Supervisor's forget then runs outside m.mu (nothing can name a Host
	// that is gone and unassigned again).
	m.mu.Lock()
	err = m.unusedHostReceiptReadyLocked(life)
	m.mu.Unlock()
	if err != nil {
		return err
	}
	if err := m.deps.Supervisor.ForgetRetired(ctx, identity); err != nil {
		return err
	}
	return m.forgetRetiredHostBookkeeping(identity)
}

func (m *Manager) unusedHostReceiptReadyLocked(life *hostLife) error {
	if !m.ready || m.poisoned || m.lifecycleContext().Err() != nil {
		return ErrManagerNotReady
	}
	if !hostCleanedLocked(life) || !life.receipt {
		return ErrFailedPrecondition
	}
	if m.sandboxRetirementNamesHostLocked(life.identity) {
		return ErrFailedPrecondition
	}
	return m.hostReceiptConsumersAbsentLocked(life.identity)
}

func (m *Manager) hostReceiptConsumersAbsentLocked(identity supervisor.ProcessIdentity) error {
	if err := m.checkRetirementHostConsumers(identity); err != nil {
		return err
	}
	if _, exited := m.hostExits[identity.SpawnID]; exited {
		return ErrFailedPrecondition
	}
	if m.deps.Hosts.HasHostIdentity(identity) {
		return ErrFailedPrecondition
	}
	return nil
}

// Called after all exact Host producers joined and Supervisor.Forget succeeded.
// A stale pump snapshot still rechecks the task pointer before registration.
func (m *Manager) forgetRetiredHostBookkeeping(identity supervisor.ProcessIdentity) error {
	pumps := m.deps.Hosts.HostEvents()
	if pumps == nil {
		return ErrFailedPrecondition
	}
	return pumps.Forget(identity, func(joined func() error, drop func()) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		if err := m.hostReceiptConsumersAbsentLocked(identity); err != nil {
			return err
		}
		if err := joined(); err != nil {
			return err
		}
		drop()
		return nil
	})
}
