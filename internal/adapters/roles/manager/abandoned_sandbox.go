package manager

import (
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
)

const defaultAbandonedSandboxAfter = time.Hour

// Retention discards only results whose individual exits are already proven.
// An outstanding response wins admission under the same Manager lock used by
// TaskServiceContact and CLI DeleteDead.
func (m *Manager) abandonedSandboxEligibleLocked(sandbox string, lifetime *sandboxLifetime, now time.Time) bool {
	if lifetime == nil || m.sandboxLifetimes[sandbox] != lifetime || lifetime.row.TaskServiceLostAt.IsZero() || lifetime.row.Retiring || lifetime.accepted != 0 {
		return false
	}
	if m.taskServiceActivityLocked(sandbox, lifetime) != 0 {
		return false
	}
	latest := lifetime.row.TaskServiceLostAt
	for _, at := range []time.Time{lifetime.row.LastCRIContact, lifetime.row.LastAdapterStart} {
		if at.After(latest) {
			latest = at
		}
	}
	after := m.cfg.AbandonedSandboxAfter
	if after <= 0 {
		after = defaultAbandonedSandboxAfter
	}
	if now.Before(latest.Add(after)) {
		return false
	}
	found := false
	for _, task := range m.tasks {
		if task.SandboxID != sandbox {
			continue
		}
		if terminalCreateAbort(task) {
			continue
		}
		if task.SandboxIncarnation != lifetime.row.Incarnation || unsettledDeleteCreate(task) || !taskExitConfirmed(task) || !validBundleMetadata(task.BundleIdentity, task.AnnotationFamily) {
			return false
		}
		found = true
	}
	for _, row := range m.tombstones {
		if row.SandboxID != sandbox {
			continue
		}
		if row.Exit == nil && (row.FrontAbortDisposition == frontAbortShared || row.FrontAbortDisposition == frontAbortReleased) {
			continue
		}
		if row.SandboxIncarnation != lifetime.row.Incarnation || row.Exit == nil || !row.Exit.Confirmed || !validBundleMetadata(row.BundleIdentity, row.AnnotationFamily) {
			return false
		}
		found = true
	}
	return found
}

// The barrier (Retiring and Abandoned) precedes the batch of intents.
// Abandoned distinguishes this batch from ordinary final retirement; a later
// sweep fills missing intents without measuring a second retention period.
func (m *Manager) beginAbandonedSandboxDeletionLocked(sandbox string, lifetime *sandboxLifetime, now time.Time) (bool, error) {
	if !m.ready || m.poisoned {
		return false, ErrManagerNotReady
	}
	began := false
	if !lifetime.row.Abandoned {
		if !m.abandonedSandboxEligibleLocked(sandbox, lifetime, now) {
			return false, nil
		}
		lifetime.row.Retiring, lifetime.row.Abandoned = true, true
		began = true
	}
	if m.sandboxLifetimes[sandbox] != lifetime || !lifetime.row.Retiring || lifetime.row.TaskServiceLostAt.IsZero() {
		return false, ErrCorrupt
	}
	targets := make(map[hostproto.TaskKey]deleteTarget)
	for key, task := range m.tasks {
		if task.SandboxID != sandbox || terminalCreateAbort(task) {
			continue
		}
		if !taskExitConfirmed(task) || unsettledDeleteCreate(task) {
			return false, ErrCorrupt
		}
		targets[key] = deleteTargetForTask(task)
	}
	for key, row := range m.tombstones {
		if row.SandboxID != sandbox {
			continue
		}
		if row.Exit == nil && (row.FrontAbortDisposition == frontAbortShared || row.FrontAbortDisposition == frontAbortReleased) {
			continue
		}
		if _, present := targets[key]; !present {
			targets[key] = deleteTargetForTombstone(row)
		}
	}
	for _, target := range targets {
		if target.incarnation != lifetime.row.Incarnation || target.exit == nil || !target.exit.Confirmed || !validBundleMetadata(target.identity, target.family) {
			m.poisonLocked("record_corrupt", "intent", ErrCorrupt)
			return false, ErrCorrupt
		}
		if _, exists := m.deleteRequests[target.key]; !exists {
			began = true
		}
		if _, err := m.recordDeleteRequestLocked(target, deleteSourceAbandoned, false); err != nil {
			return false, err
		}
	}
	if began {
		m.signalSandboxLocked(lifetime)
	}
	return began, nil
}

func (m *Manager) markSandboxTaskServiceLostLocked(sandbox string, at time.Time) {
	lifetime := m.sandboxLifetimes[sandbox]
	if lifetime == nil || !lifetime.row.TaskServiceLostAt.IsZero() {
		return
	}
	lifetime.row.TaskServiceLostAt = at.UTC()
	m.signalSandboxLocked(lifetime)
}

const orphanSweepInterval = 10 * time.Second

func (m *Manager) startSandboxRetention() {
	ticket, ok := m.reserveManagerWorker()
	if !ok {
		return
	}
	ticket.start(func() {
		interval := min(time.Second, max(10*time.Millisecond, m.cfg.AbandonedSandboxAfter/10))
		timer := time.NewTicker(interval)
		defer timer.Stop()
		// The orphan sweep walks every sandbox the Manager knows of; it is a
		// safety net for sandboxes without a lifetime. The sweep of retained
		// task records reads one bundle per finalized app task, and that of
		// gone bundles one per ended or unstarted task with no Delete. All run
		// at most every 10 s.
		var orphanSwept time.Time
		var goneBundles map[hostproto.TaskKey]bool
		for {
			m.mu.Lock()
			if !m.ready || m.poisoned {
				m.mu.Unlock()
				return
			}
			now := time.Now().UTC()
			for sandbox, lifetime := range m.sandboxLifetimes {
				m.scheduleFinalSandboxRetirementLocked(sandbox)
				began, err := m.beginAbandonedSandboxDeletionLocked(sandbox, lifetime, now)
				if err != nil {
					m.poisonLocked("record_corrupt", "intent", err)
					break
				}
				if began {
					m.scheduleSandboxDeletionLocked(sandbox, lifetime)
				}
			}
			m.mu.Unlock()
			if time.Since(orphanSwept) >= orphanSweepInterval {
				orphanSwept = time.Now()
				m.scheduleOrphanSandboxRetirements()
				goneBundles = m.sweepGoneBundleTasks(goneBundles)
				m.sweepRetainedRecords()
			}
			select {
			case <-m.lifecycleContext().Done():
				return
			case <-timer.C:
			}
		}
	})
}
