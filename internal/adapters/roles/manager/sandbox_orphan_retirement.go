package manager

import (
	"time"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
)

// Discover from owned resources as well as capabilities: a failed bootstrap
// may never have registered an owner at all.
func (m *Manager) scheduleOrphanSandboxRetirements() {
	m.mu.Lock()
	server := m.retirementIPC
	if server == nil || !m.ready || m.poisoned || m.lifecycleContext().Err() != nil {
		m.mu.Unlock()
		return
	}
	candidates := make(map[string]bool)
	for _, owner := range m.ownerRows {
		candidates[owner.SandboxID] = true
	}
	for sandbox := range m.taskServiceDirectories {
		candidates[sandbox] = true
	}
	m.mu.Unlock()
	for _, sandbox := range server.bootstrapSandboxes() {
		candidates[sandbox] = true
	}
	for _, run := range m.deps.Runs.RunsOf(rolerun.RoleTaskService) {
		candidates[run.Identity.SubjectID] = true
	}
	for sandbox := range candidates {
		server.beginOrphanSandboxRetirement(sandbox)
	}
}

func (s *IPCServer) bootstrapSandboxes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	sandboxes := make([]string, 0, len(s.bootstrap))
	for sandbox := range s.bootstrap {
		sandboxes = append(sandboxes, sandbox)
	}
	return sandboxes
}

// A bootstrap can allocate filesystem resources and a TaskService run before the first
// Create allocates a lifetime. Its retirement explicitly has no incarnation;
// neither a task result nor a global counter is invented to clean it up.
func (s *IPCServer) beginOrphanSandboxRetirement(sandbox string) bool {
	var expiredLease *rpcLease
	defer func() {
		if expiredLease != nil {
			expiredLease.close()
		}
	}()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped() {
		return false
	}
	// Keep the bootstrap identity stable through the retirement decision.
	bootstrapFailed := false
	state := s.bootstrap[sandbox]
	if state != nil {
		state.mu.Lock()
		defer state.mu.Unlock()
		if state.bodyDone != nil {
			select {
			case <-state.bodyDone:
			default:
				return false
			}
		}
		bootstrapFailed = state.uncertain != nil && (state.ownerLease == nil || leaseDone(state.ownerLease))
	}
	m := s.manager
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.stopped() || !m.ready || m.poisoned || m.sandboxRetirements[sandbox].SandboxID != "" {
		return false
	}
	if !m.orphanSandboxHistoryAbsentLocked(sandbox) {
		return false
	}
	var deadlineOwner *ownerCapability
	if state != nil && state.bodyDone != nil && state.sandboxID == sandbox && state.uncertain == nil && state.registered && state.published &&
		state.identity == state.registeredIdentity && state.record.Identity == state.identity && !state.record.Retiring {
		owner := m.owners[state.ownerSession]
		if owner != nil && !owner.expired && owner.manager == m && owner.session == state.ownerSession && owner.sandbox == sandbox &&
			owner.bootID == m.bootID && owner.process == state.identity && owner.lease != nil && owner.lease == state.ownerLease &&
			!leaseDone(owner.lease) && m.taskServices[sandbox] == state.identity && m.taskServiceSockets[sandbox] == state.record &&
			owner.createWaitOverLocked() &&
			// An unanswered request puts this off, for at most a sweep interval:
			// retiring the sandbox could cut off its reply.
			(time.Since(owner.createDeadline) >= orphanSweepInterval || !m.taskServiceReplyPendingLocked(owner)) {
			deadlineOwner = owner
		}
	}
	authorized := bootstrapFailed
	for _, owner := range m.owners {
		if owner.sandbox != sandbox {
			continue
		}
		if !owner.expired && !leaseDone(owner.lease) && owner != deadlineOwner {
			return false
		}
		authorized = true
	}
	for _, owner := range m.ownerRows {
		if owner.SandboxID == sandbox && owner.Expired {
			authorized = true
		}
	}
	for _, run := range m.deps.Runs.Runs(rolerun.RoleTaskService, sandbox) {
		authorized = authorized || run.Ended
	}
	if !authorized {
		return false
	}
	row := sandboxRetirement{SandboxID: sandbox, Orphan: true, Phase: sandboxRetirementCleanup}
	if m.sandboxRetirements == nil {
		m.sandboxRetirements = make(map[string]sandboxRetirement)
	}
	m.sandboxRetirements[sandbox] = row
	m.logSandboxRetirementBegunLocked(row)
	// Revoke retained capabilities under the same lock as the retirement. A
	// Create paused before its admission lock cannot publish after this point.
	for _, owner := range m.owners {
		if owner.sandbox == sandbox {
			owner.expired = true
		}
	}
	if deadlineOwner != nil {
		expiredLease = state.ownerLease
	}
	m.scheduleFinalSandboxRetirementLocked(sandbox)
	return true
}

// createWaitOverLocked reports that the owner's wait for its sandbox's first
// Create has ended. Called with Manager.mu held.
func (o *ownerCapability) createWaitOverLocked() bool {
	return !o.createDeadline.IsZero() && !time.Now().Before(o.createDeadline)
}

// Old inline Create callers can have task history without ever allocating a
// sandbox lifetime. An owner that issued a Create sequence is history too.
func (m *Manager) orphanSandboxHistoryAbsentLocked(sandbox string) bool {
	if !fsguard.ValidID(sandbox) || m.sandboxLifetimes[sandbox] != nil {
		return false
	}
	for _, task := range m.tasks {
		if task.SandboxID == sandbox {
			return false
		}
	}
	for _, tomb := range m.tombstones {
		if tomb.SandboxID == sandbox {
			return false
		}
	}
	for _, intent := range m.deleteRequests {
		if intent.SandboxID == sandbox {
			return false
		}
	}
	for _, owner := range m.ownerRows {
		if owner.SandboxID == sandbox && (owner.LastCreateSequence != 0 || owner.FinalizedHighWater != 0) {
			return false
		}
	}
	return true
}

// Orphan contacts may still have pending pre-Create requests. Only the exact
// TaskService run's ended evidence clears those, before metadata snapshot.
func (m *Manager) retirementQuiescenceReadyLocked(sandbox string) bool {
	if lifetime := m.sandboxLifetimes[sandbox]; lifetime != nil {
		pending := m.taskServiceActivityLocked(sandbox, lifetime)
		return lifetime.row.Retiring && lifetime.accepted == 0 && pending == 0
	}
	row := m.sandboxRetirements[sandbox]
	if !row.Orphan || row.Phase != sandboxRetirementCleanup {
		return false
	}
	return m.orphanSandboxHistoryAbsentLocked(sandbox)
}

func (m *Manager) finalRetirementAdmissionReadyLocked(sandbox string, lifetime *sandboxLifetime) bool {
	if lifetime != nil {
		return m.finalSandboxEligibleLocked(sandbox, lifetime)
	}
	return m.retirementQuiescenceReadyLocked(sandbox)
}

func (m *Manager) validateOrphanRetirementHistory(row sandboxRetirement) error {
	if !row.Orphan {
		return nil
	}
	if !m.orphanSandboxHistoryAbsentLocked(row.SandboxID) {
		return ErrCorrupt
	}
	return nil
}
