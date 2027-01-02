package manager

import (
	"context"
	"errors"
	"fmt"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"os"
	"sort"
	"time"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
)

// Allow the current TaskService to close its service and drain final
// diagnostics after its Manager transport closes. The remaining cleanup budget
// is for stopping the runs, fencing the Host and retirement.
const (
	finalTaskServiceExitGrace      = 1500 * time.Millisecond
	finalTaskServiceCleanupReserve = supervisor.MaxCleanupTimeout - finalTaskServiceExitGrace
)

func (m *Manager) retireFinalSandbox(ctx context.Context, sandbox string, lifetime *sandboxLifetime, server retirementServer) error {
	if ctx == nil || server == nil {
		return ErrFailedPrecondition
	}
	m.mu.Lock()
	if err := m.validateOrphanRetirementHistory(m.sandboxRetirements[sandbox]); err != nil {
		m.poisonLocked("record_corrupt", "validate", err)
		m.mu.Unlock()
		return err
	}
	// The caller saw a working Manager under an earlier hold of m.mu: one that
	// broke since then begins no retirement.
	if m.poisoned || !m.finalRetirementAdmissionReadyLocked(sandbox, lifetime) {
		m.mu.Unlock()
		return ErrFailedPrecondition
	}
	if lifetime != nil {
		lifetime.row.Retiring = true
	}
	row, exists := m.sandboxRetirements[sandbox]
	if !exists {
		row = sandboxRetirement{SandboxID: sandbox, Phase: sandboxRetirementCleanup}
		if lifetime != nil {
			row.Incarnation = lifetime.row.Incarnation
		} else {
			m.mu.Unlock()
			return ErrFailedPrecondition
		}
		if m.sandboxRetirements == nil {
			m.sandboxRetirements = make(map[string]sandboxRetirement)
		}
		m.sandboxRetirements[sandbox] = row
		m.logSandboxRetirementBegunLocked(row)
	}
	if row.Phase != sandboxRetirementCleanup || lifetime != nil && (row.Orphan || row.Incarnation != lifetime.row.Incarnation) || lifetime == nil && !row.Orphan {
		m.mu.Unlock()
		return ErrCorrupt
	}
	// A created infra can be deleted without passing through Stop: the
	// sandbox's Hosts, and its group's pool entry, end as idle unless another
	// sandbox uses them.
	if lifetime != nil {
		m.endSandboxHostsLocked(sandbox, "infra_delete")
	}
	var closingTaskService rolerun.Identity
	if lifetime != nil {
		owner := m.owners[lifetime.row.OwnerSession]
		if owner != nil && !owner.expired && !leaseDone(owner.lease) && owner.process == m.taskServices[sandbox] {
			closingTaskService = owner.process
		}
	}
	m.mu.Unlock()
	if err := m.quiesceSandboxOwners(ctx, sandbox); err != nil {
		return err
	}
	if err := server.quiesceSandboxIPC(ctx, sandbox); err != nil {
		return err
	}
	m.mu.Lock()
	attempt := m.taskServiceLossAttempts[sandbox]
	m.mu.Unlock()
	if attempt != nil {
		select {
		case <-attempt.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// Every Front run of the sandbox, a run that failed to start included.
	var frontRuns []rolerun.Identity
	for _, run := range m.deps.Runs.Runs(rolerun.RoleFront, sandbox) {
		frontRuns = append(frontRuns, run.Identity)
	}
	// Every TaskService run of the sandbox, a run that failed to start
	// included, is the census the resources are retired against.
	var taskServiceRuns []rolerun.Identity
	for _, run := range m.deps.Runs.Runs(rolerun.RoleTaskService, sandbox) {
		taskServiceRuns = append(taskServiceRuns, run.Identity)
		if !run.Ended && run.Identity == closingTaskService {
			wait := finalTaskServiceExitGrace
			if deadline, ok := ctx.Deadline(); ok {
				wait = min(wait, time.Until(deadline)-finalTaskServiceCleanupReserve)
			}
			if wait > 0 {
				grace, cancel := context.WithTimeout(ctx, wait)
				// The end of the run only ends the grace period. Resource
				// retirement still stops each run and takes its ended evidence.
				_ = m.deps.Runs.Wait(grace, closingTaskService)
				cancel()
			}
			if err := ctx.Err(); err != nil {
				return err
			}
		}
	}
	if directory, noted := m.taskServiceDirectory(sandbox); noted {
		if err := m.retireTaskServiceResources(ctx, sandbox, directory, taskServiceRuns); err != nil {
			return err
		}
	} else {
		_, path, _, err := m.taskServiceDirectoryPaths(sandbox)
		if err != nil {
			return err
		}
		if _, err := os.Lstat(path); m.deps.GatewayAssignments == nil && !errors.Is(err, os.ErrNotExist) {
			return ErrUncertainCleanup
		}
		if _, published := m.taskServiceSocket(sandbox); published {
			return ErrUncertainCleanup
		}
		if err := m.retireTaskServiceResourceWriters(ctx, taskServiceRuns); err != nil {
			return err
		}
	}
	if err := m.forgetRetirementFronts(ctx, sandboxRetirement{SandboxID: sandbox, Runs: frontRuns}); err != nil {
		return err
	}
	for _, run := range frontRuns {
		proof, err := m.deps.Runs.Stop(ctx, run)
		if err != nil {
			return err
		}
		if !proof.Matches(run) {
			return ErrUncertainCleanup
		}
	}
	hosts, err := m.quiesceFinalRetirementHosts(ctx, sandbox)
	if err != nil {
		return err
	}
	if err := m.lockHostExit(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	if m.poisoned || !m.finalRetirementAdmissionReadyLocked(sandbox, lifetime) {
		m.mu.Unlock()
		m.unlockHostExit()
		return ErrFailedPrecondition
	}
	err = m.validateFinalHostTargetsLocked(sandbox, hosts)
	var manifest sandboxRetirement
	if err == nil {
		manifest, err = m.snapshotSandboxRetirementLocked(sandbox, lifetime)
		if err != nil {
			err = fmt.Errorf("snapshot final sandbox metadata: %w", err)
		}
	}
	if err == nil {
		manifest.Hosts = hosts
		manifest.Processes, err = m.finalRetirementProcessManifestLocked(sandbox, hosts)
	}
	if err == nil {
		manifest.Runs, err = m.finalRetirementRunManifestLocked(sandbox, append(taskServiceRuns, frontRuns...))
	}
	if err == nil && !validSandboxRetirement(manifest) {
		err = fmt.Errorf("validate final process manifest: %w", ErrCorrupt)
	}
	if err == nil {
		manifest.Phase = sandboxRetirementPruning
		m.sandboxRetirements[sandbox] = manifest
		// From here on any failure must fail-stop. Another sandbox must not
		// compute "last Host consumer" on a partial prune. The snapshot and
		// the prune share this uninterrupted m.mu lock.
		err = m.pruneSandboxRetirementLocked(manifest)
		if err != nil {
			err = fmt.Errorf("prune final sandbox metadata: %w", err)
		}
		if err == nil {
			m.dropRetiredSandboxMemoryLocked(sandbox)
		}
		if err == nil {
			manifest.Phase = sandboxRetirementForgetting
			m.sandboxRetirements[sandbox] = manifest
		}
		if err != nil {
			m.poisonLocked("cleanup_uncertain", "cleanup", err)
		}
	}
	m.mu.Unlock()
	m.unlockHostExit()
	if err != nil {
		return err
	}
	server.forgetBootstrap(sandbox)
	return m.finishSandboxRetirementWithPrune(ctx, manifest, true)
}

// finalRetirementProcessManifestLocked names the Hosts the forgetting phase
// forgets: each exited (retired with its proof, or failed-retired) and used by
// no other sandbox.
func (m *Manager) finalRetirementProcessManifestLocked(sandbox string, hosts []retirementHostTasks) ([]supervisor.ProcessIdentity, error) {
	var result []supervisor.ProcessIdentity
	for _, target := range hosts {
		foreign := false
		for _, task := range m.tasks {
			foreign = foreign || task.Host == target.Identity && task.SandboxID != sandbox
		}
		// Another sandbox's key in this Host's sealed batch also uses it.
		if batch, ok := m.hostExits[target.Identity.SpawnID]; ok {
			for _, key := range batch.Tasks {
				foreign = foreign || m.sandboxOfKeyLocked(key) != sandbox
			}
		}
		if foreign {
			continue
		}
		process, err := m.deps.Supervisor.Process(target.Identity.SpawnID)
		if err != nil {
			return nil, err
		}
		if process.Identity() != target.Identity {
			return nil, ErrUncertainCleanup
		}
		if process.Validate() != nil || process.Role != supervisor.RoleHost || !exitedProcessState(process) {
			return nil, fmt.Errorf("validate final process manifest: %w", ErrCorrupt)
		}
		result = append(result, target.Identity)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].SpawnID < result[j].SpawnID })
	return result, nil
}

// exitedProcessState reports a supervisor record that is retired with its
// exit proof, or failed-retired with no proof or a matching one.
func exitedProcessState(process supervisor.ProcessRecord) bool {
	switch process.State {
	case supervisor.StateRetired:
		return process.ExitProof != nil && process.ExitProof.Matches(process.Identity())
	case supervisor.StateFailedRetired:
		return process.ExitProof == nil || process.ExitProof.Matches(process.Identity())
	}
	return false
}

// finalRetirementRunManifestLocked names the runs the retirement forgets: the
// census taken before cleanup, which must still be every run of the sandbox,
// each ended.
func (m *Manager) finalRetirementRunManifestLocked(sandbox string, census []rolerun.Identity) ([]rolerun.Identity, error) {
	joined := make(map[rolerun.Identity]bool, len(census))
	for _, run := range census {
		joined[run] = true
	}
	current := append(m.deps.Runs.Runs(rolerun.RoleTaskService, sandbox), m.deps.Runs.Runs(rolerun.RoleFront, sandbox)...)
	if len(current) != len(joined) {
		return nil, ErrUncertainCleanup
	}
	var result []rolerun.Identity
	for _, run := range current {
		if !joined[run.Identity] || !run.Ended {
			return nil, ErrUncertainCleanup
		}
		result = append(result, run.Identity)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].RunID < result[j].RunID })
	return result, nil
}

func (m *Manager) dropRetiredSandboxMemoryLocked(sandbox string) {
	lifetime, retirement := m.sandboxLifetimes[sandbox], m.sandboxRetirements[sandbox]
	for key, task := range m.tasks {
		if task.SandboxID != sandbox {
			continue
		}
		m.removeTaskLocked(key)
		delete(m.byOwnerSequence, ownerSequence{session: key.Generation.OwnerSession, sequence: key.Generation.CreateSequence})
		delete(m.latestBySandboxTask, sandboxTaskKey(sandbox, key.TaskID))
	}
	for key, tomb := range m.tombstones {
		if tomb.SandboxID == sandbox {
			delete(m.tombstones, key)
		}
	}
	// The sandbox's names in the Host exit batches went with the prune: a gone
	// Host nothing names any more is dropped.
	m.dropUnnamedHostLivesLocked()
	for key, intent := range m.deleteRequests {
		if intent.SandboxID == sandbox {
			delete(m.deleteRequests, key)
		}
	}
	for key, owner := range m.owners {
		if owner.sandbox == sandbox {
			if owner.netns != nil {
				_ = owner.netns.Close()
				owner.netns = nil
			}
			delete(m.owners, key)
		}
	}
	for key, owner := range m.ownerRows {
		if owner.SandboxID == sandbox {
			delete(m.ownerRows, key)
		}
	}
	for key, contact := range m.taskServiceContacts {
		if contact.sandbox == sandbox {
			delete(m.taskServiceContacts, key)
		}
	}
	// The groups the sandbox's apps ran in stay noted until the retirement's
	// last step, which forgets them.
	delete(m.sandboxLifetimes, sandbox)
	delete(m.taskServiceLossAttempts, sandbox)
	delete(m.taskServiceRetirements, sandbox)
	delete(m.taskServices, sandbox)
	m.clearSandboxFenceLocked(sandbox)
	m.forgetObservedSandboxLocked(sandbox)
	// A closed group stays closed until the reopen rule's facts allow it. A
	// published Host may have no task binding after an admission refusal;
	// pruning the final task does not reopen admission while that Host is
	// held (host_held).
	m.logSandboxRecordsPrunedLocked(retirement, lifetime)
}
