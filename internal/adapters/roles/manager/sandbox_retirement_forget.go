package manager

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
)

// The forgetting phase follows the prune: filesystem and asynchronous proof
// consumers already retired. A record already absent from the supervisor was
// forgotten by an earlier attempt; absence never becomes process-exit or
// task-exit evidence.
func (m *Manager) finishSandboxRetirement(ctx context.Context, row sandboxRetirement) error {
	return m.finishSandboxRetirementWithPrune(ctx, row, false)
}

// alreadyPruned is only for the live path straight after the prune. The
// retirement keeps this sandbox closed to writers.
func (m *Manager) finishSandboxRetirementWithPrune(ctx context.Context, row sandboxRetirement, alreadyPruned bool) error {
	if ctx == nil || !validSandboxRetirement(row) || row.Phase != sandboxRetirementForgetting {
		return ErrFailedPrecondition
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	err := m.checkForgettingLocked(row)
	m.mu.Unlock()
	if err != nil {
		return err
	}
	if !alreadyPruned {
		if err := m.lockHostExit(ctx); err != nil {
			return err
		}
		m.mu.Lock() // Serialize the check with task finalization.
		err = m.checkSandboxPrunedLocked(row)
		m.mu.Unlock()
		m.unlockHostExit()
		if err != nil {
			return err
		}
	} else if err := ctx.Err(); err != nil {
		return err
	}
	// Join every Front callback before forgetting any Host it could Fence.
	// The latest retired Front mapping must go first; old identities can then
	// retire their observers against an absent mapping without a successor.
	if err := m.forgetRetirementFronts(ctx, row); err != nil {
		return err
	}
	for _, identity := range row.Processes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := m.checkRetirementProcessConsumers(identity); err != nil {
			return err
		}
		process, err := m.deps.Supervisor.Process(identity.SpawnID)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if process.Identity() != identity || !exitedProcessState(process) {
			return ErrUncertainCleanup
		}
		if process.State == supervisor.StateFailedRetired {
			if err := m.deps.Supervisor.ForgetFailedRetired(ctx, process); err != nil {
				return err
			}
		} else {
			if err := m.deps.Supervisor.ForgetRetired(ctx, identity); err != nil {
				return err
			}
		}
	}
	for _, run := range row.Runs {
		if err := m.deps.Runs.Forget(run); err != nil {
			return err
		}
	}
	m.mu.Lock()
	server := m.retirementIPC
	m.mu.Unlock()
	if server != nil {
		for _, identity := range row.Processes {
			if identity.Role == supervisor.RoleHost {
				if err := m.forgetRetiredHostBookkeeping(identity); err != nil {
					return err
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if release := m.deps.ReleaseGatewayAssignment; release != nil {
		if err := release(ctx, row.SandboxID); err != nil {
			// Callback errors are retryable even if they match a manager sentinel.
			return fmt.Errorf("release gateway assignment: %v", err)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkForgettingLocked(row); err != nil {
		return err
	}
	// The retirement entry still excludes a replacement while the old
	// sandbox's group assignment is removed. The groups are read before that,
	// the sandbox's own and those its apps ran in: one can have stayed closed
	// through the prune (closed while the sandbox retired, or an app's group
	// closed after its Host was gone), and nothing asks about it again once the
	// reopen rule below has opened it.
	groups := m.sandboxGroupsLocked(row.SandboxID)
	m.dynamicGroups.Delete(row.SandboxID)
	m.imageSandboxes.Delete(row.SandboxID)
	delete(m.sandboxGroups, row.SandboxID)
	// forgetRetirementFronts drained the reports of the Fronts' ends.
	delete(m.endedFronts, row.SandboxID)
	delete(m.sandboxRetirements, row.SandboxID)
	m.logSandboxRetiredLocked(row)
	m.dropUnnamedHostLivesLocked()
	m.reopenSettledGroupsLocked()
	for _, group := range groups {
		m.forgetUnusedGroupLocked(group)
	}
	return nil
}

// checkForgettingLocked: the row in hand must be the sandbox's current
// retirement, in its forgetting phase.
func (m *Manager) checkForgettingLocked(row sandboxRetirement) error {
	current, ok := m.sandboxRetirements[row.SandboxID]
	if !ok {
		return ErrNotFound
	}
	if current.Phase != sandboxRetirementForgetting || !reflect.DeepEqual(current, row) {
		return ErrCorrupt
	}
	return nil
}

func (m *Manager) forgetRetirementFronts(ctx context.Context, row sandboxRetirement) error {
	var fronts []FrontIdentity
	for _, run := range row.Runs {
		if run.Role == rolerun.RoleFront && run.Validate() == nil {
			fronts = append(fronts, run)
		}
	}
	if latest, retired := m.deps.Sandboxes.RetiredIdentity(row.SandboxID); retired {
		found := false
		for i, identity := range fronts {
			if identity == latest {
				fronts[0], fronts[i] = fronts[i], fronts[0]
				found = true
				break
			}
		}
		if !found {
			return ErrUncertainCleanup
		}
	}
	if len(fronts) == 0 {
		return nil
	}
	for _, identity := range fronts {
		if err := m.deps.Sandboxes.ForgetRetired(ctx, identity); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) checkRetirementProcessConsumers(identity supervisor.ProcessIdentity) error {
	if identity.Role != supervisor.RoleHost {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.checkRetirementHostConsumers(identity)
}

// The caller holds m.mu to exclude task finalization and sandbox prune. A Host
// is still consumed while a task row names it; its sealed exit batch is the
// other name, checked where the receipt is dropped.
func (m *Manager) checkRetirementHostConsumers(identity supervisor.ProcessIdentity) error {
	for _, task := range m.tasks {
		if task.Host == identity {
			return ErrFailedPrecondition
		}
	}
	return nil
}
