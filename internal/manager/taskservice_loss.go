package manager

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"time"

	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/rolerun"
)

// taskServiceLossTime is the time source of a busy window and its backoff
// timers (hostBusyClock).
type taskServiceLossTime interface {
	now() time.Time
	// timer returns a channel that receives once d has passed, and a stop
	// function.
	timer(d time.Duration) (<-chan time.Time, func())
	withDeadline(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc)
}

type systemTaskServiceLossTime struct{}

func (systemTaskServiceLossTime) now() time.Time { return time.Now() }

func (systemTaskServiceLossTime) timer(d time.Duration) (<-chan time.Time, func()) {
	t := time.NewTimer(d)
	return t.C, func() { t.Stop() }
}

func (systemTaskServiceLossTime) withDeadline(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	return context.WithDeadline(ctx, deadline)
}

// fenceSandboxAfterTaskServiceLossOnce runs after the sandbox's owner task service has been
// proven exited.
//
// It expires the lost owner and blocks new Creates in the sandbox's sharing
// group while it gives every unsettled task verified terminal evidence:
//   - every unsettled app task is asked of its record for an end (owner
//     lost, kill), all in the hold that observes the loss, and then this
//     waits for each record to be settled: its exit
//     committed and its Host holding nothing of it. The record's own clock
//     (its end bound) and its Host's exit batch bound that wait; the
//     caller's deadline ends only the wait, and a later attempt waits again;
//   - the infra task is confirmed by the end of its Front's run once every app
//     is terminal.
//
// Each task's tombstone is recorded once its exit is committed.
//
// When all of the sandbox's tasks are settled the group admits Creates again
// (sibling sandboxes keep their shared host). Any failure leaves the outcome
// uncertain, so the group is closed for the doubt it leaves, and the reopen
// rule opens it once that doubt has its evidence.
// Tasks that already have terminal evidence are left untouched, so a later
// attempt can re-enter the fence after a partial one.
func (m *Manager) fenceSandboxAfterTaskServiceLossOnce(ctx context.Context, sandboxID string, expected *sandboxLifetime) error {
	if ctx == nil || !fsguard.ValidID(sandboxID) {
		return ErrFailedPrecondition
	}
	m.mu.Lock()
	if m.sandboxLifetimes[sandboxID] != expected {
		m.mu.Unlock()
		return ErrUnknownTask
	}
	if m.lifecycleContext().Err() != nil {
		// The Manager is stopping: its owners' leases end with it, which is
		// no loss to fence.
		m.mu.Unlock()
		return ErrManagerNotReady
	}
	// This hold asks every app's end: no Host admits a request of theirs once an end asked, or
	// a fence this hold raises, is recorded.
	for _, task := range m.sandboxTasks[sandboxID] {
		m.revokeFrontLocked(task)
	}
	m.markSandboxTaskServiceLostLocked(sandboxID, time.Now())
	for _, owner := range m.owners {
		if owner.sandbox != sandboxID || owner.expired {
			continue
		}
		owner.expired = true
		if row := m.ownerRows[owner.session]; row != nil {
			row.Expired = true
		}
	}
	var apps, infras, settled []hostproto.TaskKey
	for key, task := range m.tasks {
		if task.SandboxID != sandboxID {
			continue
		}
		if task.Kind == TaskApp && appSettled(task) || task.Kind != TaskApp && taskSettled(task) {
			settled = append(settled, key)
			continue
		}
		switch task.Kind {
		case TaskApp:
			apps = append(apps, key)
		case TaskInfra:
			infras = append(infras, key)
		}
	}
	// With every task settled there is nothing to wait for, and the group's
	// other sandboxes are left alone: a fence also abandons a Host that starts
	// for them.
	if len(apps)+len(infras) != 0 {
		m.fenceSandboxLocked(sandboxID)
	}
	// Every app's end is asked in this hold, before any wait: a wait for one
	// task's settlement never delays another's end.
	for _, key := range apps {
		if task := m.tasks[key]; task != nil {
			m.askAppKillLocked(task, endCauseOwnerLost)
		}
	}
	m.mu.Unlock()

	for _, key := range settled {
		if err := m.addTaskServiceLossTombstone(key); err != nil {
			return err
		}
	}
	if err := m.fenceSandboxTasks(ctx, apps, infras); err != nil {
		m.mu.Lock()
		m.closeSandboxGroupsLocked(sandboxID, "task_service_lost")
		m.mu.Unlock()
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.sandboxSettledLocked(sandboxID) {
		m.closeSandboxGroupsLocked(sandboxID, "task_service_lost")
		return fmt.Errorf("sandbox %s still has tasks without terminal evidence after task service loss: %w", sandboxID, ErrUncertainCleanup)
	}
	m.clearSandboxFenceLocked(sandboxID)
	return nil
}

func (m *Manager) fenceSandboxTasks(ctx context.Context, apps, infras []hostproto.TaskKey) error {
	// Each app obtains its own proof independently. A sibling whose Host call
	// stalls must not delay a proved task's CLI result or autonomous finalizer.
	// The parent joins all bounded workers before stopping the infra's Front.
	errs := make([]error, len(apps))
	jobs := make(chan int)
	var workers sync.WaitGroup
	for n := 0; n < len(apps) && n < 8; n++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := range jobs {
				key := apps[i]
				err := m.endAppAfterTaskServiceLoss(ctx, key)
				if err == nil {
					err = m.addTaskServiceLossTombstone(key)
				}
				if err != nil {
					errs[i] = fmt.Errorf("fence app task %s after task service loss: %w", key.TaskID, err)
				}
			}
		}()
	}
	for i := range apps {
		jobs <- i
	}
	close(jobs)
	workers.Wait()
	if err := errors.Join(errs...); err != nil {
		return err
	}
	for _, key := range apps {
		if !m.appTaskSettled(key) {
			return fmt.Errorf("app task %s has no terminal evidence after task service loss: %w", key.TaskID, ErrUncertainCleanup)
		}
	}
	for _, key := range infras {
		if err := m.fenceInfraAfterTaskServiceLoss(ctx, key); err != nil {
			return fmt.Errorf("fence infra task %s after task service loss: %w", key.TaskID, err)
		}
		if err := m.addTaskServiceLossTombstone(key); err != nil {
			return err
		}
	}
	return nil
}

// Task service loss retains every proved bundle outcome, including siblings with no
// CRI delete request. This receipt does not finalize a task or release its
// remaining resources; each task still needs its own evidence and deletion.
func (m *Manager) addTaskServiceLossTombstone(key hostproto.TaskKey) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task := m.tasks[key]
	if task == nil || task.BundleIdentity == nil || !taskExitConfirmed(task) || unsettledDeleteCreate(task) {
		return nil
	}
	_, err := m.ensureDeleteTombstoneLocked(key)
	return err
}

// askAppKillLocked asks the app task's record for its end (cause, kill) and
// reads its list. Its public state shows the stop (STOPPING, SIGKILL).
func (m *Manager) askAppKillLocked(task *taskRecord, cause string) {
	if task.Kind != TaskApp || appSettled(task) {
		return
	}
	switch task.State {
	case StateCreated:
		m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
	case StateStarting, StateRunning, StateStopping:
		if task.State != StateStopping || task.StopSignal != uint32(syscall.SIGKILL) {
			m.setStopIntentLocked(task, uint32(syscall.SIGKILL))
		}
	}
	m.requestTaskEndLocked(task, cause, endKill)
	m.taskChangedLocked(task)
}

// endAppAfterTaskServiceLoss waits, within ctx, for an app task whose end
// its owner's loss asked to be settled: its exit committed and its Host
// holding nothing of it, or the task gone. A held receipt is not enough.
func (m *Manager) endAppAfterTaskServiceLoss(ctx context.Context, key hostproto.TaskKey) error {
	m.mu.Lock()
	// awaitTaskLocked takes the mutex again with lockRPC: its keys are
	// cleared on the way out.
	defer m.unlockRPC()
	task := m.tasks[key]
	if task == nil || task.Kind != TaskApp || appSettled(task) {
		return nil
	}
	return m.awaitTaskLocked(ctx, task, func(task *taskRecord) bool {
		return m.tasks[task.Key] != task || appSettled(task)
	})
}

// appSettled reports whether an app task's record is settled: its exit is
// committed and its Host holds nothing of it (or it is finalized).
func appSettled(task *taskRecord) bool {
	return task == nil || task.Finalized || task.settle >= settleSettled
}

func (m *Manager) appTaskSettled(key hostproto.TaskKey) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return appSettled(m.tasks[key])
}

func (m *Manager) fenceInfraAfterTaskServiceLoss(ctx context.Context, key hostproto.TaskKey) error {
	m.mu.Lock()
	task := m.tasks[key]
	if task == nil || taskSettled(task) {
		m.mu.Unlock()
		return nil
	}
	sandbox := task.SandboxID
	m.mu.Unlock()
	release, err := m.acquireSandboxTransition(ctx, sandbox)
	if err != nil {
		return err
	}
	// The release takes m.mu: it runs only after a normal return, so a panic
	// under m.mu ends the process.
	err = m.fenceInfraAfterTaskServiceLossWithTransition(ctx, key, sandbox)
	release()
	return err
}

// The caller holds sandbox's transition across the exact identity check and
// the Front's stop. A concurrent Create cannot replace the observed Front.
func (m *Manager) fenceInfraAfterTaskServiceLossWithTransition(ctx context.Context, key hostproto.TaskKey, sandbox string) error {
	m.mu.Lock()
	task := m.tasks[key]
	if task == nil || taskSettled(task) {
		m.mu.Unlock()
		return nil
	}
	if task.Kind != TaskInfra || task.SandboxID != sandbox {
		m.mu.Unlock()
		return ErrFailedPrecondition
	}
	if task.frontEnsurePending {
		m.mu.Unlock()
		return ErrUncertainCleanup
	}
	if task.State != StateStopping || task.StopSignal != uint32(syscall.SIGKILL) {
		m.setStopIntentLocked(task, uint32(syscall.SIGKILL))
	}
	front := task.Front
	aborted := task.Aborted && task.createClosed && task.createErr != nil
	m.mu.Unlock()
	if front.Role != rolerun.RoleFront || front.Validate() != nil {
		return ErrFailedPrecondition
	}
	if aborted {
		proof, retired, current := m.abortedFrontEvidence(sandbox, front)
		if retired {
			return m.confirmInfraExit(key, proof)
		}
		if !current {
			return ErrUncertainCleanup
		}
	}
	if err := m.deps.Sandboxes.Stop(ctx, sandbox); err != nil {
		retired, ok := m.deps.Sandboxes.RetiredIdentity(sandbox)
		if !ok || retired != front {
			return err
		}
		proof, ended := m.deps.Runs.Ended(front)
		if !ended {
			return err
		}
		return m.confirmInfraExit(key, proof)
	}
	proof, err := m.deps.Runs.Stop(ctx, front)
	if err != nil {
		return err
	}
	return m.confirmInfraExit(key, proof)
}

// taskSettled reports whether a task no longer needs terminal evidence.
// Aborted records only a Create intent; it does not prove that a late Prepare
// was released or that its reservation was reclaimed.
func taskSettled(task *taskRecord) bool {
	return task == nil || task.Finalized || taskExitConfirmed(task)
}

func (m *Manager) sandboxSettledLocked(sandboxID string) bool {
	for _, task := range m.tasks {
		if task.SandboxID == sandboxID && !taskSettled(task) {
			return false
		}
	}
	return true
}

// groupFencingLocked reports whether a sandbox admitted in the group
// (sandboxInGroupLocked: now or by a task it ran there earlier) is waiting for
// task-service-loss terminal evidence. A Task service that only has its own
// socket left to retire holds no other sandbox up: its tasks have ended and
// their Host holds nothing of them.
func (m *Manager) groupFencingLocked(group string) bool {
	for sandbox := range m.fencingSandboxes {
		if m.sandboxInGroupLocked(sandbox, group) {
			return true
		}
	}
	return false
}
