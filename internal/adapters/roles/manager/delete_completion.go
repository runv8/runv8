package manager

import (
	"context"
	"errors"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
)

func (m *Manager) scheduleSandboxDeletionLocked(sandbox string, lifetime *sandboxLifetime) {
	if lifetime.workerRunning || m.poisoned || m.lifecycleContext().Err() != nil {
		return
	}
	ticket, ok := m.reserveManagerWorker()
	if !ok {
		return
	}
	lifetime.workerRunning = true
	ticket.start(func() { m.runSandboxDeletion(sandbox, lifetime) })
}

// The caller's reply deadline never owns this worker. Each retry has a bounded
// cleanup context inside the Manager lifetime; shutdown joins every child. It
// does not wait for an app task's finalization: the loss of the whole Task
// service can be recorded meanwhile, and its reclamation starts from here.
func (m *Manager) runSandboxDeletion(sandbox string, lifetime *sandboxLifetime) {
	lifecycle := m.lifecycleContext()
	released := false
	tick := time.NewTicker(100 * time.Millisecond)
	var fenceDone chan error
	var cancelFence context.CancelFunc
	fenceFinished := false
	// The steps after the loop take m.mu or wait for the fence's goroutine, which
	// may need it: they run only after a normal return. A panic in the loop
	// skips them, and ends the process with the lock where it was.
	func() {
		for {
			var current, cli bool
			var changed chan struct{}
			func() {
				m.mu.Lock()
				defer m.mu.Unlock()
				current = m.sandboxLifetimes[sandbox] == lifetime && !m.poisoned
				for _, intent := range m.deleteRequests {
					if intent.SandboxID == sandbox && intent.SandboxIncarnation == lifetime.row.Incarnation && intent.TaskServiceLoss {
						cli = true
						break
					}
				}
				if current && cli && !fenceFinished && fenceDone == nil {
					ctx, cancel := context.WithTimeout(lifecycle, supervisor.MaxCleanupTimeout)
					cancelFence = cancel
					fenceDone = make(chan error, 1)
					done := fenceDone
					go func() { done <- m.reclaimDeletedSandbox(ctx, sandbox, lifetime) }()
				}
				changed = lifetime.changed
			}()
			if !current || lifecycle.Err() != nil {
				return
			}
			ctx, cancel := context.WithTimeout(lifecycle, supervisor.MaxCleanupTimeout)
			complete, err := m.finishRequestedTasks(ctx, sandbox, lifetime)
			cancel()
			if err != nil {
				poisoned := func() bool {
					m.mu.Lock()
					defer m.mu.Unlock()
					return m.poisoned
				}()
				if poisoned {
					return
				}
			}
			if complete && (!cli || fenceFinished) {
				// Completion and admission of the next worker are one transition.
				// A request or task change during this pass makes us scan again.
				finished := func() bool {
					m.mu.Lock()
					defer m.mu.Unlock()
					if lifetime.changed != changed {
						return false
					}
					lifetime.workerRunning = false
					released = true
					m.scheduleFinalSandboxRetirementLocked(sandbox)
					return true
				}()
				if finished {
					return
				}
				continue
			}
			var retry <-chan time.Time
			if err != nil || cli && !fenceFinished {
				retry = tick.C
			}
			select {
			case err := <-fenceDone:
				cancelFence()
				cancelFence = nil
				fenceDone = nil
				fenceFinished = err == nil
				if err != nil {
					select {
					case <-tick.C:
					case <-lifecycle.Done():
						return
					}
				}
			case <-changed:
			case <-retry:
			case <-lifecycle.Done():
				return
			}
		}
	}()
	tick.Stop()
	if cancelFence != nil {
		cancelFence()
	}
	if fenceDone != nil {
		<-fenceDone
	}
	if !released {
		m.mu.Lock()
		lifetime.workerRunning = false
		m.mu.Unlock()
	}
}

func (m *Manager) reclaimDeletedSandbox(ctx context.Context, sandbox string, lifetime *sandboxLifetime) error {
	m.mu.Lock()
	if m.sandboxLifetimes[sandbox] != lifetime {
		m.mu.Unlock()
		return ErrUnknownTask
	}
	var original rolerun.Identity
	if owner := m.owners[lifetime.row.OwnerSession]; owner != nil {
		original = owner.process
	}
	m.mu.Unlock()
	// Direct in-process API owners have no TaskService run.
	if original != (rolerun.Identity{}) {
		proof, err := m.deps.Runs.Stop(ctx, original)
		if err != nil {
			return err
		}
		if !proof.Matches(original) {
			return ErrUncertainCleanup
		}
		if err := m.retireTaskServiceContacts(original, proof); err != nil {
			return err
		}
	}
	return m.fenceSandboxAfterTaskServiceLossWithinIncarnation(ctx, sandbox, lifetime)
}

func (m *Manager) finishRequestedTasks(ctx context.Context, sandbox string, lifetime *sandboxLifetime) (bool, error) {
	m.mu.Lock()
	var keys []hostproto.TaskKey
	for key, intent := range m.deleteRequests {
		if intent.SandboxID == sandbox && intent.SandboxIncarnation == lifetime.row.Incarnation {
			keys = append(keys, key)
		}
	}
	m.mu.Unlock()
	complete := true
	for _, key := range keys {
		m.mu.Lock()
		if m.poisoned || m.sandboxLifetimes[sandbox] != lifetime {
			m.mu.Unlock()
			return false, ErrManagerNotReady
		}
		task := m.tasks[key]
		if task == nil {
			row, ok := m.tombstones[key]
			m.mu.Unlock()
			if !ok || !row.Finalized {
				return false, ErrCorrupt
			}
			continue
		}
		if task.Finalized {
			if err := m.finalizeTaskLocked(task); err != nil {
				m.mu.Unlock()
				return false, err
			}
			m.mu.Unlock()
			continue
		}
		intent, requested := m.deleteRequests[key]
		stop := requested && frontStopOwed(task, intent)
		if unsettledDeleteCreate(task) || !stop && !taskExitConfirmed(task) || task.Kind == TaskInfra && m.hasUnsettledChildrenLocked(sandbox, key) {
			complete = false
			m.mu.Unlock()
			continue
		}
		kind := task.Kind
		m.mu.Unlock()
		var release func()
		if kind == TaskInfra {
			var err error
			release, err = m.acquireSandboxTransition(ctx, sandbox)
			if err != nil {
				return false, err
			}
		}
		var done bool
		var err error
		if stop {
			err = m.fenceInfraAfterTaskServiceLossWithTransition(ctx, key, sandbox)
		}
		if err == nil {
			done, err = m.finishRequestedTask(ctx, key, lifetime)
		}
		if release != nil {
			release()
		}
		if err != nil {
			return false, err
		}
		complete = complete && done
	}
	return complete, nil
}

// frontStopOwed reports an infra task whose recorded Delete has yet to end it:
// its stop is reserved (infraDeletable) and the end of its Front's run is not
// recorded, so the deletion worker ends the Front. A request's Delete records
// no such state: it records after that end, or records the loss of the Task
// service, whose fence ends the Front.
func frontStopOwed(task *taskRecord, intent deleteRequestRow) bool {
	return task.Kind == TaskInfra && !intent.TaskServiceLoss && task.State == StateStopping && !taskExitConfirmed(task) && infraDeletable(task)
}

// finishRequestedTask does what a recorded Delete still needs of a task whose
// exit is confirmed. It is not done while the finalization asked of an app
// task has not run.
func (m *Manager) finishRequestedTask(ctx context.Context, key hostproto.TaskKey, lifetime *sandboxLifetime) (done bool, _ error) {
	m.mu.Lock()
	task := m.tasks[key]
	if task == nil {
		m.mu.Unlock()
		return true, nil
	}
	intent, ok := m.deleteRequests[key]
	if !ok || task.SandboxIncarnation != lifetime.row.Incarnation || task.BundleIdentity == nil || intent.BundleIdentity != *task.BundleIdentity {
		m.mu.Unlock()
		return false, ErrFailedPrecondition
	}
	if task.Finalized {
		err := m.finalizeTaskLocked(task)
		m.mu.Unlock()
		return true, err
	}
	if unsettledDeleteCreate(task) || !taskExitConfirmed(task) || task.Kind == TaskInfra && m.hasUnsettledChildrenLocked(task.SandboxID, key) {
		m.mu.Unlock()
		return false, ErrFailedPrecondition
	}
	if err := m.deleteTaskLocked(ctx, task); errors.Is(err, errTaskGone) {
		return true, nil
	} else if err != nil {
		return false, err
	}
	m.mu.Lock()
	if m.tasks[key] != task || task.Finalized {
		m.mu.Unlock()
		return true, nil
	}
	if task.State != StateDeleted && task.State != StateStopped {
		m.mu.Unlock()
		return false, ErrFailedPrecondition
	}
	if task.Kind == TaskApp {
		err := m.askRequestedFinalizationLocked(task)
		done = task.Finalized
		m.mu.Unlock()
		return done, err
	}
	return true, m.finalizeTaskResourcesLocked(ctx, task)
}

// askRequestedFinalizationLocked asks for the app task's finalization, which
// the task's list runs once the task is settled, and does not wait for it: the
// task's signal wakes the deletion worker. Asking signals, so it asks only when
// nobody has: a worker that asked at each pass would wake itself for ever. A
// finalization that failed has left the task marked as finalized, and the
// worker's next pass repeats what failed (finishRequestedTask).
func (m *Manager) askRequestedFinalizationLocked(task *taskRecord) error {
	if task.finalizeWanted == "" {
		m.requestTaskFinalizeLocked(task, finalizeByCLI)
	}
	if !task.Finalized && !task.finalizeWatched {
		task.finalizeWatched = true
		m.watchFinalizationLocked(task)
	}
	return task.finalizeErr
}

// watchFinalizationLocked records what a finalization the deletion worker waits
// for is waiting for, after each supervisor.MaxCleanupTimeout in which it has
// not run: once for each thing waited for (taskEndRefusalLocked).
func (m *Manager) watchFinalizationLocked(task *taskRecord) {
	time.AfterFunc(supervisor.MaxCleanupTimeout, func() {
		m.mu.Lock()
		lifecycle := m.lifecycleContext()
		if !m.poisoned && lifecycle.Err() == nil && m.tasks[task.Key] == task && !task.Finalized {
			// The worker's wait is no request: only the record is wanted.
			_ = m.taskEndRefusalLocked(lifecycle, task, "delete")
			m.watchFinalizationLocked(task)
		}
		m.mu.Unlock()
	})
}
