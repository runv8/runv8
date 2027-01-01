package manager

import (
	"context"
	"errors"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"os"
	"time"
)

type taskServiceRetirementState struct {
	identity      rolerun.Identity
	deadline      time.Time
	workerStarted bool
	cancel        context.CancelFunc
	done          chan struct{}
}

// awaitTaskServiceRetirement reports whether the end of this exact task service's lease is
// still to be handled as a loss. While a retirement is recorded for the task service
// and its deadline has not passed, the end of the lease is the expected end:
// it waits for the retirement to finish or for the deadline to pass (a task service
// that stalled or died between Begin and the end of its retirement is a
// loss). It returns false when ctx ends.
//
// A finished retirement leaves nothing to handle, with one exception: a
// sandbox no infra Delete will retire (no task left and no delete request,
// as after a released create abort) retires on the task service's end being
// recorded (TaskServiceLostAt), which the loss path used to do for it.
func (m *Manager) awaitTaskServiceRetirement(ctx context.Context, sandbox string, identity rolerun.Identity, lifetime *sandboxLifetime) bool {
	var ended chan struct{}
	for {
		m.mu.Lock()
		if ctx.Err() != nil {
			m.mu.Unlock()
			return false
		}
		if _, kept := m.taskServices[sandbox]; !kept {
			// Only a finished retirement or the final cleanup (which drops the
			// lifetime too) removes the task service record.
			if !m.poisoned && lifetime != nil && m.sandboxLifetimes[sandbox] == lifetime && !lifetime.row.Retiring && m.noInfraDeleteToComeLocked(sandbox) {
				m.markSandboxTaskServiceLostLocked(sandbox, time.Now())
			}
			m.mu.Unlock()
			return false
		}
		pending := m.taskServiceRetirements[sandbox]
		if pending == nil || pending.identity != identity {
			m.mu.Unlock()
			return true
		}
		remaining := time.Until(pending.deadline)
		done := pending.done
		m.mu.Unlock()
		if remaining <= 0 {
			return true
		}
		if done == ended {
			// That worker ended without finishing; only the deadline or a
			// later worker's result is left to wait for.
			done = nil
		}
		timer := time.NewTimer(remaining)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-done:
			timer.Stop()
			ended = done
		case <-timer.C:
		}
	}
}

// noInfraDeleteToComeLocked reports a sandbox with no task record and no
// delete request left: the released-abort final retirement's own conditions,
// short of the recorded task service end.
func (m *Manager) noInfraDeleteToComeLocked(sandbox string) bool {
	for _, task := range m.tasks {
		if task.SandboxID == sandbox {
			return false
		}
	}
	for _, intent := range m.deleteRequests {
		if intent.SandboxID == sandbox {
			return false
		}
	}
	return true
}

// finishTaskServiceSocketRetirement waits for the TaskService run to end on its own,
// then takes its exact ended evidence. It retains the records of the socket and
// of its retirement on every uncertain path.
func (m *Manager) finishTaskServiceSocketRetirement(ctx context.Context, server retirementServer, sandbox string, socket TaskServiceSocketRecord, bootstrap *taskServiceBootstrapState, deadline time.Time) {
	// The step that takes m.mu on an uncertain end runs after a normal return,
	// not in a defer: a panic in the worker, which may hold m.mu, ends the
	// process instead of waiting on it.
	if m.retireTaskServiceSocketSteps(ctx, server, sandbox, socket, bootstrap, deadline) {
		return
	}
	m.mu.Lock()
	if pending := m.taskServiceRetirements[sandbox]; pending != nil && pending.identity == socket.Identity && pending.deadline.Equal(deadline) {
		pending.workerStarted = false
	}
	m.mu.Unlock()
}

// retireTaskServiceSocketSteps reports whether the retirement was completed.
func (m *Manager) retireTaskServiceSocketSteps(ctx context.Context, server retirementServer, sandbox string, socket TaskServiceSocketRecord, bootstrap *taskServiceBootstrapState, deadline time.Time) (completed bool) {
	// Detached from the RPC reply, bounded by the original retirement deadline,
	// and cancellable by Manager shutdown or final sandbox retirement.
	if err := m.deps.Runs.Wait(ctx, socket.Identity); err != nil || ctx.Err() != nil {
		return
	}
	proof, ok := m.deps.Runs.Ended(socket.Identity)
	if !ok || !proof.Matches(socket.Identity) || ctx.Err() != nil {
		return
	}
	if err := m.requireTaskServiceSocketWritersExited(ctx, sandbox, &proof); err != nil {
		return
	}
	if err := m.retireTaskServiceContacts(socket.Identity, proof); err != nil || ctx.Err() != nil {
		return
	}

	if _, _, err := taskServiceSocketInode(socket.Address); err == nil {
		// The exact old path was absent before the worker started. Any pathname
		// reappearance is a new or uncertain owner and must be left untouched.
		return
	} else if !errors.Is(err, os.ErrNotExist) {
		return
	}

	// Keep the lock order stable: the IPC server lock prevents a cached
	// bootstrap result from observing a deleted socket record, and the Manager
	// lock serializes the exact record/map transition. No run wait occurs
	// while either lock is held.
	server.whileBootstrapCurrent(sandbox, bootstrap, func(forget func()) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if ctx.Err() != nil || m.taskServices[sandbox] != socket.Identity {
			return
		}
		pending := m.taskServiceRetirements[sandbox]
		if pending == nil || pending.identity != socket.Identity || !pending.deadline.Equal(deadline) || !pending.workerStarted {
			return
		}
		if current, ok := m.taskServiceSocketLocked(sandbox); !ok || current != socket || !current.Retiring {
			return
		}
		delete(m.taskServiceSockets, sandbox)
		delete(m.taskServiceRetirements, sandbox)
		delete(m.taskServices, sandbox)
		forget()
		completed = true
	})
	return completed
}
