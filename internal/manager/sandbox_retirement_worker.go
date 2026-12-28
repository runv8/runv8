package manager

import (
	"context"
	"errors"
	"time"

	"github.com/runv8/runv8/internal/supervisor"
)

// retirementServer is what the Manager needs from its IPC server to retire
// sandboxes and Hosts. IPCServer implements it; its
// lock and maps are touched only inside these methods.
type retirementServer interface {
	hostLogSink
	// belongsTo reports whether the server was built for this Manager.
	belongsTo(m *Manager) bool
	// quiesceSandboxIPC closes the sandbox's owner connections and waits for
	// its in-flight requests to finish.
	quiesceSandboxIPC(ctx context.Context, sandbox string) error
	// beginOrphanSandboxRetirement starts retiring a sandbox that has
	// resources but no lifetime.
	beginOrphanSandboxRetirement(sandbox string) bool
	// bootstrapSandboxes lists the sandboxes that have a bootstrap state.
	bootstrapSandboxes() []string
	// forgetBootstrap drops the sandbox's bootstrap state.
	forgetBootstrap(sandbox string)
	// whileBootstrapCurrent runs fn under the server lock if bootstrap is
	// still the sandbox's bootstrap state; forget, called inside fn, drops it.
	whileBootstrapCurrent(sandbox string, bootstrap *taskServiceBootstrapState, fn func(forget func()))
}

// Only successful real IPC constructors attach. Transport-only fixtures and
// failed socket-owner binds cannot start a worker against incomplete IPC state.
func (m *Manager) attachRetirementIPC(server retirementServer) error {
	if m == nil || server == nil || !server.belongsTo(m) {
		return ErrFailedPrecondition
	}
	m.mu.Lock()
	if m.retirementIPC != nil && m.retirementIPC != server {
		m.mu.Unlock()
		return ErrAlreadyExists
	}
	m.retirementIPC = server
	for sandbox := range m.sandboxRetirements {
		m.scheduleFinalSandboxRetirementLocked(sandbox)
	}
	for sandbox := range m.sandboxLifetimes {
		m.scheduleFinalSandboxRetirementLocked(sandbox)
	}
	m.mu.Unlock()
	m.scheduleOrphanSandboxRetirements()
	return nil
}

func (m *Manager) scheduleFinalSandboxRetirementLocked(sandbox string) {
	if m.retirementIPC == nil || !m.ready || m.poisoned || m.lifecycleContext().Err() != nil || m.finalRetirementRunning[sandbox] {
		return
	}
	_, exists := m.sandboxRetirements[sandbox]
	if !exists && !m.finalSandboxEligibleLocked(sandbox, m.sandboxLifetimes[sandbox]) {
		return
	}
	ticket, ok := m.reserveManagerWorker()
	if !ok {
		return
	}
	if m.finalRetirementRunning == nil {
		m.finalRetirementRunning = make(map[string]bool)
	}
	m.finalRetirementRunning[sandbox] = true
	ticket.start(func() { m.runFinalSandboxRetirement(sandbox) })
}

func (m *Manager) runFinalSandboxRetirement(sandbox string) {
	lifecycle := m.lifecycleContext()
	tick := time.NewTicker(100 * time.Millisecond)
	// The steps after the loop take m.mu: they run only after a normal return. A
	// panic in the loop skips them, and ends the process with the lock where it was.
	func() {
		for {
			var (
				row                    sandboxRetirement
				found, ready, eligible bool
				lifetime               *sandboxLifetime
				server                 retirementServer
			)
			func() {
				m.mu.Lock()
				defer m.mu.Unlock()
				row, found = m.sandboxRetirements[sandbox]
				lifetime, server = m.sandboxLifetimes[sandbox], m.retirementIPC
				ready = m.ready && !m.poisoned
				eligible = found || m.finalSandboxEligibleLocked(sandbox, lifetime)
			}()
			if !eligible || !ready || lifecycle.Err() != nil {
				return
			}
			ctx, cancel := context.WithTimeout(lifecycle, supervisor.MaxCleanupTimeout)
			var err error
			if found && row.Phase == sandboxRetirementForgetting {
				err = m.finishSandboxRetirement(ctx, row)
			} else {
				err = m.retireFinalSandbox(ctx, sandbox, lifetime, server)
			}
			cancel()
			if err == nil {
				return
			}
			if errors.Is(err, ErrCorrupt) || errors.Is(err, supervisor.ErrIdentityMismatch) {
				func() {
					m.mu.Lock()
					defer m.mu.Unlock()
					m.poisonLocked("record_corrupt", "cleanup", err)
				}()
				return
			}
			select {
			case <-tick.C:
			case <-lifecycle.Done():
				return
			}
		}
	}()
	tick.Stop()
	m.mu.Lock()
	delete(m.finalRetirementRunning, sandbox)
	m.scheduleFinalSandboxRetirementLocked(sandbox)
	m.mu.Unlock()
}
