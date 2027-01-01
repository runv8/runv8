package manager

import (
	"context"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
)

type sandboxLossAttempt struct {
	lifetime *sandboxLifetime
	done     chan struct{}
	err      error
}

// Owner-channel loss and CLI reclamation share the exact
// same attempt. An observer's deadline cannot start another concurrent fence.
// Failed attempts can retry; a completed success remains valid for this
// incarnation while all its tasks are settled.
func (m *Manager) fenceSandboxAfterTaskServiceLossWithinIncarnation(ctx context.Context, sandbox string, expected *sandboxLifetime) error {
	if ctx == nil || !fsguard.ValidID(sandbox) || expected == nil {
		return ErrFailedPrecondition
	}
	m.mu.Lock()
	lifetime := m.sandboxLifetimes[sandbox]
	if lifetime != expected {
		m.mu.Unlock()
		return ErrUnknownTask
	}
	if prior := m.taskServiceLossAttempts[sandbox]; prior != nil && prior.lifetime == lifetime {
		select {
		case <-prior.done:
			if prior.err == nil && !m.sandboxSettledLocked(sandbox) {
				break
			}
			if prior.err == nil {
				m.clearSandboxFenceLocked(sandbox)
			}
			m.mu.Unlock()
			return prior.err
		default:
			m.mu.Unlock()
			select {
			case <-prior.done:
				return prior.err
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	if m.taskServiceLossAttempts == nil {
		m.taskServiceLossAttempts = make(map[string]*sandboxLossAttempt)
	}
	attempt := &sandboxLossAttempt{lifetime: lifetime, done: make(chan struct{})}
	m.taskServiceLossAttempts[sandbox] = attempt
	m.mu.Unlock()
	err := m.fenceSandboxAfterTaskServiceLossOnce(ctx, sandbox, lifetime)
	m.mu.Lock()
	attempt.err = err
	if err != nil && m.taskServiceLossAttempts[sandbox] == attempt {
		delete(m.taskServiceLossAttempts, sandbox)
	}
	close(attempt.done)
	m.mu.Unlock()
	return err
}
