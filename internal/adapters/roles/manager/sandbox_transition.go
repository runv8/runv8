package manager

import (
	"context"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
)

type sandboxTransition struct {
	token chan struct{}
	refs  int
}

func (m *Manager) acquireSandboxTransition(ctx context.Context, sandbox string) (func(), error) {
	if ctx == nil || !fsguard.ValidID(sandbox) {
		return nil, ErrFailedPrecondition
	}
	m.mu.Lock()
	transition := m.sandboxTransitions[sandbox]
	if transition == nil {
		transition = &sandboxTransition{token: make(chan struct{}, 1)}
		transition.token <- struct{}{}
		if m.sandboxTransitions == nil {
			m.sandboxTransitions = make(map[string]*sandboxTransition)
		}
		m.sandboxTransitions[sandbox] = transition
	}
	transition.refs++
	m.mu.Unlock()
	releaseReference := func() {
		m.mu.Lock()
		transition.refs--
		if transition.refs == 0 && m.sandboxTransitions[sandbox] == transition {
			delete(m.sandboxTransitions, sandbox)
		}
		m.mu.Unlock()
	}
	select {
	case <-ctx.Done():
		releaseReference()
		return nil, ctx.Err()
	case <-transition.token:
		return func() {
			transition.token <- struct{}{}
			releaseReference()
		}, nil
	}
}
