package manager

import (
	"context"
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
)

// Created before capability publication, so retirement can stop and join a
// watcher even if its lifecycle goroutine has not started running yet.
type ownerWatcher struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

func newOwnerWatcher(parent context.Context) ownerWatcher {
	ctx, cancel := context.WithCancel(parent)
	return ownerWatcher{ctx: ctx, cancel: cancel, done: make(chan struct{})}
}
func (w ownerWatcher) context(m *Manager) context.Context {
	if w.ctx != nil {
		return w.ctx
	}
	return m.lifecycleContext()
}
func (w ownerWatcher) finish() {
	if w.cancel != nil {
		w.cancel()
	}
	if w.done != nil {
		close(w.done)
	}
}

// The caller has closed sandbox admission: the sandbox has an entry in
// m.sandboxRetirements, and its lifetime, if it has one, is retiring. Accepted
// CRI responses are drained. This joins only this sandbox's watchers, with no
// global shutdown.
func (m *Manager) quiesceSandboxOwners(ctx context.Context, sandbox string) error {
	if ctx == nil || !fsguard.ValidID(sandbox) {
		return ErrFailedPrecondition
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	if !m.retirementQuiescenceReadyLocked(sandbox) {
		m.mu.Unlock()
		return ErrFailedPrecondition
	}
	for _, row := range m.ownerRows {
		if row.SandboxID == sandbox {
			row.Expired = true
		}
	}
	var watchers []ownerWatcher
	for _, owner := range m.owners {
		if owner.sandbox == sandbox {
			owner.expired = true
			if owner.watcher.cancel != nil {
				owner.watcher.cancel()
			}
			watchers = append(watchers, owner.watcher)
		}
	}
	m.mu.Unlock()
	for _, watcher := range watchers {
		if watcher.done == nil {
			continue
		}
		select {
		case <-watcher.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
