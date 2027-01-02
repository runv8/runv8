package manager

import (
	"context"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
)

func (m *Manager) Start(ctx context.Context, key hostproto.TaskKey) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	m.lockRPC(ctx)
	task, _, err := m.authorizeKeyLocked(ctx, key)
	if err != nil {
		m.logAuthRefused(ctx, "Start", err)
		m.unlockRPC()
		return err
	}
	if task.Kind == TaskApp {
		return m.startApp(ctx, task)
	}
	if task.State == StateRunning {
		m.unlockRPC()
		return nil
	}
	if task.State != StateCreated {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	m.setTaskLifecycleLocked(task, StateRunning, task.Finalized)
	task.UpdatedAt = time.Now().UTC()
	m.taskChangedLocked(task)
	// The publication is what tells a started infra task that is being
	// stopped from an unstarted one (infraDeletable).
	m.closeStartLocked(task, nil)
	m.unlockRPC()
	return nil
}
