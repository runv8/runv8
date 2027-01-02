package manager

import (
	"context"
	"sync"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
)

// The lock of the Host ends and the count of each group's Creates in flight.
// The end of a Host itself is host_end.go.

// hostRetireLock is the lock a Host's end holds from its fence to its
// release, and sandbox retirement around its prune. It is a one-slot channel
// so that a waiter can give up when its context ends.
type hostRetireLock struct {
	once sync.Once
	slot chan struct{}
}

func (l *hostRetireLock) channel() chan struct{} {
	l.once.Do(func() { l.slot = make(chan struct{}, 1) })
	return l.slot
}

func (m *Manager) lockHostExit(ctx context.Context) error {
	slot := m.hostExit.channel()
	select {
	case slot <- struct{}{}:
	default:
		select {
		case slot <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		<-slot
		return err
	}
	return nil
}

func (m *Manager) unlockHostExit() { <-m.hostExit.channel() }

// beginGroupCreateLocked keeps a group's Host alive across an admitted Create.
func (m *Manager) beginGroupCreateLocked(group string) {
	if m.groupCreates == nil {
		m.groupCreates = make(map[string]int)
	}
	m.groupCreates[group]++
}

// endGroupCreateLocked ends an admitted Create of group. An app Create asks
// the one predicate about the incarnation it received: one that nothing uses
// any more ends as idle. The group's last Create in flight, app or infra,
// and an app Create that received none, also ask about the group's current
// pool entry: a Create that ended before it, or one that started a newer
// incarnation and was refused, left that entry to it.
func (m *Manager) endGroupCreateLocked(group string, life *hostLife, app bool) {
	if m.groupCreates[group] > 1 {
		m.groupCreates[group]--
	} else {
		delete(m.groupCreates, group)
	}
	m.reopenSettledGroupsLocked()
	if !app {
		life = nil
	}
	m.requestIdleEndLocked(life, "create_failed", "")
	if m.groupCreates[group] == 0 || app && life == nil {
		if entry := m.adoptGroupHostLocked(group); entry != life {
			m.requestIdleEndLocked(entry, "create_failed", "")
		}
	}
	if app && life == nil && m.groupCreates[group] == 0 {
		m.forgetUnusedGroupLocked(group)
	}
}

func (m *Manager) lifecycleContext() context.Context {
	if m.lifecycleCtx != nil {
		return m.lifecycleCtx
	}
	return context.Background()
}

// hostCallContext is the context a task's Host call is written with: the
// Manager's lifetime ends it (a caller that leaves changes nothing of a
// written call), and the values of caller (the RPC that caused it; nil for
// none) name that RPC in the call's records (host_call.written,
// host_call.done).
func (m *Manager) hostCallContext(caller context.Context) context.Context {
	lifecycle := m.lifecycleContext()
	if caller == nil {
		return lifecycle
	}
	return hostCallContext{Context: lifecycle, values: caller}
}

// hostCallContext's Value reads the lifetime's own values first, so that
// what the lifetime's end cancels is found as it would be on the lifetime
// itself (context.AfterFunc then needs no goroutine), and then the
// caller's.
type hostCallContext struct {
	context.Context
	values context.Context
}

func (c hostCallContext) Value(key any) any {
	if v := c.Context.Value(key); v != nil {
		return v
	}
	return c.values.Value(key)
}

// logHostRetired writes host.retired once an incarnation's end is gone: count
// is the size of its exit batch. An end that settled a start which left no
// process has no PID to name and count 0.
func (m *Manager) logHostRetired(identity supervisor.ProcessIdentity, group string, count int) {
	r := diag.New(diag.LevelInfo, diag.EventHostRetired)
	r.Result = diag.ResultOK
	hostFields(&r, identity)
	r.Set(diag.IDGroup, group).Int(diag.FieldCount, int64(count))
	m.emitLocked(r)
}
