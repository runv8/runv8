package manager

import (
	"context"
	"errors"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
)

var errHostStartupAbandoned = errors.New("host startup was abandoned")

// hostAbandon is why a Host start was abandoned, as decided at the existing
// decision boundary (abandonHostStartupLocked), under m.mu: the first cause
// stands. Nothing about waiters, closure or shutdown is guessed later.
type hostAbandon uint8

const (
	// abandonUnproven: the start's waiters all left, or no decision recorded
	// a cause. Nothing proves the group closed or the Manager stopping.
	abandonUnproven hostAbandon = iota
	// abandonGroupClosed: the group was closed or a sandbox of it fenced.
	abandonGroupClosed
	// abandonShutdown: the Manager is stopping.
	abandonShutdown
)

// hostStartupAbandoned is errHostStartupAbandoned with its cause and, for a
// closure, the blocker the closed group's reopen rule names in the hold that
// returns it (hostStartupAbandonedLocked).
type hostStartupAbandoned struct {
	cause   hostAbandon
	blocker string
}

func (e hostStartupAbandoned) Error() string { return errHostStartupAbandoned.Error() }

func (e hostStartupAbandoned) Is(target error) bool { return target == errHostStartupAbandoned }

// groupHostStartup is owned by Manager.mu. Its pointer identifies one start,
// including the interval before the pool has assigned a process identity.
type groupHostStartup struct {
	done      chan struct{}
	abandoned chan struct{}
	waiters   map[*hostStartupWaiter]context.Context
	stopped   bool
	cause     hostAbandon
	identity  supervisor.ProcessIdentity
	backend   hostpool.Backend
	err       error
}

// hostStartupAbandonedLocked is the error of a Create that met an abandoned
// start of group, with the cause the abandonment recorded and, for a closure,
// the group's blocker as it is in the hold that returns the error (when the
// waiting Create wakes), which can be later than the abandonment.
func (m *Manager) hostStartupAbandonedLocked(group string, start *groupHostStartup) error {
	err := hostStartupAbandoned{cause: start.cause}
	if start.cause == abandonGroupClosed {
		err.blocker = m.admissionBlockerLocked(group, m.deps.Hosts).blocker
	}
	return err
}

// abandonCauseLocked is the cause a start's own worker finds for abandoning
// it: a closed or fencing group, else a stopping Manager, else the waiters'
// leaving.
func (m *Manager) abandonCauseLocked(group string) hostAbandon {
	switch {
	case m.groupClosed[group] || m.groupFencingLocked(group):
		return abandonGroupClosed
	case m.lifecycleContext().Err() != nil:
		return abandonShutdown
	}
	return abandonUnproven
}

type hostStartupWaiter struct {
	startup *groupHostStartup
}

// createContextError checks both the operation and its direct caller. The
// latter can end before cancellation is forwarded to the operation context.
func createContextError(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	if err := callerEnded(ctx); err != nil {
		return err
	}
	if caller, ok := ctx.Value(createCallerContextKey{}).(context.Context); ok && caller != nil {
		return callerEnded(caller)
	}
	return nil
}

func createCallerDone(ctx context.Context) <-chan struct{} {
	if ctx != nil {
		if caller, ok := ctx.Value(createCallerContextKey{}).(context.Context); ok && caller != nil {
			return caller.Done()
		}
	}
	return nil
}

// createDeadlineTimer wakes a wait at the earlier absolute deadline even if
// cancellation has not yet been delivered by either context.
func createDeadlineTimer(ctx context.Context) (*time.Timer, <-chan time.Time) {
	if ctx == nil {
		return nil, nil
	}
	deadline, bounded := ctx.Deadline()
	if caller, ok := ctx.Value(createCallerContextKey{}).(context.Context); ok && caller != nil {
		if callerDeadline, ok := caller.Deadline(); ok && (!bounded || callerDeadline.Before(deadline)) {
			deadline, bounded = callerDeadline, true
		}
	}
	if !bounded {
		return nil, nil
	}
	timer := time.NewTimer(time.Until(deadline))
	return timer, timer.C
}

func (start *groupHostStartup) hasLiveWaiter() bool {
	for _, ctx := range start.waiters {
		if createContextError(ctx) == nil {
			return true
		}
	}
	return false
}

// joinHostStartupLocked registers a waiter while the group admission check
// is held. The reserved Manager worker owns the result even if every waiter
// subsequently leaves. Spawn and Dial run without Manager.mu.
//
// host says how the Host is started: shared, or (host.Pod) dedicated to a Pod.
func (m *Manager) joinHostStartupLocked(ctx context.Context, group string, host hostpool.GroupHost) (*hostStartupWaiter, supervisor.ProcessIdentity, hostpool.Backend, error) {
	if err := createContextError(ctx); err != nil {
		return nil, supervisor.ProcessIdentity{}, nil, err
	}
	start := m.hostStartups[group]
	if start != nil && !start.stopped && !start.hasLiveWaiter() {
		m.abandonHostStartupLocked(group, abandonUnproven)
	}
	if start != nil && start.stopped {
		return nil, supervisor.ProcessIdentity{}, nil, m.hostStartupAbandonedLocked(group, start)
	}
	if start == nil {
		identity, _, backend, held := m.deps.Hosts.GroupIncarnation(group)
		if held && backend != nil {
			return nil, identity, backend, nil
		}
		ticket, ok := m.reserveManagerWorker()
		if !ok {
			return nil, supervisor.ProcessIdentity{}, nil, ErrManagerNotReady
		}
		start = &groupHostStartup{
			done: make(chan struct{}), abandoned: make(chan struct{}),
			waiters: make(map[*hostStartupWaiter]context.Context),
		}
		if m.hostStartups == nil {
			m.hostStartups = make(map[string]*groupHostStartup)
		}
		m.hostStartups[group] = start
		ticket.start(func() {
			m.runGroupHostStartup(group, host, start)
			m.deps.Hosts.CleanupLeftDirectories(m.lifecycleContext())
		})
	}
	waiter := &hostStartupWaiter{startup: start}
	start.waiters[waiter] = ctx
	return waiter, supervisor.ProcessIdentity{}, nil, nil
}

// abandonHostStartupLocked stops group's start, recording cause as the first
// to stop it; a later call changes nothing.
func (m *Manager) abandonHostStartupLocked(group string, cause hostAbandon) {
	start := m.hostStartups[group]
	if start != nil && !start.stopped {
		start.stopped = true
		start.cause = cause
		close(start.abandoned)
	}
}

// abandonSandboxHostStartupsLocked abandons the Host startups of every group
// sandbox is admitted in.
func (m *Manager) abandonSandboxHostStartupsLocked(sandbox string) {
	for _, group := range m.sandboxGroupsLocked(sandbox) {
		m.abandonHostStartupLocked(group, abandonGroupClosed)
	}
}

func (m *Manager) awaitHostStartup(ctx context.Context, group string, waiter *hostStartupWaiter) (supervisor.ProcessIdentity, hostpool.Backend, error) {
	start := waiter.startup
	timer, deadline := createDeadlineTimer(ctx)
	if timer != nil {
		defer timer.Stop()
	}
	select {
	case <-start.done:
	case <-start.abandoned:
	case <-ctx.Done():
	case <-createCallerDone(ctx):
	case <-deadline:
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(start.waiters, waiter)
	if err := createContextError(ctx); err != nil {
		if !start.hasLiveWaiter() && m.hostStartups[group] == start {
			m.abandonHostStartupLocked(group, abandonUnproven)
		}
		return supervisor.ProcessIdentity{}, nil, err
	}
	if start.stopped {
		return supervisor.ProcessIdentity{}, nil, m.hostStartupAbandonedLocked(group, start)
	}
	return start.identity, start.backend, start.err
}

func (m *Manager) runGroupHostStartup(group string, host hostpool.GroupHost, start *groupHostStartup) {
	m.mu.Lock()
	if m.hostStartups[group] != start {
		m.mu.Unlock()
		return
	}
	if start.stopped || !start.hasLiveWaiter() || m.groupClosed[group] ||
		m.groupFencingLocked(group) || m.lifecycleContext().Err() != nil {
		m.abandonHostStartupLocked(group, m.abandonCauseLocked(group))
		delete(m.hostStartups, group)
		start.err = m.hostStartupAbandonedLocked(group, start)
		close(start.done)
		if m.groupCreates[group] == 0 {
			m.forgetUnusedGroupLocked(group)
		}
		m.mu.Unlock()
		return
	}
	// This hold commits the worker to receive the pool's result. A later
	// fence or withdrawal abandons its waiters but leaves that ownership here.
	m.mu.Unlock()
	identity, backend, err := m.deps.Hosts.ReadyForGroup(m.lifecycleContext(), group, host)
	m.mu.Lock()
	if m.hostStartups[group] != start {
		m.mu.Unlock()
		return
	}
	if !start.hasLiveWaiter() || m.groupClosed[group] || m.groupFencingLocked(group) || m.lifecycleContext().Err() != nil {
		m.abandonHostStartupLocked(group, m.abandonCauseLocked(group))
	}
	entry, hostID, entryBackend, held := m.deps.Hosts.GroupIncarnation(group)
	var life *hostLife
	if held && entry == identity && (entryBackend == nil) == (backend == nil) {
		life = m.receiveHostLocked(group, entry, hostID, entryBackend)
	}
	delete(m.hostStartups, group)
	if life != nil && err != nil {
		m.requestHostEndLocked(life, hostEndDoubt, "create_failed", group)
	} else if life != nil && start.stopped {
		m.requestHostEndLocked(life, hostEndIdle, "create_failed", group)
	}
	start.identity, start.backend, start.err = identity, backend, err
	close(start.done)
	if start.stopped && life == nil && m.groupCreates[group] == 0 {
		m.forgetUnusedGroupLocked(group)
	}
	m.mu.Unlock()
	m.startHostEventPump(life)
}
