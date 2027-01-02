package manager

import (
	"context"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
)

// hostLogSink hands a Host's console records to the owner session's
// endpoint. The IPC server implements it.
type hostLogSink interface {
	// deliverTaskLogs adds the records to the session's endpoint if its lease
	// is live.
	deliverTaskLogs(session string, items []logbuf.Item[hostproto.TaskKey])
}

// startHostEventPump starts receiving the events of a live incarnation with
// a Host, once per Host spawn. Every Create that receives a READY Host from
// the pool asks for it, so the incarnation has its reporter from the first
// receipt on, whatever its Creates' outcomes; the pump ends with the Host's
// transport, reporting a failure that the Host's end does not expect. The
// caller holds no lock.
func (m *Manager) startHostEventPump(life *hostLife) {
	if m == nil || m.deps.Hosts == nil || life == nil {
		return
	}
	m.mu.Lock()
	backend, identity, live := life.backend, life.identity, life.state == hostLive
	m.mu.Unlock()
	if !live || backend == nil || identity.Role != supervisor.RoleHost || identity.Validate() != nil {
		return
	}
	pumps := m.deps.Hosts.HostEvents()
	if pumps == nil {
		return
	}
	pumps.Start(identity, backend, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.hostLives[life.key] == life && life.state == hostLive
	}, hostEventSink{m})
}

// hostEventSink is the Manager as the event pumps' handler.
type hostEventSink struct{ m *Manager }

func (h hostEventSink) HostRetiringOrRetired(identity supervisor.ProcessIdentity) bool {
	return h.m.hostRetiringOrRetired(identity)
}

func (h hostEventSink) ReceiveHostReceipt(identity supervisor.ProcessIdentity, ack hostproto.DestroyAck) error {
	return h.m.receiveHostReceipt(identity, ack)
}

func (h hostEventSink) FenceLostHost(stop context.Context, identity supervisor.ProcessIdentity) {
	h.m.fenceLostHost(stop, identity)
}

// hostRetiringOrRetired reports whether the Host's end expects its transport
// to fail: a doubt is ending it, its fence was sent, or it is gone. A failure
// during an idle end's drain is evidence and raises the reason to doubt.
func (m *Manager) hostRetiringOrRetired(identity supervisor.ProcessIdentity) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	life := m.hostLifeOfLocked(identity)
	return life != nil && (life.state == hostGone || life.reason == hostEndDoubt || life.fencing || life.step >= hostStepFenceSent)
}

// The caller has completed this exact Host's retirement and stopped its other
// consumers. Never hold hostExit while joining: a callback may be waiting for
// that lock to finish its batch and acknowledgement.
func (m *Manager) quiesceHostEvents(ctx context.Context, identity supervisor.ProcessIdentity) error {
	if ctx == nil || m == nil || m.deps.Hosts == nil || m.deps.Hosts.HostEvents() == nil || identity.Role != supervisor.RoleHost || identity.Validate() != nil {
		return ErrFailedPrecondition
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.deps.Hosts.HostEvents().Quiesce(ctx, identity, func() error {
		m.mu.Lock()
		defer m.mu.Unlock()
		if !m.hostGoneLocked(identity) {
			return ErrFailedPrecondition
		}
		for _, task := range m.tasks {
			if task.Host == identity && !task.Finalized {
				return ErrFailedPrecondition
			}
		}
		return nil
	})
}

// fenceLostHost raises a doubt about a Host whose events can no longer be
// trusted or whose transport failed; its end's worker fences and settles it.
func (m *Manager) fenceLostHost(_ context.Context, identity supervisor.ProcessIdentity) {
	m.mu.Lock()
	defer m.mu.Unlock()
	life := m.hostLifeOfLocked(identity)
	if life == nil || life.state == hostGone {
		return
	}
	life.lost = true
	m.requestHostEndLocked(life, hostEndDoubt, "host_lost", "")
}
