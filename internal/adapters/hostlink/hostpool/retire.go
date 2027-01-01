package hostpool

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostclient"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
)

// CallGate counts a Host backend's wire calls in flight, each from its entry
// until its result is applied (also after its caller stopped waiting), and
// decides whether a call may be dispatched at all: only while the incarnation is live and no
// stream of its client has failed. Once the Host's end has begun it refuses
// every new call; the end waits, for a bounded time, for the count to reach
// zero. The close is one way: the Manager makes it in the transition that
// begins the end (a projection of the incarnation's state, since the gate
// cannot take the Manager's lock), and nothing opens the gate again. A
// failed stream is read from the client's own TransportFailure, which is
// backend-wide, so a control call is refused once the invoke stream died.
type CallGate struct {
	mu     sync.Mutex
	calls  int
	closed bool
	// failed is the client's TransportFailure, set once when the backend is
	// made.
	failed <-chan struct{}
	// closing, set once when the backend is made, is called as the gate closes, before it
	// does: it bans the words the Host reads.
	closing func()
}

// ErrNotSent marks a call whose request the client never wrote: the Host saw
// nothing of it.
var ErrNotSent = hostclient.ErrNotSent

// ErrHostRefused is a call refused before any frame was written, by the gate
// or by a banned client: the incarnation is ending, or its transport has
// failed. It is not a failed stream of this call (StreamFailed answers false);
// the caller reads the incarnation's record to know whether it is evidence.
var ErrHostRefused = hostclient.ErrHostRefused

// The client's transport errors a call's result can carry, for the records
// that name them by class.
var (
	ErrConnectionLost    = hostclient.ErrConnectionLost
	ErrConnectionClosed  = hostclient.ErrConnectionClosed
	ErrProtocolViolation = hostclient.ErrProtocolViolation
	ErrUnknownResponseID = hostclient.ErrUnknownResponseID
	ErrEventBackpressure = hostclient.ErrEventBackpressure
	ErrCallOverdue       = hostclient.ErrCallOverdue
	ErrTooManyPending    = hostclient.ErrTooManyPending
	// ErrDeadlineBeforeWrite: an Initialize not written because its wire
	// deadline came first.
	ErrDeadlineBeforeWrite = hostclient.ErrDeadlineBeforeWrite
)

// CallGateHolder is a backend with a call gate.
type CallGateHolder interface {
	CallGate() *CallGate
}

// hostCallGatePoll is how often an end looks at the call count.
const hostCallGatePoll = 5 * time.Millisecond

func (g *CallGate) enter() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	if g.failed != nil {
		select {
		case <-g.failed:
			return false
		default:
		}
	}
	g.calls++
	return true
}

func (g *CallGate) leave() {
	g.mu.Lock()
	if g.calls > 0 {
		g.calls--
	}
	g.mu.Unlock()
}

// Close refuses every call from now on.
func (g *CallGate) Close() {
	if g.closing != nil {
		g.closing()
	}
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

// WaitIdle returns nil once no call is in flight, or the context's error, or
// errGateWaitStopped when stop is closed first.
func (g *CallGate) WaitIdle(ctx context.Context, stop <-chan struct{}) error {
	ticker := time.NewTicker(hostCallGatePoll)
	defer ticker.Stop()
	for {
		g.mu.Lock()
		calls := g.calls
		g.mu.Unlock()
		if calls == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-stop:
			return ErrGateWaitStopped
		case <-ticker.C:
		}
	}
}

// ErrGateWaitStopped ends a WaitIdle whose caller stopped waiting.
var ErrGateWaitStopped = errors.New("call gate wait stopped")

// HasHostIdentity reports whether a published entry of the pool, a failed
// start's included, names identity. The Manager asks before it forgets a Host,
// which it does only after that Host's start was published, so a start in
// progress is never that Host's.
func (p *Pool) HasHostIdentity(identity supervisor.ProcessIdentity) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, entry := range p.groups {
		if hostStartupPublished(entry) && entry.identity == identity {
			return true
		}
	}
	return false
}

// GroupHostHeld: the pool still holds an entry for the group, a Host that is
// starting, published (also while retiring) or whose exit is not yet proven.
func (p *Pool) GroupHostHeld(group string) bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.groups[group] != nil
}

// WithGroupsHeld runs f while the pool's lock is held; held answers
// GroupHostHeld without taking the lock again. The dump uses it so that the
// Hosts the pool holds and its directory notes and pins (DumpRecords, called
// from f) are of the same moment.
func (p *Pool) WithGroupsHeld(f func(held func(group string) bool)) {
	if p == nil {
		f(func(string) bool { return false })
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	f(func(group string) bool { return p.groups[group] != nil })
}

// DumpRecords gives the directory notes and socket pins to put, then runs
// inner, all under socketPinMu (the dump holds p.mu around it), so that inner
// reads the rest of the dump at the same moment.
func (p *Pool) DumpRecords(put func(kind, id string, value any), inner func()) {
	if p == nil {
		inner()
		return
	}
	p.socketPinMu.RLock()
	defer p.socketPinMu.RUnlock()
	defer inner()
	for hostID, row := range p.hostDirectories {
		put(managerHostDirectoryKind, hostID, row)
	}
	for spawnID, pin := range p.socketPins {
		put(hostSocketPinRecordKind, spawnID, pin)
	}
}

var _ CallGateHolder = (*hostBackend)(nil)

type ReceiptPool interface {
	HasHostIdentity(supervisor.ProcessIdentity) bool
}

// HostIncarnation finds the pool entry of the Host spawn spawnID: a READY
// Host or a retained failed start. backend is nil for a failed start.
func (p *Pool) HostIncarnation(spawnID string) (group string, identity supervisor.ProcessIdentity, backend Backend, ok bool) {
	if p == nil || spawnID == "" {
		return "", supervisor.ProcessIdentity{}, nil, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for candidate, startup := range p.groups {
		if hostStartupPublished(startup) && startup.identity.SpawnID == spawnID {
			return candidate, startup.identity, startup.backend, true
		}
	}
	return "", supervisor.ProcessIdentity{}, nil, false
}

// GroupIncarnation returns the group's published entry: a READY Host
// (backend set) or a retained failed start (backend nil; identity complete,
// partial or empty, and hostID the note of its socket directory, if any).
func (p *Pool) GroupIncarnation(group string) (identity supervisor.ProcessIdentity, hostID string, backend Backend, ok bool) {
	if p == nil {
		return supervisor.ProcessIdentity{}, "", nil, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	startup := p.groups[group]
	if !hostStartupPublished(startup) {
		return supervisor.ProcessIdentity{}, "", nil, false
	}
	return startup.identity, startup.hostID, startup.backend, true
}

// ReleaseIncarnation drops group's entry if it is still the incarnation
// named by spawnID (a spawn) or, with spawnID empty, by hostID (a failed
// start's note). An entry still starting is a later start and is kept: its
// fields are written outside p.mu until it is published.
func (p *Pool) ReleaseIncarnation(group, spawnID, hostID string) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	startup := p.groups[group]
	if startup == nil || !hostStartupPublished(startup) {
		return
	}
	if spawnID != "" && startup.identity.SpawnID == spawnID ||
		spawnID == "" && hostID != "" && startup.identity.SpawnID == "" && startup.hostID == hostID {
		delete(p.groups, group)
	}
}
