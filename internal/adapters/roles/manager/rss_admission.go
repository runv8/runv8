package manager

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/node/domain/hosts"
	"github.com/runv8/runv8/internal/node/usecase/observe"
)

// The RSS cache (m.hostRSS) has one publisher: the observer registered for
// the incarnation. A Create decides on the fresh sample it took itself and
// publishes nothing.
//
// A sample that cannot be taken or is not valid says nothing certain about
// the Host: it refuses the admission that needed it, or the observer skips
// it, and the group stays open; the next one samples again. A sample that
// finds the Host process gone or replaced (ErrHostProcessGone, read at the
// sample: an exit, or another start time) is evidence about that
// incarnation: a doubt (host_lost), so that a Host no task was assigned to
// yet, which no event pump watches, ends too. A sample that is unknown only
// because it was late (ErrRSSLate) refuses, or is dropped, and leaves the
// cache as it was. A sample whose incarnation is no longer the group's
// current one is stale: it is dropped and raises nothing. Disagreement
// between the cache, the pool and a task is not evidence about either Host.

// hostRSSAdmissionWait bounds how long Create keeps trying to obtain a fresh
// sample whose attempts were only late; the caller's own deadline, when
// earlier, bounds it instead. hostRSSRetryPause separates two attempts.
const (
	hostRSSAdmissionWait = 2 * time.Second
	hostRSSRetryPause    = 10 * time.Millisecond
)

// sampleHostRSSAndLock takes Create's fresh sample of identity, read without
// m.mu, and returns its RSS with m.mu held for the final admission checks;
// on error the lock is released. No sample is accepted after its
// RSSSampleMaxAge freshness window, and the wait for m.mu counts in it.
//
// An attempt that was only late (ErrRSSLate: the Manager could not take
// the sample in time, for example while it starts many Hosts at once after a
// restart) says nothing about the Host. Create then takes a new sample, with
// the lock released between attempts, until hostRSSAdmissionWait or the
// caller's deadline; a retry that gets m.mu only after that bound is late at
// once. Only when no attempt is in time is this admission refused, as
// retryable, with the group left open. A fault ends the attempts with its
// present answer; so does a closed group, checked after every late attempt.
func (m *Manager) sampleHostRSSAndLock(ctx context.Context, group string, identity supervisor.ProcessIdentity) (uint64, error) {
	var reading hostpool.RSSSample
	admission := observe.RSSAdmission{
		Source:      m.rssSource(group, identity, &reading),
		Wait:        hostRSSAdmissionWait,
		RetryPause:  hostRSSRetryPause,
		Unavailable: hostpool.ErrRSSUnavailable,
		ValidInputs: func() bool {
			return m != nil && fsguard.ValidID(group) && ctx != nil && identity.Validate() == nil && identity.Role == supervisor.RoleHost
		},
		CheckDeadline: func(ctx context.Context, deadline time.Time) error {
			return hostpool.CheckRSSDeadline(ctx, deadline, time.Now)
		},
		LateError: hostpool.RSSLateError,
		Lock:      func() { m.lockRPC(ctx) },
		Unlock:    m.unlockRPC,
		Current:   func() bool { return m.hostRSSSampleCurrentLocked(group, identity) },
		ClosedRefusal: func() error {
			if m.groupClosed[group] {
				return m.groupClosedRefusalLocked(group, api.StagePlacement)
			}
			return nil
		},
		ReportHostLost: func() { m.raiseHostDoubtLocked(identity, group, "host_lost") },
	}
	return admission.SampleAndLock(ctx)
}

func (m *Manager) rssSource(group string, identity supervisor.ProcessIdentity, reading *hostpool.RSSSample) observe.RSSSource {
	return observe.RSSSource{
		MaxAge:      hostpool.RSSSampleMaxAge,
		Late:        hostpool.ErrRSSLate,
		ProcessGone: hostpool.ErrHostProcessGone,
		Read: func(ctx context.Context) (hosts.RSSSample, time.Time, error) {
			sample, err := m.deps.Hosts.SampleHostRSS(ctx, group, identity)
			completedAt := time.Now()
			*reading = sample
			return hosts.RSSSample{Matches: sample.Identity == identity, RSSBytes: sample.RSSBytes, ObservedAt: sample.ObservedAt}, completedAt, err
		},
	}
}

// hostRSSSampleCurrentLocked reports whether identity is still a live
// incarnation and the one the pool holds for group: a sample of any other is
// stale.
func (m *Manager) hostRSSSampleCurrentLocked(group string, identity supervisor.ProcessIdentity) bool {
	life := m.hostLifeOfLocked(identity)
	if life == nil || life.state != hostLive {
		return false
	}
	current, _, _, ok := m.deps.Hosts.GroupIncarnation(group)
	return ok && current == identity
}

// startHostRSSObserverLocked registers the one observer of life, a live
// incarnation with a READY Host, when its record is made or receives its
// Host: observation is the record's, from live to the start of its end
// (requestHostEndLocked deregisters it there), and a group's close does not
// stop it. A registration of an earlier incarnation of the group is
// replaced: that observer stops at its next tick, and its late samples are
// dropped. The caller holds m.mu (lock order m.mu, then rssMu), so an end
// that begins later finds the registration to remove.
func (m *Manager) startHostRSSObserverLocked(life *hostLife) {
	group, identity := life.group, life.identity
	if m == nil || life.state != hostLive || life.backend == nil || !fsguard.ValidID(group) ||
		identity.Validate() != nil || identity.Role != supervisor.RoleHost {
		return
	}
	m.rssMu.Lock()
	if m.rssClosing || m.lifecycleCtx == nil || m.lifecycleCtx.Err() != nil {
		m.rssMu.Unlock()
		return
	}
	if current, exists := m.rssObservers[group]; exists && current == identity {
		m.rssMu.Unlock()
		return
	}
	if m.rssObservers == nil {
		m.rssObservers = make(map[string]supervisor.ProcessIdentity)
	}
	m.rssObservers[group] = identity
	ctx := m.lifecycleCtx
	m.rssWG.Add(1)
	m.rssMu.Unlock()

	go func() {
		defer m.rssWG.Done()
		ticker := time.NewTicker(hostpool.RSSSampleMaxAge)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !m.observeHostRSS(ctx, group, identity) {
					return
				}
			}
		}
	}()
}

// observeHostRSS is one tick of the observer of group's incarnation
// identity, and the cache's one publication. It reports whether the observer
// goes on. The sample is read without m.mu; then, under m.mu (and rssMu
// inside it): an observer no longer registered stops; one whose incarnation
// is no longer live stops and deregisters, its end owns it; a sample that
// proves the Host gone raises its doubt, also in a closed group, and stops
// the observer (a dead incarnation stays dead, so that verdict does not
// age; a sample /proc could not read is evidence only when the
// Supervisor's pidfd check proves the incarnation not live). A sample is
// published only while its incarnation is the group's current one and,
// checked last, just before the publication, within its deadline; any
// other is dropped and raises nothing. A closed group keeps its observer.
func (m *Manager) observeHostRSS(ctx context.Context, group string, identity supervisor.ProcessIdentity) bool {
	var reading hostpool.RSSSample
	observer := observe.RSSObserver{
		Source: m.rssSource(group, identity, &reading),
		Active: func() bool {
			m.rssMu.Lock()
			current, exists := m.rssObservers[group]
			closing := m.rssClosing
			m.rssMu.Unlock()
			return !closing && exists && current == identity
		},
		ConfirmGone: func(ctx context.Context) error {
			return m.confirmSampledHostGone(ctx, identity)
		},
		Lock:       m.mu.Lock,
		Unlock:     m.mu.Unlock,
		Registered: func() bool { return m.hostRSSObserverRegisteredLocked(group, identity) },
		Live: func() bool {
			life := m.hostLifeOfLocked(identity)
			return life != nil && life.state == hostLive
		},
		Stop:           func() { m.stopHostRSSObserverOf(group, identity) },
		ReportHostLost: func() { m.raiseHostDoubtLocked(identity, group, "host_lost") },
		Current:        func() bool { return m.hostRSSSampleCurrentLocked(group, identity) },
		HasNewerSample: func(observedAt time.Time) bool {
			cached, ok := m.hostRSS[group]
			return ok && cached.Identity == identity && cached.ObservedAt.After(observedAt)
		},
		Publish: func() { m.hostRSS[group] = reading },
	}
	return observer.Tick(ctx)
}

// When /proc could not tell whether the Host is still running, only the
// Supervisor's pidfd can turn a failed measurement into evidence.
func (m *Manager) confirmSampledHostGone(ctx context.Context, identity supervisor.ProcessIdentity) error {
	if m.deps.Supervisor == nil {
		return nil
	}
	checkCtx, cancelCheck := context.WithTimeout(ctx, hostpool.RSSSampleMaxAge)
	liveErr := m.deps.Supervisor.CheckLive(checkCtx, identity)
	cancelCheck()
	if errors.Is(liveErr, supervisor.ErrNotLive) || errors.Is(liveErr, supervisor.ErrIdentityMismatch) {
		return fmt.Errorf("%w: %w", hostpool.ErrHostProcessGone, liveErr)
	}
	return nil
}

// hostRSSObserverRegisteredLocked reports whether identity is still group's
// registered observer. The caller holds m.mu (lock order m.mu, rssMu).
func (m *Manager) hostRSSObserverRegisteredLocked(group string, identity supervisor.ProcessIdentity) bool {
	m.rssMu.Lock()
	defer m.rssMu.Unlock()
	current, exists := m.rssObservers[group]
	return exists && current == identity
}

// BeginClose closes the Manager worker and RSS observer admission gates, then
// cancels their shared lifetime. It deliberately avoids m.mu and does not
// wait: cancellation must be issued even when a worker is still finishing a
// record operation and cannot join before the teardown deadline.
func (m *Manager) BeginClose() {
	if m == nil {
		return
	}
	// No Host admits a request of its own once the close begins.
	m.front.hosts.banAll()
	m.closeManagerWorkers()
	m.rssMu.Lock()
	m.rssClosing = true
	cancel := m.lifecycleCancel
	m.rssMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// stopRSSObservers initiates cancellation and joins all lifecycle-owned RSS
// workers before returning.
func (m *Manager) stopRSSObservers() {
	if m == nil {
		return
	}
	m.BeginClose()
	m.rssWG.Wait()
}

// stopHostRSSObserverOf deregisters the group's observer only if it watches
// identity, so a lost Host's observer cannot close the reopened group.
func (m *Manager) stopHostRSSObserverOf(group string, identity supervisor.ProcessIdentity) {
	m.rssMu.Lock()
	if current, exists := m.rssObservers[group]; exists && current == identity {
		delete(m.rssObservers, group)
	}
	m.rssMu.Unlock()
}

// hostRSSObserverNamesLocked reports whether an RSS observer is registered for
// the Host spawn spawnID. The caller holds m.mu (lock order m.mu, rssMu).
func (m *Manager) hostRSSObserverNamesLocked(spawnID string) bool {
	m.rssMu.Lock()
	defer m.rssMu.Unlock()
	for _, identity := range m.rssObservers {
		if identity.SpawnID == spawnID {
			return true
		}
	}
	return false
}
