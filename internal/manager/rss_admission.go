package manager

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/supervisor"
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
	until := time.Now().Add(hostRSSAdmissionWait)
	if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(until) {
		until = callerDeadline
	}
	var notAfter time.Time // the first attempt is bounded as before
	for {
		rss, err := m.sampleHostRSSForAdmission(ctx, group, identity, notAfter)
		if err == nil || !errors.Is(err, hostpool.ErrRSSLate) {
			return rss, err
		}
		m.lockRPC(ctx)
		var closed error
		if m.groupClosed[group] {
			closed = m.groupClosedRefusalLocked(group, api.StagePlacement)
		}
		m.unlockRPC()
		if closed != nil {
			return 0, closed
		}
		if ctx.Err() != nil || !time.Now().Add(hostRSSRetryPause).Before(until) {
			return 0, hostRSSLateForCaller(ctx, err)
		}
		pause := time.NewTimer(hostRSSRetryPause)
		select {
		case <-ctx.Done():
			pause.Stop()
			return 0, hostRSSLateForCaller(ctx, err)
		case <-pause.C:
		}
		if ctx.Err() != nil {
			return 0, hostRSSLateForCaller(ctx, err)
		}
		notAfter = until
	}
}

// sampleHostRSSForAdmission is one attempt of sampleHostRSSAndLock: it
// reads the sample without m.mu, then takes m.mu and, under it, checks that
// the incarnation is still the group's current one, the sample's validity,
// the group's state and, last, the sample's age. It returns with m.mu held
// on success and released on error; nothing before the read holds it. A
// non-zero notAfter also bounds the attempt's deadline. Deadline checks bound
// acceptance, not the duration of a blocked local read.
func (m *Manager) sampleHostRSSForAdmission(ctx context.Context, group string, identity supervisor.ProcessIdentity, notAfter time.Time) (_ uint64, err error) {
	if m == nil || !fsguard.ValidID(group) || ctx == nil || identity.Validate() != nil || identity.Role != supervisor.RoleHost {
		return 0, hostpool.ErrRSSUnavailable
	}
	started := time.Now()
	deadline := started.Add(hostpool.RSSSampleMaxAge)
	if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(deadline) {
		deadline = callerDeadline
	}
	if !notAfter.IsZero() && notAfter.Before(deadline) {
		deadline = notAfter
	}
	sampleCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := hostpool.CheckRSSDeadline(sampleCtx, deadline, time.Now); err != nil {
		return 0, hostRSSLateForCaller(ctx, err)
	}
	sample, err := m.deps.Hosts.SampleHostRSS(sampleCtx, group, identity) // read without m.mu
	completedAt := time.Now()
	m.lockRPC(ctx)
	defer func() {
		if err != nil {
			m.unlockRPC()
		}
	}()
	if !m.hostRSSSampleCurrentLocked(group, identity) {
		// Another incarnation, or the end of this one, took the group while the
		// sample was read: it says nothing about the Host and raises nothing.
		return 0, fmt.Errorf("the sampled Host is no longer the group's current one: %w", hostpool.ErrRSSUnavailable)
	}
	if err != nil {
		if errors.Is(err, hostpool.ErrRSSLate) {
			// The sampler's error stays text: only the late marker and, below,
			// the caller's own context error are passed on.
			return 0, hostRSSLateForCaller(ctx, fmt.Errorf("sample exact host RSS: %w: %w: %v", hostpool.ErrRSSUnavailable, hostpool.ErrRSSLate, err))
		}
		if errors.Is(err, hostpool.ErrHostProcessGone) {
			m.raiseHostDoubtLocked(identity, group, "host_lost")
			return 0, fmt.Errorf("sample exact host RSS: %w: %v", hostpool.ErrHostProcessGone, err)
		}
		return 0, fmt.Errorf("sample exact host RSS: %w: %v", hostpool.ErrRSSUnavailable, err)
	}
	if !validHostRSSSample(sample, identity, started, completedAt) {
		return 0, fmt.Errorf("HostPool returned an invalid or future RSS sample: %w", hostpool.ErrRSSUnavailable)
	}
	if completedAt.Sub(sample.ObservedAt) > hostpool.RSSSampleMaxAge || !completedAt.Before(deadline) || sampleCtx.Err() != nil {
		return 0, hostRSSLateForCaller(ctx, hostpool.RSSLateError(sampleCtx, "HostPool returned the RSS sample after its deadline"))
	}
	if m.groupClosed[group] {
		return 0, m.groupClosedRefusalLocked(group, api.StagePlacement)
	}
	// The wait for m.mu and the pool check above can block: the age is checked
	// last, in the hold the caller uses the sample in.
	if now := time.Now(); now.Sub(sample.ObservedAt) > hostpool.RSSSampleMaxAge || !now.Before(deadline) {
		return 0, hostRSSLateForCaller(ctx, hostpool.RSSLateError(sampleCtx, "the RSS sample aged past its bound before use"))
	}
	return sample.RSSBytes, nil
}

func validHostRSSSample(sample hostpool.RSSSample, identity supervisor.ProcessIdentity, started, completedAt time.Time) bool {
	return sample.Identity == identity && sample.RSSBytes != 0 && !sample.ObservedAt.IsZero() &&
		!sample.ObservedAt.Before(started) && !sample.ObservedAt.After(completedAt)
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

// hostRSSLateForCaller adds the caller's own context error to a late-sample
// error when that context has ended, so the request is answered as cancelled
// or past its deadline; otherwise the late error stands alone. An error that
// already carries it is returned as it is: an attempt and the loop around it
// both ask.
func hostRSSLateForCaller(caller context.Context, err error) error {
	if callerErr := caller.Err(); callerErr != nil && !errors.Is(err, callerErr) {
		return fmt.Errorf("%w: %w", err, callerErr)
	}
	return err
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
	m.rssMu.Lock()
	current, exists := m.rssObservers[group]
	closing := m.rssClosing
	m.rssMu.Unlock()
	if closing || !exists || current != identity {
		return false
	}
	started := time.Now()
	deadline := started.Add(hostpool.RSSSampleMaxAge)
	sampleCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	sample, err := m.deps.Hosts.SampleHostRSS(sampleCtx, group, identity)
	completedAt := time.Now()
	if err != nil && !errors.Is(err, hostpool.ErrHostProcessGone) && !errors.Is(err, hostpool.ErrRSSLate) && m.deps.Supervisor != nil {
		// /proc could not tell (a reaped Host's entry is absent): the
		// Supervisor's pidfd answers whether the incarnation is live, and
		// only its proof makes the sample evidence.
		checkCtx, cancelCheck := context.WithTimeout(ctx, hostpool.RSSSampleMaxAge)
		liveErr := m.deps.Supervisor.CheckLive(checkCtx, identity)
		cancelCheck()
		if errors.Is(liveErr, supervisor.ErrNotLive) || errors.Is(liveErr, supervisor.ErrIdentityMismatch) {
			err = fmt.Errorf("%w: %w", hostpool.ErrHostProcessGone, liveErr)
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.hostRSSObserverRegisteredLocked(group, identity) {
		return false
	}
	if life := m.hostLifeOfLocked(identity); life == nil || life.state != hostLive {
		// Its end owns the incarnation now.
		m.stopHostRSSObserverOf(group, identity)
		return false
	}
	if errors.Is(err, hostpool.ErrHostProcessGone) {
		// Evidence read at the sample, by the incarnation's own observer: it
		// is raised in a closed group too, whose close may be about a task.
		m.raiseHostDoubtLocked(identity, group, "host_lost")
		m.stopHostRSSObserverOf(group, identity)
		return false
	}
	if err != nil || !validHostRSSSample(sample, identity, started, completedAt) {
		return true // skipped; the next tick samples again
	}
	if !m.hostRSSSampleCurrentLocked(group, identity) {
		return true // stale: dropped
	}
	if cached, ok := m.hostRSS[group]; ok && cached.Identity == identity && cached.ObservedAt.After(sample.ObservedAt) {
		return true
	}
	// The age is read after every check that may wait (the pool's lock in
	// hostRSSSampleCurrentLocked), just before the publication.
	if now := time.Now(); !now.Before(deadline) || sampleCtx.Err() != nil || now.Sub(sample.ObservedAt) > hostpool.RSSSampleMaxAge {
		return true // late: dropped
	}
	m.hostRSS[group] = sample
	return true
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
