package manager

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/supervisor"
)

// rssGateHosts is a Host pool of one live Host whose RSS sample waits for the
// test: it reports that it has entered, waits to be released, then returns a
// sample observed at that moment.
type rssGateHosts struct {
	HostPool
	host    supervisor.ProcessIdentity
	entered chan struct{}
	release chan struct{}
}

func (h *rssGateHosts) GroupIncarnation(string) (supervisor.ProcessIdentity, string, hostpool.Backend, bool) {
	return h.host, "", nil, true
}

func (h *rssGateHosts) SampleHostRSS(_ context.Context, id supervisor.ProcessIdentity) (hostpool.RSSSample, error) {
	h.entered <- struct{}{}
	<-h.release
	return hostpool.RSSSample{Identity: id, RSSBytes: 100 << 20, ObservedAt: time.Now()}, nil
}

// rssWait receives from ch, or fails the test after a bound, so that a
// regression fails instead of hanging.
func rssWait[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// Create's RSS sample is read without m.mu, and the wait for m.mu after it
// counts toward the sample's age: a sample taken in time is returned with
// m.mu held; one that waited for m.mu past RSSSampleMaxAge is refused as late
// with m.mu released.
func TestSampleHostRSSForAdmissionReadsWithoutLock(t *testing.T) {
	host := retainedHost(1, true)
	hosts := &rssGateHosts{host: host, entered: make(chan struct{}, 1), release: make(chan struct{})}
	// Built directly, with only what the attempt reads: a started Manager has
	// workers of its own that take m.mu.
	m := &Manager{
		deps:      Dependencies{Hosts: hosts},
		hostLives: map[string]*hostLife{hostSpawnKey(host.SpawnID): {key: hostSpawnKey(host.SpawnID), identity: host, group: "g", state: hostLive}},
	}
	holding := false // the test holds m.mu
	t.Cleanup(func() {
		close(hosts.release) // a sample still waiting goes on, so no goroutine is left behind
		if holding {
			m.mu.Unlock()
		}
	})

	type answer struct {
		rss uint64
		err error
	}
	attempt := func() <-chan answer {
		done := make(chan answer, 1)
		go func() {
			rss, err := m.sampleHostRSSForAdmission(context.Background(), "g", host, time.Time{})
			done <- answer{rss, err}
		}()
		select {
		case <-hosts.entered:
		case got := <-done:
			t.Fatalf("returned before it read the sample: rss=%d err=%v", got.rss, got.err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the sample to be read")
		}
		return done
	}

	// In time: m.mu is free while the sample is read, and held on return.
	done := attempt()
	if !m.mu.TryLock() {
		t.Fatal("m.mu is held while the RSS sample is read")
	}
	m.mu.Unlock()
	hosts.release <- struct{}{}
	if got := rssWait(t, done, "the in-time attempt"); got.err != nil || got.rss != 100<<20 {
		t.Fatalf("in-time sample: rss=%d err=%v", got.rss, got.err)
	}
	if m.mu.TryLock() {
		t.Fatal("m.mu is not held after an accepted sample")
	}
	m.mu.Unlock()

	// The test holds m.mu past the freshness window: the sample is late,
	// however the attempt's checks tell, and m.mu is released.
	done = attempt()
	m.mu.Lock()
	holding = true
	hosts.release <- struct{}{}
	time.Sleep(hostpool.RSSSampleMaxAge + 20*time.Millisecond)
	m.mu.Unlock()
	holding = false
	if got := rssWait(t, done, "the late attempt"); !errors.Is(got.err, hostpool.ErrRSSLate) {
		t.Fatalf("sample that waited for m.mu: rss=%d err=%v, want ErrRSSLate", got.rss, got.err)
	}
	if !m.mu.TryLock() {
		t.Fatal("m.mu is held after a late sample")
	}
	m.mu.Unlock()
}
