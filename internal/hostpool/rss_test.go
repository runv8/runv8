package hostpool

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/runv8/runv8/internal/supervisor"
)

type sampledBackend struct {
	Backend
	_ int
}

// A sample is of the one READY Host the pool holds for the identity, read from
// the process that has its PID and start time.
func TestSampleHostRSSIsOfTheOnePublishedLiveProcess(t *testing.T) {
	ticks, err := readProcStartTicks(os.ReadFile, "/proc/self/stat")
	if err != nil {
		t.Fatal(err)
	}
	live := supervisor.ProcessIdentity{
		SpawnID: strings.Repeat("a", 32), Role: supervisor.RoleHost, SubjectID: strings.Repeat("b", 64),
		PID: os.Getpid(), StartTimeTicks: ticks, ManagerBootID: strings.Repeat("c", 32),
		CgroupPath: "runv8/host", CgroupDevice: 1, CgroupInode: 1,
	}
	reused, other := live, live
	reused.StartTimeTicks++
	other.SpawnID = strings.Repeat("d", 32)
	done := make(chan struct{})
	close(done)
	entry := func(identity supervisor.ProcessIdentity) *hostStartup {
		return &hostStartup{done: done, identity: identity, backend: &sampledBackend{}}
	}
	for _, test := range []struct {
		name   string
		groups map[string]*hostStartup
		sample supervisor.ProcessIdentity
		want   error
	}{
		{"the published live process", map[string]*hostStartup{"g": entry(live)}, live, nil},
		{"the PID is another process now", map[string]*hostStartup{"g": entry(reused)}, reused, ErrHostProcessGone},
		{"another Host is published", map[string]*hostStartup{"g": entry(other)}, live, ErrHostProcessGone},
		{"published for two groups", map[string]*hostStartup{"g": entry(live), "h": entry(live)}, live, ErrHostProcessGone},
	} {
		pool := &Pool{config: HostPoolConfig{ManagerBootID: live.ManagerBootID}, groups: test.groups}
		sample, err := pool.SampleHostRSS(context.Background(), test.sample)
		// A stalled machine may miss the sample's deadline; ask again.
		for attempt := 0; errors.Is(err, ErrRSSLate) && attempt < 50; attempt++ {
			sample, err = pool.SampleHostRSS(context.Background(), test.sample)
		}
		if !errors.Is(err, test.want) || (test.want == nil) != (sample.RSSBytes > 0) {
			t.Errorf("%s: sample of %d bytes, error %v, want %v", test.name, sample.RSSBytes, err, test.want)
		}
	}
}
