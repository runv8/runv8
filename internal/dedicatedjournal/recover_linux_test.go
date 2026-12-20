//go:build linux

package dedicatedjournal

import (
	"context"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/podcgroup"
)

type fakeObserver struct {
	calls atomic.Int32
	out   Retirement
}

func (o *fakeObserver) Observe(context.Context, Record) (Retirement, error) {
	o.calls.Add(1)
	return o.out, nil
}

// fakeKiller counts its calls and runs after, which stands for the unit ending.
type fakeKiller struct {
	calls atomic.Int32
	after func()
}

func (k *fakeKiller) Kill(context.Context, Record) error {
	k.calls.Add(1)
	if k.after != nil {
		k.after()
	}
	return nil
}

const (
	genA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	genB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	boot = "11111111-2222-3333-4444-555555555555"
)

var everythingGone = Retirement{PIDExited: true, LeafGone: true, InvocationAbsent: true, UnitAbsent: true}

// TestMayKill fixes the conditions under which a generation may be killed.
func TestMayKill(t *testing.T) {
	j := &Journal{owner: Owner{Scope: "manager", Generation: genB}, boot: boot}
	attested := Record{State: Attested, KernelBoot: boot, Owner: Owner{Scope: "manager", Generation: genA}, Attestation: &Attestation{}}
	with := func(f func(*Record)) Record {
		r := attested
		f(&r)
		return r
	}
	k := &fakeKiller{}
	for _, c := range []struct {
		name   string
		r      Record
		killer Killer
		want   bool
	}{
		{"attested, another Generation, this boot, with a killer", attested, k, true},
		{"no killer", attested, nil, false},
		{"intent", with(func(r *Record) { r.State = Intent; r.Attestation = nil }), k, false},
		{"attested without an attestation", with(func(r *Record) { r.Attestation = nil }), k, false},
		{"this Manager's own Generation", with(func(r *Record) { r.Owner.Generation = genB }), k, false},
		{"another boot of the kernel", with(func(r *Record) { r.KernelBoot = "99999999-2222-3333-4444-555555555555" }), k, false},
	} {
		if got := j.mayKill(c.r, c.killer); got != c.want {
			t.Errorf("%s: mayKill = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestSettleOneGone: a generation whose lock file is gone was removed by
// someone else. It is over at once: no observation, no kill, no wait.
func TestSettleOneGone(t *testing.T) {
	dir, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	j := &Journal{live: map[string]struct{}{}, root: dir, owner: Owner{Scope: "manager", Generation: genB}, boot: boot}
	r := Record{State: Attested, KernelBoot: boot, Owner: Owner{Scope: "manager", Generation: genA}, SpawnID: strings.Repeat("c", 32), Attestation: &Attestation{}}
	for _, wait := range []bool{true, false} {
		o, k := &fakeObserver{}, &fakeKiller{}
		var report RecoverReport
		begin := time.Now()
		over, err := j.settleOne(context.Background(), r, o, k, wait, &report)
		if !over || err != nil || report.Kept != 0 || report.Live != 0 || len(report.Failures) != 0 || o.calls.Load() != 0 || k.calls.Load() != 0 || time.Since(begin) > time.Second {
			t.Errorf("wait=%v: over=%v err=%v report=%+v observed=%d killed=%d after %v", wait, over, err, report, o.calls.Load(), k.calls.Load(), time.Since(begin))
		}
	}
}

// rootJournals opens two Journals of different Generations over one runtime
// directory, as a Manager and the Manager that replaced it. The journal's files
// are root's, so these tests run as root (the guest probe runs them).
func rootJournals(t *testing.T) (older, newer *Journal) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("the journal's files are root's: run as root")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	open := func(generation string) *Journal {
		f, err := os.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		j, err := OpenAt(f, Owner{Scope: "manager", Generation: generation})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { j.Close() })
		return j
	}
	return open(genA), open(genB)
}

func testRecord(spawnID string) Record {
	return Record{
		Sandbox: "sb", Task: hostproto.TaskKey{TaskID: "t1", Generation: hostproto.Generation{BootID: "b1", OwnerSession: "s1", CreateSequence: 1}},
		SpawnID: spawnID, Unit: "runv8-app-" + spawnID + ".service",
		Pod: podcgroup.Target{
			Path: "/pods.slice/pod-" + spawnID[:8] + ".slice", Slice: "pod-" + spawnID[:8] + ".slice",
			Identity:      podcgroup.CGIdentity{Device: 1, Inode: 2, MountID: 3, HandleType: 1, Handle: []byte{1, 2, 3, 4}},
			NetworkNSPath: "/run/netns/x", NetworkNSDevice: 1, NetworkNSInode: 2,
		},
		Config: StartConfig{Executable: "/bin/true", WorkingDir: "/", NetworkDevice: 1, NetworkInode: 2, CPUQuota: 1000, CPUPeriod: 1000, MemoryBytes: 1 << 20},
	}
}

// held makes a generation of j that a unit holds: reserved, attested when
// attest is set, its Reservation closed and its lock kept by the returned file.
func held(t *testing.T, j *Journal, spawnID string, attest bool) (unit *os.File) {
	t.Helper()
	ctx := context.Background()
	res, err := j.Reserve(ctx, testRecord(spawnID))
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if attest {
		r := testRecord(spawnID)
		err = j.Attest(ctx, res, Attestation{
			Invocation: strings.Repeat("e", 32), PID: 1, StartTicks: 1, LeafPath: path.Join(r.Pod.Path, r.Unit),
			Leaf: podcgroup.CGIdentity{Device: 1, Inode: 5, MountID: 3, HandleType: 1, Handle: []byte{5, 6, 7, 8}},
		})
		if err != nil {
			t.Fatalf("Attest: %v", err)
		}
	}
	if unit, err = res.DuplicateLock(ctx); err != nil {
		t.Fatalf("DuplicateLock: %v", err)
	}
	_ = res.Close()
	return unit
}

func records(t *testing.T, j *Journal) int {
	t.Helper()
	recs, err := j.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return len(recs)
}

// TestReclaimKillRules runs the kill rules end to end over the real lock files:
// whom a pass kills and whom it leaves, with a fake Killer (the unit ending is
// the fake's closing the lock) and a fake Observer.
func TestReclaimKillRules(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name       string
		ownGen     bool // the generation belongs to the Journal that reclaims
		attest     bool
		withKiller bool
		wantKills  int32
		wantGone   bool
	}{
		{"another Manager's attested Host with a killer: killed, then gone", false, true, true, 1, true},
		{"another Manager's attested Host without a killer: left", false, true, false, 0, false},
		{"another Manager's intent (a gate under way): left", false, false, true, 0, false},
		{"this Manager's own Host: left", true, true, true, 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			older, newer := rootJournals(t)
			owner, reclaimer := older, newer
			if c.ownGen {
				reclaimer = older
			}
			id := strings.Repeat("d", 32)
			unit := held(t, owner, id, c.attest)
			defer unit.Close()
			o := &fakeObserver{out: everythingGone}
			k := &fakeKiller{after: func() { unit.Close() }}
			var killer Killer
			if c.withKiller {
				killer = k
			}
			begin := time.Now()
			done, err := reclaimer.Reclaim(ctx, id, o, killer)
			if done != c.wantGone || k.calls.Load() != c.wantKills || (c.wantGone && records(t, newer) != 0) || (!c.wantGone && records(t, newer) != 1) {
				t.Errorf("done=%v (want %v) err=%v kills=%d (want %d) took %v", done, c.wantGone, err, k.calls.Load(), c.wantKills, time.Since(begin))
			}
			if !c.wantGone && o.calls.Load() != 0 {
				t.Errorf("a generation that stays held was observed %d times", o.calls.Load())
			}
		})
	}
}

// TestSettleManyWaiters: several waiters on one generation whose unit ends are
// all told it is gone at once; the ones that lose the removal do not wait out
// their window for a generation that no longer exists. Settle never kills.
func TestSettleManyWaiters(t *testing.T) {
	older, newer := rootJournals(t)
	id := strings.Repeat("f", 32)
	unit := held(t, older, id, true)
	o := &fakeObserver{out: everythingGone}
	var wg sync.WaitGroup
	results := make([]bool, 6)
	begin := time.Now()
	for i := range results {
		j := newer
		if i%2 == 1 {
			j = older
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], _ = j.Settle(context.Background(), id, o)
		}()
	}
	time.Sleep(150 * time.Millisecond)
	unit.Close()
	wg.Wait()
	for i, done := range results {
		if !done {
			t.Errorf("waiter %d did not see the generation gone", i)
		}
	}
	if took := time.Since(begin); took > 2*time.Second {
		t.Errorf("the waiters took %v: a loser waited out its window", took)
	}
	if n := records(t, newer); n != 0 {
		t.Errorf("%d records left", n)
	}
}
