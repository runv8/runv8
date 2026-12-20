package manager

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/supervisor"
	"golang.org/x/sys/unix"
)

func retainedTestManager(roots ...string) *Manager {
	return &Manager{
		cfg:                 Config{BundleRoots: roots},
		ready:               true,
		sandboxLifetimes:    make(map[string]*sandboxLifetime),
		deleteRequests:      make(map[hostproto.TaskKey]deleteRequestRow),
		sandboxRetirements:  make(map[string]sandboxRetirement),
		ownerRows:           make(map[string]*ownerRow),
		tasks:               make(map[hostproto.TaskKey]*taskRecord),
		byOwnerSequence:     make(map[ownerSequence]*taskRecord),
		latestBySandboxTask: make(map[string]*taskRecord),
		tombstones:          make(map[hostproto.TaskKey]tombstoneRow),
		hostExits:           make(map[string]hostExitRow),
	}
}

func retainedKey(task string, sequence uint64) hostproto.TaskKey {
	return hostproto.TaskKey{TaskID: task, Generation: hostproto.Generation{BootID: "boot", OwnerSession: "session", CreateSequence: sequence}}
}

// retainedHost is a Host identity named by n; with a process, it passes
// Validate (a live, committed process), without one it is a spawn that never
// started (PID 0), as a failed-retired record holds it.
func retainedHost(n int, process bool) supervisor.ProcessIdentity {
	id := supervisor.ProcessIdentity{
		SpawnID: fmt.Sprintf("%032x", n), Role: supervisor.RoleHost, SubjectID: "node", ManagerBootID: "boot",
		CgroupPath: fmt.Sprintf("spawn-%032x", n),
	}
	if process {
		id.PID, id.StartTimeTicks, id.CgroupDevice, id.CgroupInode = 100+n, 1, 1, 1
	}
	return id
}

// retainedSandbox puts an ordinary sandbox, in its first incarnation, and a
// finalized app task of it with its tombstone and delete request.
func retainedSandbox(m *Manager, key hostproto.TaskKey, dir string, identity bundle.Identity) {
	m.sandboxLifetimes["sb"] = &sandboxLifetime{row: sandboxRow{SandboxID: "sb", Incarnation: 1, AnnotationFamily: "containerd"}}
	id := api.BundleIdentity{
		Directory:    api.BundleFileIdentity(identity.Directory),
		Config:       api.BundleFileIdentity(identity.Config),
		ConfigSHA256: identity.ConfigSHA256,
	}
	m.tombstones[key] = tombstoneRow{SandboxID: "sb", TaskID: key.TaskID, Key: key, TaskKind: TaskApp, Finalized: true,
		SandboxIncarnation: 1, BundleDir: dir, BundleIdentity: &id}
	m.deleteRequests[key] = deleteRequestRow{SandboxID: "sb", SandboxIncarnation: 1, Key: key, BundleIdentity: id, Source: deleteSourceTaskService}
}

// A finalized task keeps no row: its tombstone and the owner's sequence answer
// for it, and a row that is not the one held is left alone.
func TestForgetFinalizedTask(t *testing.T) {
	for _, test := range []struct {
		name      string
		kind      TaskKind
		stale     bool // the map holds another row of the key
		wantTasks int
	}{
		{"app", TaskApp, false, 0},
		{"infra", TaskInfra, false, 0},
		{"another row holds the key", TaskApp, true, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := retainedTestManager()
			key := retainedKey("app", 2)
			task := &taskRecord{Key: key, SandboxID: "sb", Kind: test.kind, Finalized: true}
			held := task
			if test.stale {
				held = &taskRecord{Key: key, SandboxID: "sb", Kind: test.kind}
			}
			m.tasks[key] = held
			m.byOwnerSequence[ownerSequence{session: "session", sequence: 2}] = held
			m.latestBySandboxTask[sandboxTaskKey("sb", "app")] = held
			m.tombstones[key] = tombstoneRow{Key: key, Finalized: true}
			m.ownerRows["session"] = &ownerRow{Session: "session", LastCreateSequence: 2}

			m.forgetFinalizedTaskLocked(task)

			if len(m.tasks) != test.wantTasks || len(m.byOwnerSequence) != test.wantTasks || len(m.latestBySandboxTask) != test.wantTasks {
				t.Fatalf("rows left: tasks=%d bySequence=%d latest=%d, want %d", len(m.tasks), len(m.byOwnerSequence), len(m.latestBySandboxTask), test.wantTasks)
			}
			if _, ok := m.tombstones[key]; !ok {
				t.Fatal("the tombstone went with the row")
			}
			if m.ownerRows["session"].LastCreateSequence != 2 {
				t.Fatal("the owner's sequence changed")
			}
		})
	}
}

// The pair of a finalized app task is dropped under one condition; each part of
// it, taken away, keeps the pair.
func TestRetainedPairSweepable(t *testing.T) {
	key := retainedKey("app", 2)
	base := func() *Manager {
		m := retainedTestManager()
		retainedSandbox(m, key, "/bundles/app", bundle.Identity{})
		return m
	}
	for _, test := range []struct {
		name  string
		edit  func(m *Manager)
		named bool
		want  bool
	}{
		{"ordinary sandbox, finalized app", func(m *Manager) {}, false, true},
		{"no delete request yet", func(m *Manager) { delete(m.deleteRequests, key) }, false, true},
		{"no tombstone", func(m *Manager) { delete(m.tombstones, key) }, false, false},
		{"tombstone not finalized", func(m *Manager) {
			row := m.tombstones[key]
			row.Finalized = false
			m.tombstones[key] = row
		}, false, false},
		{"infra task", func(m *Manager) {
			row := m.tombstones[key]
			row.TaskKind = TaskInfra
			m.tombstones[key] = row
		}, false, false},
		{"tombstone without identity", func(m *Manager) {
			row := m.tombstones[key]
			row.BundleIdentity = nil
			m.tombstones[key] = row
		}, false, false},
		{"tombstone without directory", func(m *Manager) {
			row := m.tombstones[key]
			row.BundleDir = ""
			m.tombstones[key] = row
		}, false, false},
		{"a sealed Host batch names the key", func(m *Manager) {}, true, false},
		{"delete request of a lost Task service", func(m *Manager) {
			intent := m.deleteRequests[key]
			intent.TaskServiceLoss = true
			m.deleteRequests[key] = intent
		}, false, false},
		{"no lifetime", func(m *Manager) { delete(m.sandboxLifetimes, "sb") }, false, false},
		{"another incarnation", func(m *Manager) { m.sandboxLifetimes["sb"].row.Incarnation = 2 }, false, false},
		{"retiring", func(m *Manager) { m.sandboxLifetimes["sb"].row.Retiring = true }, false, false},
		{"abandoned", func(m *Manager) { m.sandboxLifetimes["sb"].row.Abandoned = true }, false, false},
		{"Task service lost", func(m *Manager) { m.sandboxLifetimes["sb"].row.TaskServiceLostAt = time.Now() }, false, false},
		{"a Delete is accepted", func(m *Manager) { m.sandboxLifetimes["sb"].accepted = 1 }, false, false},
		{"the deletion worker runs", func(m *Manager) { m.sandboxLifetimes["sb"].workerRunning = true }, false, false},
		{"a retirement row exists", func(m *Manager) { m.sandboxRetirements["sb"] = sandboxRetirement{SandboxID: "sb"} }, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := base()
			test.edit(m)
			if test.named {
				m.hostExits["h1"] = hostExitRow{Identity: retainedHost(1, true), Tasks: []hostproto.TaskKey{key}, Complete: true}
			}
			if got := m.retainedPairSweepableLocked(key, m.hostExitNamesLocked()); got != test.want {
				t.Fatalf("sweepable = %v, want %v", got, test.want)
			}
		})
	}
}

func retainedBundle(t *testing.T, root, name string) (string, bundle.Identity) {
	t.Helper()
	dir := filepath.Join(root, name)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir, retainedIdentity(t, dir)
}

func retainedIdentity(t *testing.T, dir string) bundle.Identity {
	t.Helper()
	fd, err := unix.Open(dir, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	directory, err := bundle.FileIdentityAt(fd, "", unix.AT_EMPTY_PATH)
	if err != nil {
		t.Skipf("no file identity here: %v", err)
	}
	config, err := bundle.FileIdentityAt(fd, "config.json", unix.AT_SYMLINK_NOFOLLOW)
	if err != nil {
		t.Fatal(err)
	}
	return bundle.Identity{Directory: directory, Config: config}
}

// The sweep drops the pair of a task whose bundle is gone and no other; the
// bundle is only read.
func TestSweepRetainedRecords(t *testing.T) {
	root := t.TempDir()
	m := retainedTestManager(root)
	type bundleCase struct {
		name string
		key  hostproto.TaskKey
		dir  string
		want bool // the pair is dropped
	}
	var cases []bundleCase
	add := func(name string, sequence uint64, dir string, identity bundle.Identity, want bool) {
		key := retainedKey(name, sequence)
		retainedSandbox(m, key, dir, identity)
		cases = append(cases, bundleCase{name, key, dir, want})
	}
	present, presentID := retainedBundle(t, root, "present")
	add("present", 2, present, presentID, false)

	removed, removedID := retainedBundle(t, root, "removed")
	if err := os.RemoveAll(removed); err != nil {
		t.Fatal(err)
	}
	add("removed", 3, removed, removedID, true)

	configGone, configGoneID := retainedBundle(t, root, "config-gone")
	if err := os.Remove(filepath.Join(configGone, "config.json")); err != nil {
		t.Fatal(err)
	}
	add("config-gone", 4, configGone, configGoneID, true)

	replaced, replacedID := retainedBundle(t, root, "replaced")
	if err := os.RemoveAll(replaced); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(replaced, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(replaced, "config.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	add("replaced", 5, replaced, replacedID, true)

	// A bundle outside every root is not known to be gone.
	add("outside", 6, filepath.Join(t.TempDir(), "outside"), removedID, false)

	// A gone bundle that a sealed Host batch still names is kept.
	named, namedID := retainedBundle(t, root, "named")
	if err := os.RemoveAll(named); err != nil {
		t.Fatal(err)
	}
	add("named", 7, named, namedID, false)
	m.hostExits["h1"] = hostExitRow{Identity: retainedHost(1, true), Tasks: []hostproto.TaskKey{retainedKey("named", 7)}, Complete: true}

	m.sweepRetainedRecords()

	for _, c := range cases {
		_, hasTomb := m.tombstones[c.key]
		_, hasRequest := m.deleteRequests[c.key]
		if hasTomb != hasRequest {
			t.Fatalf("%s: tombstone %v and delete request %v are not one unit", c.name, hasTomb, hasRequest)
		}
		if hasTomb == c.want {
			t.Fatalf("%s: pair kept = %v, want %v", c.name, hasTomb, !c.want)
		}
	}
	if _, err := os.Stat(present); err != nil {
		t.Fatalf("the sweep touched a bundle: %v", err)
	}

	// An unopenable root is not "gone".
	m2 := retainedTestManager(filepath.Join(root, "no-such-root"))
	key := retainedKey("app", 2)
	retainedSandbox(m2, key, filepath.Join(root, "no-such-root", "app"), presentID)
	m2.sweepRetainedRecords()
	if _, ok := m2.tombstones[key]; !ok {
		t.Fatal("a root that does not open dropped a pair")
	}

	// Not ready or poisoned: nothing is read or dropped.
	m3 := retainedTestManager(root)
	retainedSandbox(m3, retainedKey("removed", 3), removed, removedID)
	m3.ready = false
	m3.sweepRetainedRecords()
	if len(m3.tombstones) != 1 {
		t.Fatal("a Manager that is not ready dropped a pair")
	}
}

// Finalization writes the tombstone, advances the owner's high water over what
// is finalized and leaves no row, whatever the task's kind and its place in
// the owner's sequence.
func TestFinalizeLeavesTombstoneOnly(t *testing.T) {
	for _, test := range []struct {
		name          string
		kind          TaskKind
		other         bool // an earlier, unfinalized task of the owner
		wantHighWater uint64
	}{
		{"app, nothing below", TaskApp, false, 2},
		{"infra, nothing below", TaskInfra, false, 2},
		{"app above an unfinalized task", TaskApp, true, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := retainedTestManager()
			m.ownerRows["session"] = &ownerRow{Session: "session", SandboxID: "sb", LastCreateSequence: 2}
			key := retainedKey("t", 2)
			task := &taskRecord{Key: key, SandboxID: "sb", Kind: test.kind, State: StateStopped, Finalized: true,
				Aborted: true, FrontAbortDisposition: frontAbortShared, FrontReleased: true, changed: make(chan struct{})}
			m.tasks[key] = task
			m.byOwnerSequence[ownerSequence{session: "session", sequence: 2}] = task
			m.latestBySandboxTask[sandboxTaskKey("sb", "t")] = task
			if test.other {
				first := retainedKey("first", 1)
				earlier := &taskRecord{Key: first, SandboxID: "sb", Kind: TaskApp, changed: make(chan struct{})}
				m.tasks[first] = earlier
				m.byOwnerSequence[ownerSequence{session: "session", sequence: 1}] = earlier
			}
			if err := m.finalizeTaskLocked(task); err != nil {
				t.Fatal(err)
			}
			if _, ok := m.tombstones[key]; !ok {
				t.Fatal("no tombstone")
			}
			if m.tasks[key] != nil || m.byOwnerSequence[ownerSequence{session: "session", sequence: 2}] != nil || m.latestBySandboxTask[sandboxTaskKey("sb", "t")] != nil {
				t.Fatal("the finalized task kept a row")
			}
			if got := m.ownerRows["session"].FinalizedHighWater; got != test.wantHighWater {
				t.Fatalf("high water = %d, want %d", got, test.wantHighWater)
			}
			if test.other && m.tasks[retainedKey("first", 1)] == nil {
				t.Fatal("the unfinalized task lost its row")
			}
		})
	}
}

// A sandbox's Hosts at retirement are those a sealed exit batch lists its keys
// under; its finalized tasks of a Host that never ended name nothing, and the
// keys of other sandboxes are not its own.
func TestRetirementHostKeys(t *testing.T) {
	m := retainedTestManager()
	hostB, hostC := retainedHost(2, true), retainedHost(3, true)
	infra := retainedKey("sb", 1)
	m.tasks[infra] = &taskRecord{Key: infra, SandboxID: "sb", Kind: TaskInfra}
	finalized := retainedKey("finalized", 3) // a tombstone only, its Host never ended
	m.tombstones[finalized] = tombstoneRow{Key: finalized, SandboxID: "sb", TaskKind: TaskApp, Finalized: true}
	sealed := retainedKey("sealed", 4) // listed by a batch of hostB
	m.tombstones[sealed] = tombstoneRow{Key: sealed, SandboxID: "sb", TaskKind: TaskApp, Finalized: true}
	foreign := retainedKey("foreign", 5)
	m.tombstones[foreign] = tombstoneRow{Key: foreign, SandboxID: "other", TaskKind: TaskApp, Finalized: true}
	m.hostExits[hostB.SpawnID] = hostExitRow{Identity: hostB, Tasks: []hostproto.TaskKey{sealed, foreign}, Complete: true}
	unknown := retainedKey("unknown", 6) // no row of any kind and no owner
	m.hostExits[hostC.SpawnID] = hostExitRow{Identity: hostC, Tasks: []hostproto.TaskKey{unknown}, Complete: true}

	byHost := m.retirementHostKeysLocked("sb")

	if len(byHost) != 1 || !byHost[hostB][sealed] || len(byHost[hostB]) != 1 {
		t.Fatalf("hosts = %v", byHost)
	}
	if got := m.sandboxOfKeyLocked(unknown); got != "" {
		t.Fatalf("an unknown key belongs to %q", got)
	}
	m.ownerRows["session"] = &ownerRow{Session: "session", SandboxID: "owned"}
	if got := m.sandboxOfKeyLocked(unknown); got != "owned" {
		t.Fatalf("a key of an owner belongs to %q", got)
	}
}

type groupPool struct {
	HostPool
	entries map[string]supervisor.ProcessIdentity
}

func (p groupPool) GroupIncarnation(group string) (supervisor.ProcessIdentity, string, hostpool.Backend, bool) {
	identity, ok := p.entries[group]
	return identity, "", pooledBackend{}, ok
}

// pooledBackend stands for a Host the pool holds; a live record never calls it.
type pooledBackend struct{ hostpool.Backend }

// The Hosts a sandbox's retirement ends include the pool entry of every group
// its apps ran in, after their task rows are gone (group_by image has one group
// per module), and no other sandbox's group.
func TestSandboxHostLives(t *testing.T) {
	hostA, hostB, hostOther := retainedHost(1, true), retainedHost(2, true), retainedHost(3, true)
	for _, test := range []struct {
		name       string
		groups     []string // noted for the sandbox
		otherNoted []string // noted for another sandbox
		bound      bool     // an app task row bound to hostA
		want       []supervisor.ProcessIdentity
	}{
		{"no group noted, no task", nil, nil, false, nil},
		{"one image group, task row gone", []string{"img-a"}, nil, false, []supervisor.ProcessIdentity{hostA}},
		{"two image groups", []string{"img-a", "img-b"}, nil, false, []supervisor.ProcessIdentity{hostA, hostB}},
		{"another sandbox's group is not found", []string{"img-a"}, []string{"img-other"}, false, []supervisor.ProcessIdentity{hostA}},
		{"task row bound and group noted name one Host once", []string{"img-a"}, nil, true, []supervisor.ProcessIdentity{hostA}},
		{"task row without a noted group", nil, nil, true, []supervisor.ProcessIdentity{hostA}},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := retainedTestManager()
			m.hostLives = map[string]*hostLife{}
			m.deps.Hosts = groupPool{entries: map[string]supervisor.ProcessIdentity{"img-a": hostA, "img-b": hostB, "img-other": hostOther}}
			m.hostLives[hostSpawnKey(hostA.SpawnID)] = &hostLife{key: hostSpawnKey(hostA.SpawnID), identity: hostA, group: "img-a", state: hostLive}
			if test.bound {
				key := retainedKey("t", 2)
				m.tasks[key] = &taskRecord{Key: key, SandboxID: "sb", Kind: TaskApp, Host: hostA}
			}
			for _, group := range test.groups {
				m.noteSandboxGroupLocked("sb", group)
			}
			for _, group := range test.otherNoted {
				m.noteSandboxGroupLocked("other-sb", group)
			}
			got := map[supervisor.ProcessIdentity]bool{}
			for life := range m.sandboxHostLivesLocked("sb") {
				got[life.identity] = true
			}
			if len(got) != len(test.want) {
				t.Fatalf("Hosts = %v, want %v", got, test.want)
			}
			for _, identity := range test.want {
				if !got[identity] {
					t.Fatalf("Hosts = %v, want %v", got, test.want)
				}
			}
		})
	}
}

// A finalized task is in no inventory: a Host with nothing but tombstones gets
// no exit batch, and a batch begun while a task ran completes once that task is
// only a tombstone.
func TestWriteHostExitBatchFinalizedTasks(t *testing.T) {
	host := retainedHost(1, true)
	key := retainedKey("finalized", 2)
	for _, test := range []struct {
		name      string
		started   bool // a batch listing key, not complete, was written while the task ran
		wantBatch bool
		wantDone  bool
	}{
		{"a tombstone only: no batch", false, false, false},
		{"a begun batch whose key is now a tombstone: complete", true, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := retainedTestManager()
			m.tombstones[key] = tombstoneRow{Key: key, SandboxID: "sb", TaskKind: TaskApp, Finalized: true}
			if test.started {
				m.hostExits[host.SpawnID] = hostExitRow{SchemaVersion: diag.RecordSchema, Identity: host, Tasks: []hostproto.TaskKey{key}}
			}
			written, err := m.writeHostExitBatchLocked(context.Background(), host)
			if err != nil {
				t.Fatal(err)
			}
			batch, found := m.hostExits[host.SpawnID]
			if written != test.wantBatch || found != test.wantBatch {
				t.Fatalf("written = %v, found = %v, want %v", written, found, test.wantBatch)
			}
			if found && (batch.Complete != test.wantDone || len(batch.Tasks) != 1 || batch.Tasks[0] != key) {
				t.Fatalf("batch = %+v", batch)
			}
		})
	}
}

type processTable map[string]supervisor.ProcessRecord

type processes struct {
	ProcessSupervisor
	table processTable
}

func (p processes) Process(spawnID string) (supervisor.ProcessRecord, error) {
	record, ok := p.table[spawnID]
	if !ok {
		return supervisor.ProcessRecord{}, ErrNotFound
	}
	return record, nil
}

// A Host both sandboxes used is forgotten with neither of them: the sandbox
// that retires first leaves it, and only the last one names it for the
// retirement's process manifest.
func TestFinalRetirementProcessManifestSharedHost(t *testing.T) {
	host := retainedHost(1, false) // a spawn that never started, retired failed
	record := supervisor.ProcessRecord{
		SchemaVersion: supervisor.ProcessRecordSchemaVersion, KernelBootID: "e1ac2894-aa79-41a0-9f31-03bf68a2f79f",
		SpawnID: host.SpawnID, Role: host.Role, SubjectID: host.SubjectID, ManagerBootID: host.ManagerBootID,
		CgroupPath: host.CgroupPath, State: supervisor.StateFailedRetired,
	}
	mine, theirs := retainedKey("mine", 2), retainedKey("theirs", 3)
	for _, test := range []struct {
		name  string
		batch []hostproto.TaskKey
		task  bool // another sandbox's task row is bound to the Host
		want  int  // Hosts in the manifest
	}{
		{"only this sandbox's keys", []hostproto.TaskKey{mine}, false, 1},
		{"another sandbox's key in the batch", []hostproto.TaskKey{mine, theirs}, false, 0},
		{"another sandbox's task row bound to it", []hostproto.TaskKey{mine}, true, 0},
		{"a key nobody can place", []hostproto.TaskKey{mine, retainedKey("unknown", 9)}, false, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := retainedTestManager()
			m.deps.Supervisor = processes{table: processTable{host.SpawnID: record}}
			m.tombstones[mine] = tombstoneRow{Key: mine, SandboxID: "sb", TaskKind: TaskApp, Finalized: true}
			m.tombstones[theirs] = tombstoneRow{Key: theirs, SandboxID: "other", TaskKind: TaskApp, Finalized: true}
			m.hostExits[host.SpawnID] = hostExitRow{Identity: host, Tasks: test.batch, Complete: true}
			if test.task {
				m.tasks[theirs] = &taskRecord{Key: theirs, SandboxID: "other", Kind: TaskApp, Host: host}
			}
			got, err := m.finalRetirementProcessManifestLocked("sb", []retirementHostTasks{{Identity: host, Tasks: []hostproto.TaskKey{mine}}})
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != test.want {
				t.Fatalf("manifest = %v, want %d", got, test.want)
			}
		})
	}
}
