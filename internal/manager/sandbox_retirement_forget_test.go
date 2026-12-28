package manager

import (
	"context"
	"testing"

	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/supervisor"
)

// noRetiredFronts is a resolver that holds no retired Front.
type noRetiredFronts struct{ SandboxResolver }

func (noRetiredFronts) RetiredIdentity(string) (FrontIdentity, bool) { return FrontIdentity{}, false }

// emptiedPool is a pool that has released every Host.
type emptiedPool struct {
	groupPool
	pumps *hostpool.EventPumps
}

func (emptiedPool) GroupHostHeld(string) bool { return false }
func (emptiedPool) HostIncarnation(string) (string, supervisor.ProcessIdentity, hostpool.Backend, bool) {
	return "", supervisor.ProcessIdentity{}, nil, false
}
func (emptiedPool) ReleaseIncarnation(string, string, string)       {}
func (emptiedPool) HasHostIdentity(supervisor.ProcessIdentity) bool { return false }
func (p emptiedPool) HostEvents() *hostpool.EventPumps              { return p.pumps }

// receiptSupervisor answers the one call that a Host end makes from its
// released checkpoint: the forget of the Host's unused receipt.
type receiptSupervisor struct {
	ProcessSupervisor
	forget func()
}

func (s receiptSupervisor) ForgetRetired(context.Context, supervisor.ProcessIdentity) error {
	s.forget()
	return nil
}

// endHostKeptByReceipt runs the rest of an ending Host's end. The group opens
// when the Host is gone but stays while the unused receipt is held, which is
// still so at the Supervisor's forget.
func endHostKeptByReceipt(t *testing.T, m *Manager, group string) {
	t.Helper()
	var life *hostLife
	for _, l := range m.hostLives {
		life = l
	}
	held := false
	m.deps.Supervisor = receiptSupervisor{forget: func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		held = true
		if !life.receipt || life.state != hostGone {
			t.Errorf("at the forget: receipt = %v, state = %v", life.receipt, life.state)
		}
		if closed, known := m.groupClosed[group]; !known || closed {
			t.Errorf("with the receipt held: known = %v, closed = %v, want an open group", known, closed)
		}
	}}
	m.retirementIPC = &IPCServer{}
	if stage, err := m.endHostOnce(context.Background(), life); err != nil {
		t.Fatalf("end the Host at %s: %v", stage, err)
	}
	if !held {
		t.Error("the Host's end held no receipt")
	}
	if len(m.hostLives) != 0 {
		t.Error("the Host's record is still held")
	}
}

// A sandbox's group closed during its final retirement is not forgotten by
// the prune; the retirement's last step, which opens it again, forgets it.
func TestFinalRetirementForgetsTheGroup(t *testing.T) {
	// closeGroup closes group for a doubt about "sb" while it is retiring.
	closeGroup := func(m *Manager, group, reason string) {
		m.closeGroupForSandboxLocked(group, "sb", reason)
	}
	for _, test := range []struct {
		name     string
		assigned map[string]string // sandbox -> its shared group
		during   func(m *Manager)  // while "sb" retires, before the prune
		group    string
		// app says group is one an app task of "sb" ran in, not its own.
		app    bool
		kept   bool
		closed bool
		// ended runs after the retirement and must leave the group forgotten.
		ended func(t *testing.T, m *Manager, group string)
	}{
		{name: "own group, never closed", group: "sb"},
		{name: "own group, closed during the retirement", group: "sb",
			during: func(m *Manager) { closeGroup(m, "sb", "task_service_lost") }},
		{name: "own group, closed for good", group: "sb", kept: true, closed: true,
			during: func(m *Manager) { closeGroup(m, "sb", "finalize_failed") }},
		{name: "own group, a Host startup still running", group: "sb", kept: true,
			during: func(m *Manager) {
				closeGroup(m, "sb", "task_service_lost")
				m.hostStartups["sb"] = &groupHostStartup{abandoned: make(chan struct{})}
			}},
		{name: "own group, its Host still ending", group: "sb", kept: true, closed: true,
			during: func(m *Manager) {
				closeGroup(m, "sb", "task_service_lost")
				identity := retainedHost(1, true)
				key := hostSpawnKey(identity.SpawnID)
				// Released, with its process's exit proven: what is left
				// of its end is to be gone and to give up its receipt.
				m.hostLives = map[string]*hostLife{key: {key: key, identity: identity, group: "sb",
					groups: map[string]bool{"sb": true}, state: hostEnding, reason: hostEndDoubt,
					step: hostStepSocketsCleaned, process: true, done: make(chan struct{})}}
				m.groupDoubts["sb"].hosts[key] = true
			},
			ended: endHostKeptByReceipt},
		{name: "shared group with another sandbox", assigned: map[string]string{"sb": "shared", "other": "shared"},
			group: "shared", kept: true,
			during: func(m *Manager) { closeGroup(m, "shared", "task_service_lost") }},
		{name: "shared group, the last sandbox", assigned: map[string]string{"sb": "shared"}, group: "shared",
			during: func(m *Manager) { closeGroup(m, "shared", "task_service_lost") }},
		{name: "group of an app's module, closed during the retirement", group: "sb-module", app: true,
			during: func(m *Manager) { closeGroup(m, "sb-module", "task_service_lost") }},
		{name: "group of an app's module, another sandbox's app ran in it too", group: "sb-module", app: true, kept: true,
			during: func(m *Manager) {
				m.noteSandboxGroupLocked("other", "sb-module")
				closeGroup(m, "sb-module", "task_service_lost")
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := fenceTestManager()
			m.deps.Sandboxes = noRetiredFronts{}
			m.deps.Hosts = emptiedPool{pumps: &hostpool.EventPumps{}}
			for sandbox, group := range test.assigned {
				m.assignGroup(sandbox, group)
			}
			group := test.group
			if test.app {
				m.noteSandboxGroupLocked("sb", group)
			}
			m.observeSandboxLocked("sb", group)
			if _, shared := test.assigned["other"]; shared {
				m.observeSandboxLocked("other", group)
			}
			m.observeSandboxLocked("bystander", "bystander")
			m.sandboxLifetimes["sb"] = &sandboxLifetime{row: sandboxRow{SandboxID: "sb", Incarnation: 1, Retiring: true}}
			m.sandboxHighWater = 1
			row := sandboxRetirement{SandboxID: "sb", Incarnation: 1, Phase: sandboxRetirementCleanup}
			m.sandboxRetirements["sb"] = row
			if test.during != nil {
				test.during(m)
			}
			m.dropRetiredSandboxMemoryLocked("sb")
			row.Phase = sandboxRetirementForgetting
			m.sandboxRetirements["sb"] = row
			if err := m.finishSandboxRetirementWithPrune(context.Background(), row, true); err != nil {
				t.Fatal(err)
			}

			closed, known := m.groupClosed[group]
			if known != test.kept || closed != test.closed {
				t.Fatalf("after the retirement: known = %v, closed = %v, want %v, %v", known, closed, test.kept, test.closed)
			}
			if test.ended != nil {
				test.ended(t, m, group)
			}
			if !test.kept || test.ended != nil {
				for table, present := range map[string]bool{
					"groupClosed":        hasKey(m.groupClosed, group),
					"groupBlockedLogged": hasKey(m.groupBlockedLogged, group),
					"diagFenced":         hasKey(m.diagFenced, group),
					"groupDoubts":        hasKey(m.groupDoubts, group),
				} {
					if present {
						t.Errorf("%s still holds the group", table)
					}
				}
			}
			if hasKey(m.sandboxGroups, "sb") {
				t.Error("the groups the sandbox's apps ran in are still noted")
			}
			if !hasKey(m.groupClosed, "bystander") {
				t.Error("another sandbox's group was forgotten")
			}
			if !test.kept {
				// The same name comes again as a new, open group.
				m.observeSandboxLocked("sb", group)
				if closed, known := m.groupClosed[group]; !known || closed {
					t.Errorf("seen again: known = %v, closed = %v, want an open group", known, closed)
				}
			}
		})
	}
}

func hasKey[V any](table map[string]V, key string) bool {
	_, ok := table[key]
	return ok
}
