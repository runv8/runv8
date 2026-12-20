package manager

import (
	"slices"
	"testing"

	"github.com/runv8/runv8/internal/supervisor"
)

// GroupHostHeld says the pool holds a Host for every group; the reopen rule
// only reads it for the line that says why a group stays closed.
func (p groupPool) GroupHostHeld(string) bool { return true }

func fenceTestManager() *Manager {
	m := retainedTestManager()
	m.fencingSandboxes = make(map[string]bool)
	m.taskServiceRetirements = make(map[string]*taskServiceRetirementState)
	m.hostStartups = make(map[string]*groupHostStartup)
	m.groupClosed = make(map[string]bool)
	m.diagFenced = make(map[string]string)
	m.groupCreates = make(map[string]int)
	m.deps.Hosts = groupPool{entries: map[string]supervisor.ProcessIdentity{}}
	return m
}

// A Create's group, computed by the Create (an app's module group under
// group_by image), is refused while a sandbox with a task in that group waits
// for the evidence of its lost Task service, however the sandbox's own group
// is named.
func TestGroupFencing(t *testing.T) {
	for _, test := range []struct {
		name      string
		assigned  map[string]string   // sandbox -> its group_by group (none: its own ID)
		noted     map[string][]string // sandbox -> groups of its app tasks
		fencing   []string
		retiring  []string
		group     string
		wantFence bool
	}{
		{"image: the group of the fenced sandbox's app", nil, map[string][]string{"sb": {"img-a"}}, []string{"sb"}, nil, "img-a", true},
		{"image: another module's group", nil, map[string][]string{"sb": {"img-a"}}, []string{"sb"}, nil, "img-b", false},
		{"image: the fenced sandbox's own group", nil, map[string][]string{"sb": {"img-a"}}, []string{"sb"}, nil, "sb", true},
		{"image: one of several groups", nil, map[string][]string{"sb": {"img-a", "img-b"}}, []string{"sb"}, nil, "img-b", true},
		{"image: no app yet, so no group to fence", nil, nil, []string{"sb"}, nil, "img-a", false},
		{"image: the Task service retirement fences as well", nil, map[string][]string{"sb": {"img-a"}}, nil, []string{"sb"}, "img-a", true},
		{"image: nothing is fencing", nil, map[string][]string{"sb": {"img-a"}}, nil, nil, "img-a", false},
		{"image: a sandbox that is not fencing does not fence its groups", nil, map[string][]string{"sb": {"img-a"}, "other": {"img-b"}}, []string{"sb"}, nil, "img-b", false},
		{"node: the shared group", map[string]string{"sb": "node"}, map[string][]string{"sb": {"node"}}, []string{"sb"}, nil, "node", true},
		{"node: another group", map[string]string{"sb": "node"}, map[string][]string{"sb": {"node"}}, []string{"sb"}, nil, "other", false},
		// An old node sandbox (its app in the base group) and a new image sandbox (its infra in
		// the same base group, which is never noted, and its app in a module group).
		{"image after node: fencing the new sandbox fences the shared base group", map[string]string{"old": "node", "new": "node"}, map[string][]string{"old": {"node"}, "new": {"img-a"}}, []string{"new"}, nil, "node", true},
		{"image after node: and its app's module group", map[string]string{"old": "node", "new": "node"}, map[string][]string{"old": {"node"}, "new": {"img-a"}}, []string{"new"}, nil, "img-a", true},
		{"image after node: not a module group nobody noted", map[string]string{"old": "node", "new": "node"}, map[string][]string{"old": {"node"}, "new": {"img-a"}}, []string{"new"}, nil, "img-b", false},
		{"image after node: fencing the old sandbox fences the base group", map[string]string{"old": "node", "new": "node"}, map[string][]string{"old": {"node"}, "new": {"img-a"}}, []string{"old"}, nil, "node", true},
		{"image after node: but not the new sandbox's module group", map[string]string{"old": "node", "new": "node"}, map[string][]string{"old": {"node"}, "new": {"img-a"}}, []string{"old"}, nil, "img-a", false},
		{"pod: the sandbox's own group", nil, map[string][]string{"sb": {"sb"}}, []string{"sb"}, nil, "sb", true},
		{"pod: another sandbox's group", nil, map[string][]string{"sb": {"sb"}, "other": {"other"}}, []string{"sb"}, nil, "other", false},
		{"overlap: the group both noted, one fencing", nil, map[string][]string{"sb": {"img-a", "img-b"}, "other": {"img-b"}}, []string{"sb"}, nil, "img-b", true},
		{"overlap: the group only the sandbox not fencing noted", nil, map[string][]string{"sb": {"img-a"}, "other": {"img-b"}}, []string{"sb"}, nil, "img-b", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := fenceTestManager()
			for sandbox, group := range test.assigned {
				m.assignGroup(sandbox, group)
			}
			for sandbox, groups := range test.noted {
				for _, group := range groups {
					m.noteSandboxGroupLocked(sandbox, group)
				}
			}
			for _, sandbox := range test.fencing {
				m.fencingSandboxes[sandbox] = true
			}
			for _, sandbox := range test.retiring {
				m.taskServiceRetirements[sandbox] = &taskServiceRetirementState{}
			}
			if got := m.groupFencingLocked(test.group); got != test.wantFence {
				t.Fatalf("groupFencingLocked(%q) = %v, want %v", test.group, got, test.wantFence)
			}
			if got, want := m.taskServiceRetirementPendingInGroupLocked(test.group), len(test.retiring) > 0 && test.wantFence; got != want {
				t.Fatalf("taskServiceRetirementPendingInGroupLocked(%q) = %v, want %v", test.group, got, want)
			}
			// The admission check refuses exactly what is fenced, with the
			// fence as the blocker.
			call := &createCall{m: m, group: test.group}
			err := call.groupClosedErrLocked("admission")
			if (err != nil) != test.wantFence {
				t.Fatalf("admission refusal = %v, want refused = %v", err, test.wantFence)
			}
			if test.wantFence {
				if blocker := m.admissionBlockerLocked(test.group, m.deps.Hosts).blocker; blocker != "sandbox_fencing" {
					t.Fatalf("blocker = %q", blocker)
				}
			}
		})
	}
}

// The fence's other effects name the same groups: its begun Host startups are
// abandoned and a failed confirmation closes them, group by group.
func TestSandboxFenceReachesEveryGroup(t *testing.T) {
	m := fenceTestManager()
	for _, group := range []string{"img-a", "img-b", "img-other"} {
		m.hostStartups[group] = &groupHostStartup{abandoned: make(chan struct{})}
	}
	m.noteSandboxGroupLocked("sb", "img-a")
	m.noteSandboxGroupLocked("sb", "img-b")

	m.fenceSandboxLocked("sb")
	for group, want := range map[string]bool{"img-a": true, "img-b": true, "img-other": false} {
		if got := m.hostStartups[group].stopped; got != want {
			t.Fatalf("startup of %s stopped = %v, want %v", group, got, want)
		}
	}
	if !m.fencingSandboxes["sb"] {
		t.Fatal("the sandbox is not fenced")
	}

	// A Create in flight keeps a closed group closed, so the reopen rule leaves
	// what the close recorded.
	for _, group := range []string{"img-a", "img-b", "sb"} {
		m.groupCreates[group] = 1
	}
	m.closeSandboxGroupsLocked("sb", "task_service_lost")
	var closed []string
	for group := range m.diagFenced {
		closed = append(closed, group)
	}
	slices.Sort(closed)
	if !slices.Equal(closed, []string{"img-a", "img-b", "sb"}) {
		t.Fatalf("closed groups = %v", closed)
	}

	m.clearSandboxFenceLocked("sb")
	if m.groupFencingLocked("img-a") {
		t.Fatal("the group is still fenced after the sandbox's fence cleared")
	}
}
