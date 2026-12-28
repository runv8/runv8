package manager

import (
	"context"
	"errors"
	"testing"

	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/supervisor"
)

var errQuiesceReached = errors.New("quiesce reached")

// noGroupHost is a Host pool with no published entry for any group.
type noGroupHost struct{ HostPool }

func (noGroupHost) GroupIncarnation(string) (supervisor.ProcessIdentity, string, hostpool.Backend, bool) {
	return supervisor.ProcessIdentity{}, "", nil, false
}

// retirementsThatStop ends a retirement at its first step outside m.mu.
type retirementsThatStop struct{ retirementServer }

func (retirementsThatStop) quiesceSandboxIPC(context.Context, string) error {
	return errQuiesceReached
}

// The retirement worker sees a working Manager and then calls
// retireFinalSandbox, which takes m.mu again: a Manager that broke in between
// marks nothing and records nothing.
func TestBrokenManagerBeginsNoRetirement(t *testing.T) {
	for _, test := range []struct {
		name     string
		poisoned bool
		want     error
	}{
		{"working", false, errQuiesceReached},
		{"broken", true, ErrFailedPrecondition},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := retainedTestManager()
			m.deps = Dependencies{Hosts: noGroupHost{}}
			key := retainedKey("sb", 1)
			lifetime := &sandboxLifetime{row: sandboxRow{SandboxID: "sb", Incarnation: 1, AnnotationFamily: "containerd"}}
			m.sandboxLifetimes["sb"] = lifetime
			task := &taskRecord{Key: key, SandboxID: "sb", SandboxIncarnation: 1, Kind: TaskInfra, Finalized: true}
			m.markTerminalLocked(task, 0, "ended")
			m.tasks[key] = task
			m.deleteRequests[key] = deleteRequestRow{SandboxID: "sb", SandboxIncarnation: 1, Key: key}
			m.poisoned = test.poisoned

			err := m.retireFinalSandbox(context.Background(), "sb", lifetime, retirementsThatStop{})

			if !errors.Is(err, test.want) {
				t.Fatalf("retireFinalSandbox = %v, want %v", err, test.want)
			}
			_, recorded := m.sandboxRetirements["sb"]
			if lifetime.row.Retiring == test.poisoned || recorded == test.poisoned {
				t.Fatalf("poisoned=%v: retiring=%v recorded=%v", test.poisoned, lifetime.row.Retiring, recorded)
			}
		})
	}
}
