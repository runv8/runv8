//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// A spawn's lifecycle lock is kept only while a call holds or waits for it.
func TestLifecycleLocksAreForgotten(t *testing.T) {
	s := &Supervisor{state: &supervisorState{records: make(map[string]ProcessRecord)}}
	identity := ProcessIdentity{
		SpawnID: strings.Repeat("a", spawnIDLength), Role: RoleHost, SubjectID: "host",
		PID: 1, StartTimeTicks: 1, ManagerBootID: "boot", CgroupPath: "spawn", CgroupInode: 1,
	}
	kept := func() int { return reflect.ValueOf(&s.state.locks).Elem().FieldByName("named").Len() }

	if err := s.ForgetRetired(context.Background(), identity); err != nil {
		t.Fatal(err)
	}
	if err := s.CheckLive(context.Background(), identity); !errors.Is(err, ErrUnknownProcess) {
		t.Fatalf("CheckLive: %v", err)
	}
	if kept() != 0 {
		t.Fatalf("%d locks kept", kept())
	}

	// The admission check gives up with its context while another call holds
	// the spawn, and leaves that call's lock where it is.
	unlock := s.state.locks.Lock(identity.SpawnID)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.CheckHostNoSwap(cancelled, identity); !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckHostNoSwap: %v", err)
	}
	if kept() != 1 {
		t.Fatalf("%d locks kept while one is held", kept())
	}
	unlock()
	if kept() != 0 {
		t.Fatalf("%d locks kept", kept())
	}
}
