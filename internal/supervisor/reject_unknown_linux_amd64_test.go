//go:build linux && amd64

package supervisor

import (
	"os"
	"path/filepath"
	"testing"
)

// The scan reads only cgroup.events below the root, so ordinary directories
// stand for the cgroups.
func TestRejectUnknownPopulatedLeavesOutEmptyingCgroups(t *testing.T) {
	subtree := t.TempDir()
	populate := func(name, populated string) {
		t.Helper()
		if err := os.Mkdir(filepath.Join(subtree, name), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(subtree, name, "cgroup.events"), []byte("populated "+populated+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	populate("spawn-emptying", "1")
	populate("spawn-empty", "0")
	root, err := os.Open(subtree)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	processes := &Supervisor{state: &supervisorState{root: root, cfg: Config{
		CgroupSubtree: subtree, EmptyingCgroups: []string{"spawn-emptying", "spawn-already-removed"},
	}}}
	if err := processes.rejectPopulatedChildren(); err != nil {
		t.Fatalf("an emptying cgroup was rejected: %v", err)
	}
	populate("spawn-unknown", "1")
	if err := processes.rejectPopulatedChildren(); err == nil {
		t.Fatal("an unknown populated cgroup was accepted")
	}
}
