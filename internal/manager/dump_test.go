package manager

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/hostproto"
)

// Dump converts its copies after it has released m.mu, so a copy must share no
// memory with the Manager's records. What the records of an app task, a
// tombstone, a Host's exit and an owner point to is written in place after the
// copies are taken, and each copy must still convert to the same JSON.
func TestDumpCopiesShareNothingWithRecords(t *testing.T) {
	key, goneKey := retainedKey("app", 9), retainedKey("gone", 10)
	task := &taskRecord{Key: key, BundleIdentity: &api.BundleIdentity{},
		DestroyAck: &hostproto.DestroyAck{Key: key}, Exit: &Exit{LogSeq: new(uint64)},
		InvokeCorrelations: []invokeCorrelation{{Sequence: 1}}}
	gone := tombstoneRow{Key: goneKey, BundleIdentity: &api.BundleIdentity{},
		DestroyAck: &hostproto.DestroyAck{Key: goneKey}, Exit: &Exit{LogSeq: new(uint64)}}
	exit := hostExitRow{Tasks: []hostproto.TaskKey{key}}
	owner := &ownerRow{}
	m := &Manager{
		tasks:      map[hostproto.TaskKey]*taskRecord{key: task},
		tombstones: map[hostproto.TaskKey]tombstoneRow{goneKey: gone},
		hostExits:  map[string]hostExitRow{"spawn": exit},
		ownerRows:  map[string]*ownerRow{"app-owner": owner},
	}

	values, _ := m.dumpValues(nil)
	convert := func(copied dumpValue) []byte {
		data, err := json.Marshal(copied.value)
		if err != nil {
			t.Fatalf("%s: %v", copied.name, err)
		}
		return data
	}
	before, kinds := make([][]byte, len(values)), make(map[string]bool)
	for i, copied := range values {
		before[i] = convert(copied)
		kind, _, _ := strings.Cut(copied.name, ".")
		kinds[kind] = true
	}
	for _, kind := range []string{managerTaskKind, managerTombstoneKind, managerHostExitKind, managerOwnerKind} {
		if !kinds[kind] {
			t.Fatalf("no %s record is copied", kind)
		}
	}

	task.Exit.Code++
	*task.Exit.LogSeq++
	task.DestroyAck.LogSeq++
	task.BundleIdentity.Config.Inode++
	task.InvokeCorrelations[0].Sequence++
	gone.Exit.Code++
	*gone.Exit.LogSeq++
	gone.DestroyAck.LogSeq++
	gone.BundleIdentity.Config.Inode++
	exit.Tasks[0].Generation.CreateSequence++
	owner.LastCreateSequence++

	for i, copied := range values {
		if after := convert(copied); !bytes.Equal(after, before[i]) {
			t.Errorf("%s changed with the Manager's records: %s, was %s", copied.name, after, before[i])
		}
	}
}
