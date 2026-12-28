package manager

import (
	"strings"
	"testing"
)

// The first cause that poisons the Manager is recorded, with what was wrong and
// where it was found; later ones write nothing.
func TestAdmissionClosedIsRecordedOnce(t *testing.T) {
	m, lines := diagLinesManager(t)
	m.mu.Lock()
	err := m.putTombstoneLocked(tombstoneRow{})
	m.poisonLocked("finalize_failed", "finalized", ErrCorrupt)
	// Marks the end of what the calls above wrote.
	m.fenceGroupLocked("group", "host_lost", closeScopeSandbox, groupDoubtSubject{sandbox: "last"})
	poisoned := m.poisoned
	m.mu.Unlock()
	if err != ErrCorrupt || !poisoned {
		t.Fatalf("an invalid tombstone: %v, poisoned %v", err, poisoned)
	}
	line := lines.next(t)
	for _, want := range []string{`"level":"ERROR"`, `"event":"manager.admission_closed"`, `"result":"refused"`,
		`"reason":"record_corrupt"`, `"scope":"process"`, `"next":"operator"`, `"stage":"write"`, `"class":"corrupt"`} {
		if !strings.Contains(line, want) {
			t.Errorf("record %s, want %s", line, want)
		}
	}
	if line := lines.next(t); !strings.Contains(line, `"event":"group.fence_set"`) {
		t.Fatalf("a second record: %s", line)
	}
}
