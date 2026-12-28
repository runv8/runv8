package taskservice

import (
	"strings"
	"testing"

	"github.com/runv8/runv8/internal/diag"
)

// A frame that could not be read names no method: the record leaves the field
// out instead of writing it as invalid.
func TestUnreadCallRecordOmitsTheMethod(t *testing.T) {
	o := &taskCallObservation{service: &Service{sandboxID: "sandbox"}}
	r := o.record(taskCallPending{seq: 1}, "received")
	line := string(diag.Encode(diag.Header{}, &r, diag.Dropped{}))
	if strings.Contains(line, `"method"`) || strings.Contains(line, "invalid") {
		t.Fatalf("record of an unread frame: %s", line)
	}
	named := o.record(taskCallPending{seq: 2, method: "Kill"}, "received")
	if line := string(diag.Encode(diag.Header{}, &named, diag.Dropped{})); !strings.Contains(line, `"method":"Kill"`) {
		t.Fatalf("record of a named call: %s", line)
	}
}
