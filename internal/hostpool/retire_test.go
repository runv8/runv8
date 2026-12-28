package hostpool

import (
	"testing"

	"github.com/runv8/runv8/internal/supervisor"
)

// A start in progress for some group must not keep the end of another Host from
// finishing: it asks whether the pool still names that Host.
func TestHasHostIdentityPassesOverStartsInProgress(t *testing.T) {
	held := supervisor.ProcessIdentity{SpawnID: "held"}
	published := &hostStartup{done: make(chan struct{}), identity: held}
	close(published.done)
	pool := &Pool{groups: map[string]*hostStartup{
		"starting":  {done: make(chan struct{})},
		"published": published,
	}}
	if pool.HasHostIdentity(supervisor.ProcessIdentity{SpawnID: "ended"}) {
		t.Error("a start in progress is taken for a name of an ended Host")
	}
	if !pool.HasHostIdentity(held) {
		t.Error("the entry of a published Host does not name it")
	}
}
