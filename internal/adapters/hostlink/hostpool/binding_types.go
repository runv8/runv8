package hostpool

import "github.com/runv8/runv8/internal/adapters/linux/process/supervisor"

// ReadyBindingStatus describes whether a READY host was observed for the
// exact caller-supplied identity and sharing group. Unknown is fail-closed.
type ReadyBindingStatus uint8

const (
	ReadyBindingUnknown ReadyBindingStatus = iota
	ReadyBindingExactReadyLive
	ReadyBindingMismatch
)

// ReadyBindingCheck is a read-only snapshot. Identity is the exact
// observed READY identity when Status is ReadyBindingExactReadyLive.
type ReadyBindingCheck struct {
	Status   ReadyBindingStatus
	Identity supervisor.ProcessIdentity
}
