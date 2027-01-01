// Package contract defines the values and exit operations shared by CRI adapters.
package contract

import "context"

// Pod is where a runtime's annotations put a Pod.
type Pod struct {
	Namespace string
	// CgroupParent is "" for a runtime that names none.
	CgroupParent string
}

// Limits are the Pod's declared limits, zero being none, or, when Unknown names
// an annotation, why they cannot be told: Cause is "absent" or "unparsable".
type Limits struct {
	MemoryBytes, CPUQuota, CPUPeriod int64
	Unknown, Cause                   string
}

// Container is one Create of a container: its ID, which has no "@", and what
// tells this Create from any other of that ID.
type Container struct {
	ID, Owner string
	Sequence  uint64
}

// ExitNotices tells a container runtime of the ends of containers that no Wait
// of its own tells it of.
type ExitNotices interface {
	// Prepare is called before anything else can see a Create; a failure
	// refuses it.
	Prepare(c Container) error
	// Ended is called once the published Create's container has a confirmed
	// exit. It does not wait for a file operation: its caller holds a lock.
	Ended(Container)
	// TellNow tells of an ended container before it returns, when that is still
	// to be done. A failure leaves it for Run.
	TellNow(Container) error
	// Forget, when it succeeds, makes sure that nothing is told of the Create
	// from its return on. It is for a Create the container runtime was not
	// answered success.
	Forget(Container) error
	// Run does the telling until ctx ends. It calls warn when telling begins to
	// fail, with the number of files it fails for, the second file of a container
	// already told included, or 1 when none could be counted. It also reports
	// repeated exits.
	Run(ctx context.Context, warn func(err error, count int))
}
