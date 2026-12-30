// Package criruntime holds what differs between the container runtimes that run
// runv8, containerd and CRI-O: how their bundles name the Pod, and how they
// learn that a container ended.
package criruntime

import (
	"context"
	"errors"
	"fmt"
)

// ErrInvalidAnnotations is a bundle whose annotations do not tell its runtime,
// container type and sandbox ID.
var ErrInvalidAnnotations = errors.New("invalid container runtime annotations")

// Runtime is the container runtime that wrote a bundle.
type Runtime interface {
	// Name is what the runtime is recorded as with its tasks.
	Name() string
	// Pod and Limits read what the annotations say of the Pod, from the keys of
	// this runtime only: CRI-O copies a Pod's own annotations into the bundle,
	// so those of the other runtime may be the Pod's.
	Pod(annotations map[string]string) Pod
	// Limits is meaningful for a sandbox's bundle only.
	Limits(annotations map[string]string) Limits
}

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

// Known reports whether name is the Name of a runtime.
func Known(name string) bool {
	return name == containerd{}.Name() || name == crio{}.Name()
}

// UnendedExitStatus is the ExitStatus that State answers, while a task has no
// confirmed exit, for a task recorded with name. CRI-O keeps the last value it
// was answered when it loses the task service, so there it is a failure: with
// 0, a container lost while it ran would be reported as completed.
func UnendedExitStatus(name string) uint32 {
	if name == (crio{}).Name() {
		return 255
	}
	return 0
}

// Identify returns the runtime that wrote a bundle with these annotations, with
// the container type and sandbox ID they name. A runtime is told only when both
// of its annotations are present; a partial pair, or neither, is refused, and
// two complete pairs must agree on both values: the bundle is then CRI-O's,
// which copies a Pod's own annotations, containerd's keys among them.
func Identify(annotations map[string]string) (Runtime, string, string, error) {
	crioType, hasCRIOType := annotations[crioContainerType]
	crioSandbox, hasCRIOSandbox := annotations[crioSandboxID]
	ctrType, hasCtrType := annotations[containerdContainerType]
	ctrSandbox, hasCtrSandbox := annotations[containerdSandboxID]
	if hasCRIOType != hasCRIOSandbox {
		return nil, "", "", fmt.Errorf("%w: partial CRI-O annotation family", ErrInvalidAnnotations)
	}
	if hasCtrType != hasCtrSandbox {
		return nil, "", "", fmt.Errorf("%w: partial containerd annotation family", ErrInvalidAnnotations)
	}
	switch {
	case hasCRIOType && hasCtrType:
		if crioType != ctrType || crioSandbox != ctrSandbox {
			return nil, "", "", fmt.Errorf("%w: the CRI-O and containerd annotation families disagree", ErrInvalidAnnotations)
		}
		return crio{}, crioType, crioSandbox, nil
	case hasCRIOType:
		return crio{}, crioType, crioSandbox, nil
	case hasCtrType:
		return containerd{}, ctrType, ctrSandbox, nil
	}
	return nil, "", "", fmt.Errorf("%w: missing the container type and sandbox ID annotations", ErrInvalidAnnotations)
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
	// already told included, or 1 when none could be counted; and with a
	// RepeatedExit.
	Run(ctx context.Context, warn func(err error, count int))
}
