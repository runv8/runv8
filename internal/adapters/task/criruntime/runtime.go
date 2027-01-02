// Package criruntime identifies the container runtime and provides the common
// entry points for bundle annotations and container exit notices.
package criruntime

import (
	"errors"
	"fmt"

	"github.com/runv8/runv8/internal/adapters/containerd"
	"github.com/runv8/runv8/internal/adapters/crio"
	"github.com/runv8/runv8/internal/adapters/task/criruntime/contract"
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
type Pod = contract.Pod

// Limits are the Pod's declared limits or the reason they cannot be told.
type Limits = contract.Limits

// Known reports whether name is the Name of a runtime.
func Known(name string) bool {
	return name == containerd.Runtime{}.Name() || name == crio.Runtime{}.Name()
}

// UnendedExitStatus is the ExitStatus that State answers, while a task has no
// confirmed exit, for a task recorded with name.
func UnendedExitStatus(name string) uint32 {
	if name == (crio.Runtime{}).Name() {
		return crio.UnendedExitStatus
	}
	return 0
}

// Identify returns the runtime that wrote a bundle with these annotations, with
// the container type and sandbox ID they name. A runtime is told only when both
// of its annotations are present; a partial pair, or neither, is refused, and
// two complete pairs must agree on both values: the bundle is then CRI-O's,
// which copies a Pod's own annotations, containerd's keys among them.
func Identify(annotations map[string]string) (Runtime, string, string, error) {
	crioType, hasCRIOType, crioSandbox, hasCRIOSandbox := crio.Identity(annotations)
	ctrType, hasCtrType, ctrSandbox, hasCtrSandbox := containerd.Identity(annotations)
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
		return crio.Runtime{}, crioType, crioSandbox, nil
	case hasCRIOType:
		return crio.Runtime{}, crioType, crioSandbox, nil
	case hasCtrType:
		return containerd.Runtime{}, ctrType, ctrSandbox, nil
	}
	return nil, "", "", fmt.Errorf("%w: missing the container type and sandbox ID annotations", ErrInvalidAnnotations)
}

// DefaultSysctl reports whether a runtime-owned network sysctl is accepted.
func DefaultSysctl(key, value string) bool {
	return containerd.DefaultSysctl(key, value)
}

// CgroupParentName names the runtime's cgroup parent annotation in a refusal.
const CgroupParentName = crio.CgroupParentName

// StopSignal reads CRI-O's stop signal annotation from any runtime's bundle.
func StopSignal(annotations map[string]string) (string, bool) {
	return crio.StopSignal(annotations)
}
