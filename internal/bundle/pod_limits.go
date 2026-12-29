package bundle

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

// The sandbox annotations containerd's CRI writes from kubelet's sandbox
// resources: the sum of the containers' limits, or the Pod's own, and the CPU
// shares from the requests. Each is written, as "0" when nothing is declared.
const (
	AnnotationSandboxMemory    = "io.kubernetes.cri.sandbox-memory"
	AnnotationSandboxCPUQuota  = "io.kubernetes.cri.sandbox-cpu-quota"
	AnnotationSandboxCPUPeriod = "io.kubernetes.cri.sandbox-cpu-period"
	AnnotationSandboxCPUShares = "io.kubernetes.cri.sandbox-cpu-shares"
)

// AnnotationCRIOPodResources is what CRI-O writes instead: the sandbox's
// resources as kubelet sent them, in the JSON of the CRI's
// LinuxContainerResources, which leaves a zero out.
const AnnotationCRIOPodResources = "pod-linux-resources.crio.io"

// ErrPodLimitsUnknown is a sandbox whose annotations do not say whether the
// Pod declares limits. A retry does not change the answer.
var ErrPodLimitsUnknown = errors.New("Pod limits cannot be told from the sandbox")

// PodLimits is what a sandbox bundle says of its Pod's limits.
type PodLimits struct {
	// MemoryBytes is the declared memory limit; CPUQuota per CPUPeriod the
	// declared CPU limit. Zero is none.
	MemoryBytes, CPUQuota, CPUPeriod int64
	// Unknown is the first annotation that is absent or does not parse.
	Unknown *PodLimitsUnknown
}

// PodLimitsDeclared refuses a Pod that declares a memory limit, a CPU limit or
// both: a module runs in a shared Host, outside the Pod's cgroup, which cannot
// honour them.
type PodLimitsDeclared struct {
	MemoryBytes, CPUQuota, CPUPeriod int64
}

func (e PodLimitsDeclared) Error() string {
	switch {
	case e.MemoryBytes > 0 && e.CPUQuota > 0:
		return fmt.Sprintf("Pod declares a memory limit of %d bytes and a CPU limit of %d us per %d us; limits are not supported", e.MemoryBytes, e.CPUQuota, e.CPUPeriod)
	case e.MemoryBytes > 0:
		return fmt.Sprintf("Pod declares a memory limit of %d bytes; limits are not supported", e.MemoryBytes)
	}
	return fmt.Sprintf("Pod declares a CPU limit of %d us per %d us; limits are not supported", e.CPUQuota, e.CPUPeriod)
}

func (e PodLimitsDeclared) Unwrap() error { return ErrUnsupportedProfile }

// PodLimitsUnknown names the annotation that does not tell, and why: "absent"
// or "unparsable".
type PodLimitsUnknown struct {
	Annotation, Cause string
}

func (e PodLimitsUnknown) Error() string {
	return fmt.Sprintf("Pod limits cannot be told: sandbox annotation %s is %s", e.Annotation, e.Cause)
}

func (e PodLimitsUnknown) Unwrap() error { return ErrPodLimitsUnknown }

// Refusal is nil for a Pod that declares no limit, a PodLimitsDeclared for one
// that does and a PodLimitsUnknown when the sandbox does not tell.
func (l PodLimits) Refusal() error {
	if l.Unknown != nil {
		return *l.Unknown
	}
	if l.MemoryBytes > 0 || l.CPUQuota > 0 {
		declared := PodLimitsDeclared{MemoryBytes: l.MemoryBytes}
		if l.CPUQuota > 0 {
			declared.CPUQuota, declared.CPUPeriod = l.CPUQuota, l.CPUPeriod
		}
		return declared
	}
	return nil
}

// The fixed budget of a Host's memory: its own cost, and the heap of one task
// (every task has this heap). The Manager's limits are these values.
const (
	HostCostBytes = 128 << 20
	TaskHeapBytes = 64 << 20
	// DedicatedMemoryFloorBytes is the least memory limit a dedicated Pod can
	// run with: below it the Host and one task do not fit. The launcher and
	// every Manager refuse by this one number.
	DedicatedMemoryFloorBytes = HostCostBytes + TaskHeapBytes
)

// PodLimitsRequired refuses a Pod placed on a dedicated Host that does not
// declare both a memory limit and a CPU limit, or whose memory limit is below
// DedicatedMemoryFloorBytes: the Host runs in the Pod's own cgroup with exactly
// those limits, so a Pod without them (or with too little memory to hold the
// Host and one task) has nothing to give it. The numbers are the ones the Pod
// declared (zero is none).
type PodLimitsRequired struct {
	MemoryBytes, CPUQuota, CPUPeriod int64
}

func (e PodLimitsRequired) Error() string {
	if e.MemoryBytes > 0 && e.CPUQuota > 0 && e.CPUPeriod > 0 {
		return fmt.Sprintf("Pod's memory limit of %d bytes is below the %d bytes a dedicated Host needs", e.MemoryBytes, int64(DedicatedMemoryFloorBytes))
	}
	return fmt.Sprintf("Pod must declare both a memory limit and a CPU limit to run on a dedicated Host (declared: memory %d bytes, CPU %d us per %d us)", e.MemoryBytes, e.CPUQuota, e.CPUPeriod)
}

func (e PodLimitsRequired) Unwrap() error { return ErrUnsupportedProfile }

// RefusalFor is Refusal for a Pod on a shared Host and, for a dedicated Host,
// the opposite rule: a Pod that does not tell its limits is refused as
// unknown, one that declares no memory limit or no CPU limit is refused with
// PodLimitsRequired, and so is one whose memory limit is below
// DedicatedMemoryFloorBytes.
func (l PodLimits) RefusalFor(dedicated bool) error {
	if !dedicated {
		return l.Refusal()
	}
	if l.Unknown != nil {
		return *l.Unknown
	}
	if l.MemoryBytes <= 0 || l.CPUQuota <= 0 || l.CPUPeriod <= 0 || l.MemoryBytes < DedicatedMemoryFloorBytes {
		return PodLimitsRequired{MemoryBytes: l.MemoryBytes, CPUQuota: l.CPUQuota, CPUPeriod: l.CPUPeriod}
	}
	return nil
}

// readCRIOPodLimits reads CRI-O's annotation. It must be present, a JSON object
// and without a negative limit; a limit that is not there is not declared.
func readCRIOPodLimits(annotations map[string]string) PodLimits {
	unknown := func(cause string) PodLimits {
		return PodLimits{Unknown: &PodLimitsUnknown{Annotation: AnnotationCRIOPodResources, Cause: cause}}
	}
	text, present := annotations[AnnotationCRIOPodResources]
	if !present {
		return unknown("absent")
	}
	var resources *struct {
		MemoryBytes int64 `json:"memory_limit_in_bytes"`
		CPUQuota    int64 `json:"cpu_quota"`
		CPUPeriod   int64 `json:"cpu_period"`
	}
	if err := json.Unmarshal([]byte(text), &resources); err != nil || resources == nil ||
		resources.MemoryBytes < 0 || resources.CPUQuota < 0 || resources.CPUPeriod < 0 {
		return unknown("unparsable")
	}
	return PodLimits{MemoryBytes: resources.MemoryBytes, CPUQuota: resources.CPUQuota, CPUPeriod: resources.CPUPeriod}
}

// readContainerdPodLimits reads containerd's four annotations. Each must be
// present and a non-negative decimal integer; the shares are read only to know
// that the runtime wrote the set, since they come from requests, not limits.
func readContainerdPodLimits(annotations map[string]string) PodLimits {
	var limits PodLimits
	var shares int64
	for _, entry := range []struct {
		name  string
		value *int64
	}{
		{AnnotationSandboxMemory, &limits.MemoryBytes},
		{AnnotationSandboxCPUQuota, &limits.CPUQuota},
		{AnnotationSandboxCPUPeriod, &limits.CPUPeriod},
		{AnnotationSandboxCPUShares, &shares},
	} {
		text, present := annotations[entry.name]
		if !present {
			return PodLimits{Unknown: &PodLimitsUnknown{Annotation: entry.name, Cause: "absent"}}
		}
		value, err := strconv.ParseInt(text, 10, 64)
		if err != nil || value < 0 {
			return PodLimits{Unknown: &PodLimitsUnknown{Annotation: entry.name, Cause: "unparsable"}}
		}
		*entry.value = value
	}
	return limits
}
