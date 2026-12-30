package criruntime

import "encoding/json"

// The annotations CRI-O writes.
const (
	crioContainerType = "io.kubernetes.cri-o.ContainerType"
	crioSandboxID     = "io.kubernetes.cri-o.SandboxID"
	crioStopSignal    = "io.kubernetes.cri-o.StopSignal"
	crioNamespace     = "io.kubernetes.cri-o.Namespace"
	crioCgroupParent  = "io.kubernetes.cri-o.CgroupParent"
	// crioPodResources is the sandbox's resources as kubelet sent them, in the
	// JSON of the CRI's LinuxContainerResources, which leaves a zero out.
	crioPodResources = "pod-linux-resources.crio.io"
)

// CgroupParentName names, in a refusal, the cgroup parent that a runtime gave
// in Pod.CgroupParent. Only CRI-O gives one.
const CgroupParentName = "CRI-O CgroupParent"

// StopSignal is the stop signal in CRI-O's annotation. It is read whatever
// runtime wrote the bundle.
func StopSignal(annotations map[string]string) (string, bool) {
	signal, present := annotations[crioStopSignal]
	return signal, present
}

type crio struct{}

func (crio) Name() string { return "crio" }

func (crio) Pod(annotations map[string]string) Pod {
	return Pod{Namespace: annotations[crioNamespace], CgroupParent: annotations[crioCgroupParent]}
}

// Limits reads CRI-O's annotation. It must be present, a JSON object and without
// a negative limit; a limit that is not there is not declared.
func (crio) Limits(annotations map[string]string) Limits {
	text, present := annotations[crioPodResources]
	if !present {
		return Limits{Unknown: crioPodResources, Cause: "absent"}
	}
	var resources *struct {
		MemoryBytes int64 `json:"memory_limit_in_bytes"`
		CPUQuota    int64 `json:"cpu_quota"`
		CPUPeriod   int64 `json:"cpu_period"`
	}
	if err := json.Unmarshal([]byte(text), &resources); err != nil || resources == nil ||
		resources.MemoryBytes < 0 || resources.CPUQuota < 0 || resources.CPUPeriod < 0 {
		return Limits{Unknown: crioPodResources, Cause: "unparsable"}
	}
	return Limits{MemoryBytes: resources.MemoryBytes, CPUQuota: resources.CPUQuota, CPUPeriod: resources.CPUPeriod}
}
