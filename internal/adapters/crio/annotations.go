// Package crio translates CRI-O bundles and reports container exits to CRI-O.
package crio

import (
	"encoding/json"

	"github.com/runv8/runv8/internal/adapters/task/criruntime/contract"
)

// The annotations CRI-O writes.
const (
	containerType = "io.kubernetes.cri-o.ContainerType"
	sandboxID     = "io.kubernetes.cri-o.SandboxID"
	stopSignal    = "io.kubernetes.cri-o.StopSignal"
	namespace     = "io.kubernetes.cri-o.Namespace"
	cgroupParent  = "io.kubernetes.cri-o.CgroupParent"
	// podResources is the sandbox's resources as kubelet sent them, in the
	// JSON of the CRI's LinuxContainerResources, which leaves a zero out.
	podResources = "pod-linux-resources.crio.io"
)

// Identity reads CRI-O's annotations for container type and sandbox ID.
func Identity(annotations map[string]string) (kind string, hasKind bool, sandbox string, hasSandbox bool) {
	kind, hasKind = annotations[containerType]
	sandbox, hasSandbox = annotations[sandboxID]
	return
}

// CgroupParentName names, in a refusal, the cgroup parent that a runtime gave
// in Pod.CgroupParent. Only CRI-O gives one.
const CgroupParentName = "CRI-O CgroupParent"

// StopSignal is the stop signal in CRI-O's annotation. It is read whatever
// runtime wrote the bundle.
func StopSignal(annotations map[string]string) (string, bool) {
	signal, present := annotations[stopSignal]
	return signal, present
}

// Runtime reads a bundle written by CRI-O.
type Runtime struct{}

func (Runtime) Name() string { return "crio" }

func (Runtime) Pod(annotations map[string]string) contract.Pod {
	return contract.Pod{Namespace: annotations[namespace], CgroupParent: annotations[cgroupParent]}
}

// Limits reads CRI-O's annotation. It must be present, a JSON object and without
// a negative limit; a limit that is not there is not declared.
func (Runtime) Limits(annotations map[string]string) contract.Limits {
	text, present := annotations[podResources]
	if !present {
		return contract.Limits{Unknown: podResources, Cause: "absent"}
	}
	var resources *struct {
		MemoryBytes int64 `json:"memory_limit_in_bytes"`
		CPUQuota    int64 `json:"cpu_quota"`
		CPUPeriod   int64 `json:"cpu_period"`
	}
	if err := json.Unmarshal([]byte(text), &resources); err != nil || resources == nil ||
		resources.MemoryBytes < 0 || resources.CPUQuota < 0 || resources.CPUPeriod < 0 {
		return contract.Limits{Unknown: podResources, Cause: "unparsable"}
	}
	return contract.Limits{MemoryBytes: resources.MemoryBytes, CPUQuota: resources.CPUQuota, CPUPeriod: resources.CPUPeriod}
}
