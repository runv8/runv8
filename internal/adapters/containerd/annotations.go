// Package containerd translates the bundle and exit conventions of containerd.
package containerd

import (
	"strconv"

	"github.com/runv8/runv8/internal/adapters/task/criruntime/contract"
)

// The annotations containerd's CRI writes. The last four are written for a
// sandbox from kubelet's sandbox resources: the sum of the containers' limits,
// or the Pod's own, and the CPU shares from the requests. Each is written, as
// "0" when nothing is declared.
const (
	containerType    = "io.kubernetes.cri.container-type"
	sandboxID        = "io.kubernetes.cri.sandbox-id"
	sandboxNamespace = "io.kubernetes.cri.sandbox-namespace"
	sandboxMemory    = "io.kubernetes.cri.sandbox-memory"
	sandboxCPUQuota  = "io.kubernetes.cri.sandbox-cpu-quota"
	sandboxCPUPeriod = "io.kubernetes.cri.sandbox-cpu-period"
	sandboxCPUShares = "io.kubernetes.cri.sandbox-cpu-shares"
)

// Identity reads containerd's annotations for container type and sandbox ID.
func Identity(annotations map[string]string) (kind string, hasKind bool, sandbox string, hasSandbox bool) {
	kind, hasKind = annotations[containerType]
	sandbox, hasSandbox = annotations[sandboxID]
	return
}

// DefaultSysctl reports whether key with value is a sysctl that containerd's
// CRI, with its default settings (enable_unprivileged_ports and
// enable_unprivileged_icmp), writes into a sandbox with its own network
// namespace. They concern the Pod's network namespace, which the CRI owns, so
// runv8 accepts them, from any runtime, without applying them.
func DefaultSysctl(key, value string) bool {
	switch key {
	case "net.ipv4.ip_unprivileged_port_start":
		return value == "0"
	case "net.ipv4.ping_group_range":
		return value == "0 2147483647"
	}
	return false
}

// Runtime reads a bundle written by containerd.
type Runtime struct{}

func (Runtime) Name() string { return "containerd" }

func (Runtime) Pod(annotations map[string]string) contract.Pod {
	return contract.Pod{Namespace: annotations[sandboxNamespace]}
}

// Limits reads containerd's four annotations. Each must be present and a
// non-negative decimal integer; the shares are read only to know that the
// runtime wrote the set, since they come from requests, not limits.
func (Runtime) Limits(annotations map[string]string) contract.Limits {
	var limits contract.Limits
	var shares int64
	for _, entry := range []struct {
		name  string
		value *int64
	}{
		{sandboxMemory, &limits.MemoryBytes},
		{sandboxCPUQuota, &limits.CPUQuota},
		{sandboxCPUPeriod, &limits.CPUPeriod},
		{sandboxCPUShares, &shares},
	} {
		text, present := annotations[entry.name]
		if !present {
			return contract.Limits{Unknown: entry.name, Cause: "absent"}
		}
		value, err := strconv.ParseInt(text, 10, 64)
		if err != nil || value < 0 {
			return contract.Limits{Unknown: entry.name, Cause: "unparsable"}
		}
		*entry.value = value
	}
	return limits
}
