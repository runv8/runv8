package criruntime

import (
	"context"
	"strconv"
)

// The annotations containerd's CRI writes. The last four are written for a
// sandbox from kubelet's sandbox resources: the sum of the containers' limits,
// or the Pod's own, and the CPU shares from the requests. Each is written, as
// "0" when nothing is declared.
const (
	containerdContainerType    = "io.kubernetes.cri.container-type"
	containerdSandboxID        = "io.kubernetes.cri.sandbox-id"
	containerdSandboxNamespace = "io.kubernetes.cri.sandbox-namespace"
	containerdSandboxMemory    = "io.kubernetes.cri.sandbox-memory"
	containerdSandboxCPUQuota  = "io.kubernetes.cri.sandbox-cpu-quota"
	containerdSandboxCPUPeriod = "io.kubernetes.cri.sandbox-cpu-period"
	containerdSandboxCPUShares = "io.kubernetes.cri.sandbox-cpu-shares"
)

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

type containerd struct{}

func (containerd) Name() string { return "containerd" }

func (containerd) Pod(annotations map[string]string) Pod {
	return Pod{Namespace: annotations[containerdSandboxNamespace]}
}

// Limits reads containerd's four annotations. Each must be present and a
// non-negative decimal integer; the shares are read only to know that the
// runtime wrote the set, since they come from requests, not limits.
func (containerd) Limits(annotations map[string]string) Limits {
	var limits Limits
	var shares int64
	for _, entry := range []struct {
		name  string
		value *int64
	}{
		{containerdSandboxMemory, &limits.MemoryBytes},
		{containerdSandboxCPUQuota, &limits.CPUQuota},
		{containerdSandboxCPUPeriod, &limits.CPUPeriod},
		{containerdSandboxCPUShares, &shares},
	} {
		text, present := annotations[entry.name]
		if !present {
			return Limits{Unknown: entry.name, Cause: "absent"}
		}
		value, err := strconv.ParseInt(text, 10, 64)
		if err != nil || value < 0 {
			return Limits{Unknown: entry.name, Cause: "unparsable"}
		}
		*entry.value = value
	}
	return limits
}

// NoExitNotices is the ExitNotices of a runtime that learns of every end by its
// own Wait, as containerd does.
type NoExitNotices struct{}

func (NoExitNotices) Prepare(Container) error               { return nil }
func (NoExitNotices) Ended(Container)                       {}
func (NoExitNotices) TellNow(Container) error               { return nil }
func (NoExitNotices) Forget(Container) error                { return nil }
func (NoExitNotices) Run(context.Context, func(error, int)) {}
