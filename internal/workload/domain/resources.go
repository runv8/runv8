package domain

import "math"

// DedicatedLimits records the finite OCI limits a dedicated cgroup must enforce.
// Nil fields mean the corresponding OCI limit was not specified.
type DedicatedLimits struct {
	MemoryBytes     *int64
	SwapBytes       *int64
	CPUQuotaMicros  *int64
	CPUPeriodMicros *uint64
}

// Resources contains the constraints that affect a workload's admission.
type Resources struct {
	Memory  *MemoryResources
	CPU     *CPUResources
	BlockIO *BlockIOResources
	Network *NetworkResources
	Unified map[string]string
}

type MemoryResources struct {
	Limit, Reservation, Swap, Kernel, KernelTCP *int64
	DisableOOMKiller                            *bool
}

type CPUResources struct {
	Quota, RealtimeRuntime, Idle  *int64
	Burst, Period, RealtimePeriod *uint64
	Cpus, Mems                    string
}

type BlockIOResources struct {
	ThrottleReadBpsDevice, ThrottleWriteBpsDevice   int
	ThrottleReadIOPSDevice, ThrottleWriteIOPSDevice int
}

type NetworkResources struct {
	HasClassID, HasPriorities bool
}

// ValidateResources returns the first refused field, relative to the resource object.
// Dedicated workloads also receive the finite constraints to enforce.
func ValidateResources(resources Resources, appNoSwap bool, dedicated bool) (DedicatedLimits, string) {
	var limits DedicatedLimits
	if memory := resources.Memory; memory != nil {
		if dedicated {
			if memory.Limit != nil && (*memory.Limit <= 0 || *memory.Limit >= math.MaxInt64-4095) {
				return limits, "memory.limit"
			}
			if memory.Swap != nil && (memory.Limit == nil || *memory.Swap != *memory.Limit) {
				return limits, "memory.swap"
			}
			limits.MemoryBytes, limits.SwapBytes = memory.Limit, memory.Swap
		}
		for _, field := range []struct {
			name  string
			value *int64
		}{
			{"limit", memory.Limit}, {"reservation", memory.Reservation}, {"swap", memory.Swap},
			{"kernel", memory.Kernel}, {"kernelTCP", memory.KernelTCP},
		} {
			if dedicated && (field.name == "limit" || field.name == "swap") {
				continue
			}
			if field.value != nil && *field.value != 0 && *field.value != -1 {
				return limits, "memory." + field.name
			}
		}
		if memory.DisableOOMKiller != nil && *memory.DisableOOMKiller {
			return limits, "memory.disableOOMKiller"
		}
	}
	if cpu := resources.CPU; cpu != nil {
		if dedicated {
			if cpu.Quota != nil && (*cpu.Quota < 1000 || uint64(*cpu.Quota) > math.MaxUint64/1000 || cpu.Period == nil || *cpu.Period < 1000 || *cpu.Period > 1000000) {
				return limits, "cpu.quota"
			}
			if cpu.Quota == nil && cpu.Period != nil && (*cpu.Period < 1000 || *cpu.Period > 1000000) {
				return limits, "cpu.period"
			}
			limits.CPUQuotaMicros, limits.CPUPeriodMicros = cpu.Quota, cpu.Period
		}
		if !dedicated && cpu.Quota != nil && *cpu.Quota != 0 && *cpu.Quota != -1 {
			return limits, "cpu.quota"
		}
		if cpu.Burst != nil && *cpu.Burst != 0 {
			return limits, "cpu.burst"
		}
		if cpu.RealtimeRuntime != nil && *cpu.RealtimeRuntime != 0 {
			return limits, "cpu.realtimeRuntime"
		}
		if cpu.RealtimePeriod != nil && *cpu.RealtimePeriod != 0 {
			return limits, "cpu.realtimePeriod"
		}
		if cpu.Idle != nil && *cpu.Idle != 0 {
			return limits, "cpu.idle"
		}
		if cpu.Cpus != "" {
			return limits, "cpu.cpus"
		}
		if cpu.Mems != "" {
			return limits, "cpu.mems"
		}
	}
	if block := resources.BlockIO; block != nil {
		for _, field := range []struct {
			name  string
			count int
		}{
			{"throttleReadBpsDevice", block.ThrottleReadBpsDevice},
			{"throttleWriteBpsDevice", block.ThrottleWriteBpsDevice},
			{"throttleReadIOPSDevice", block.ThrottleReadIOPSDevice},
			{"throttleWriteIOPSDevice", block.ThrottleWriteIOPSDevice},
		} {
			if field.count != 0 {
				return limits, "blockIO." + field.name
			}
		}
	}
	if network := resources.Network; network != nil {
		if network.HasClassID {
			return limits, "network.classID"
		}
		if network.HasPriorities {
			return limits, "network.priorities"
		}
	}
	if len(resources.Unified) != 0 {
		// Only app bootstrap/Create may recognize the pinned kubelet default.
		// Execution still requires the trusted Manager/Supervisor's managed-
		// Host NoSwap enforcement. Public Update and sandbox OCI stay strict.
		if !appNoSwap || !kubeletUnified(resources.Unified) {
			return limits, "unified"
		}
	}
	return limits, ""
}

// kubeletUnified reports whether values are what kubelet gives a container by
// default: the whole container ends when it runs out of memory, it gets no swap
// and, from Kubernetes 1.37 on, memory.min and memory.low of 0. The zeros ask
// for no protection of the container's own. Any other value would, and nothing
// here gives one container that.
func kubeletUnified(values map[string]string) bool {
	if values["memory.oom.group"] != "1" || values["memory.swap.max"] != "0" {
		return false
	}
	for name, value := range values {
		switch name {
		case "memory.oom.group", "memory.swap.max":
		case "memory.min", "memory.low":
			if value != "0" {
				return false
			}
		default:
			return false
		}
	}
	return true
}
