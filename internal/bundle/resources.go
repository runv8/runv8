package bundle

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"regexp"
	"strings"

	specs "github.com/opencontainers/runtime-spec/specs-go"
)

var arrayIndex = regexp.MustCompile(`\.[0-9]+\b`)

// typeErrorField is the field that the path of a JSON type error names: without
// the indexes of arrays, and without the keys of the two maps, which are the
// caller's data and may hold anything.
func typeErrorField(path string) string {
	field, rest, _ := strings.Cut(path, ".")
	switch field {
	case "unified":
		return field
	case "rdma":
		for _, limit := range []string{".hcaHandles", ".hcaObjects"} {
			if strings.HasSuffix(rest, limit) {
				return field + limit
			}
		}
		return field
	}
	return arrayIndex.ReplaceAllString(path, "")
}

// ValidateResources applies the shared-Host resource contract to OCI resources.
// It validates a request; it never changes a cgroup or a running task.
func ValidateResources(data []byte) error {
	return validateResources(data, "linux.resources", false)
}

func validateResources(data []byte, prefix string, appNoSwap bool) error {
	return validateResourcesPolicy(data, prefix, appNoSwap, nil)
}

// DedicatedLimits records the finite OCI limits a dedicated cgroup must enforce.
// Nil fields mean the corresponding OCI limit was not specified.
type DedicatedLimits struct {
	MemoryBytes     *int64
	SwapBytes       *int64
	CPUQuotaMicros  *int64
	CPUPeriodMicros *uint64
}

func validateResourcesPolicy(data []byte, prefix string, appNoSwap bool, limits *DedicatedLimits) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return nil
	}
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return resourceRefusal(prefix)
	}
	if err := validateKnownFields(data, prefix, reflect.TypeOf(specs.LinuxResources{})); err != nil {
		return err
	}
	var resources specs.LinuxResources
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&resources); err != nil {
		var typeError *json.UnmarshalTypeError
		if errors.As(err, &typeError) && typeError.Field != "" {
			return resourceRefusal(prefix + "." + typeErrorField(typeError.Field))
		}
		return resourceRefusal(prefix)
	}
	if err := requireJSONEOF(decoder); err != nil {
		return resourceRefusal(prefix)
	}
	if memory := resources.Memory; memory != nil {
		if limits != nil {
			if memory.Limit != nil && (*memory.Limit <= 0 || *memory.Limit >= math.MaxInt64-4095) {
				return resourceRefusal(prefix + ".memory.limit")
			}
			if memory.Swap != nil && (memory.Limit == nil || *memory.Swap != *memory.Limit) {
				return resourceRefusal(prefix + ".memory.swap")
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
			if limits != nil && (field.name == "limit" || field.name == "swap") {
				continue
			}
			if field.value != nil && *field.value != 0 && *field.value != -1 {
				return resourceRefusal(prefix + ".memory." + field.name)
			}
		}
		if memory.DisableOOMKiller != nil && *memory.DisableOOMKiller {
			return resourceRefusal(prefix + ".memory.disableOOMKiller")
		}
	}
	if cpu := resources.CPU; cpu != nil {
		if limits != nil {
			if cpu.Quota != nil && (*cpu.Quota < 1000 || uint64(*cpu.Quota) > math.MaxUint64/1000 || cpu.Period == nil || *cpu.Period < 1000 || *cpu.Period > 1000000) {
				return resourceRefusal(prefix + ".cpu.quota")
			}
			if cpu.Quota == nil && cpu.Period != nil && (*cpu.Period < 1000 || *cpu.Period > 1000000) {
				return resourceRefusal(prefix + ".cpu.period")
			}
			limits.CPUQuotaMicros, limits.CPUPeriodMicros = cpu.Quota, cpu.Period
		}
		if limits == nil && cpu.Quota != nil && *cpu.Quota != 0 && *cpu.Quota != -1 {
			return resourceRefusal(prefix + ".cpu.quota")
		}
		if cpu.Burst != nil && *cpu.Burst != 0 {
			return resourceRefusal(prefix + ".cpu.burst")
		}
		if cpu.RealtimeRuntime != nil && *cpu.RealtimeRuntime != 0 {
			return resourceRefusal(prefix + ".cpu.realtimeRuntime")
		}
		if cpu.RealtimePeriod != nil && *cpu.RealtimePeriod != 0 {
			return resourceRefusal(prefix + ".cpu.realtimePeriod")
		}
		if cpu.Idle != nil && *cpu.Idle != 0 {
			return resourceRefusal(prefix + ".cpu.idle")
		}
		if cpu.Cpus != "" {
			return resourceRefusal(prefix + ".cpu.cpus")
		}
		if cpu.Mems != "" {
			return resourceRefusal(prefix + ".cpu.mems")
		}
	}
	if block := resources.BlockIO; block != nil {
		for _, field := range []struct {
			name  string
			count int
		}{
			{"throttleReadBpsDevice", len(block.ThrottleReadBpsDevice)},
			{"throttleWriteBpsDevice", len(block.ThrottleWriteBpsDevice)},
			{"throttleReadIOPSDevice", len(block.ThrottleReadIOPSDevice)},
			{"throttleWriteIOPSDevice", len(block.ThrottleWriteIOPSDevice)},
		} {
			if field.count != 0 {
				return resourceRefusal(prefix + ".blockIO." + field.name)
			}
		}
	}
	if network := resources.Network; network != nil {
		if network.ClassID != nil {
			return resourceRefusal(prefix + ".network.classID")
		}
		if len(network.Priorities) != 0 {
			return resourceRefusal(prefix + ".network.priorities")
		}
	}
	if len(resources.Unified) != 0 {
		// Only app bootstrap/Create may recognize the pinned kubelet default.
		// Execution still requires the trusted Manager/Supervisor's managed-
		// Host NoSwap enforcement. Public Update and sandbox OCI stay strict.
		if !appNoSwap || len(resources.Unified) != 2 || resources.Unified["memory.oom.group"] != "1" || resources.Unified["memory.swap.max"] != "0" {
			return resourceRefusal(prefix + ".unified")
		}
	}
	return nil
}

func resourceRefusal(field string) error {
	return RefuseField(field)
}
