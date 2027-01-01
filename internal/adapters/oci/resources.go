package bundle

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"regexp"
	"strings"

	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/runv8/runv8/internal/workload/domain"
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
type DedicatedLimits domain.DedicatedLimits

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
	constraints, field := domain.ValidateResources(workloadResources(resources), appNoSwap, limits != nil)
	if limits != nil {
		*limits = DedicatedLimits(constraints)
	}
	if field != "" {
		return resourceRefusal(prefix + "." + field)
	}
	return nil
}

func workloadResources(resources specs.LinuxResources) domain.Resources {
	input := domain.Resources{Unified: resources.Unified}
	if memory := resources.Memory; memory != nil {
		input.Memory = &domain.MemoryResources{
			Limit: memory.Limit, Reservation: memory.Reservation, Swap: memory.Swap,
			Kernel: memory.Kernel, KernelTCP: memory.KernelTCP, DisableOOMKiller: memory.DisableOOMKiller,
		}
	}
	if cpu := resources.CPU; cpu != nil {
		input.CPU = &domain.CPUResources{
			Quota: cpu.Quota, Burst: cpu.Burst, Period: cpu.Period, Idle: cpu.Idle,
			RealtimeRuntime: cpu.RealtimeRuntime, RealtimePeriod: cpu.RealtimePeriod,
			Cpus: cpu.Cpus, Mems: cpu.Mems,
		}
	}
	if block := resources.BlockIO; block != nil {
		input.BlockIO = &domain.BlockIOResources{
			ThrottleReadBpsDevice:   len(block.ThrottleReadBpsDevice),
			ThrottleWriteBpsDevice:  len(block.ThrottleWriteBpsDevice),
			ThrottleReadIOPSDevice:  len(block.ThrottleReadIOPSDevice),
			ThrottleWriteIOPSDevice: len(block.ThrottleWriteIOPSDevice),
		}
	}
	if network := resources.Network; network != nil {
		input.Network = &domain.NetworkResources{
			HasClassID: network.ClassID != nil, HasPriorities: len(network.Priorities) != 0,
		}
	}
	return input
}

func resourceRefusal(field string) error {
	return RefuseField(field)
}
