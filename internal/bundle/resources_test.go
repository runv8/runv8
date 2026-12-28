package bundle

import "testing"

// A refusal names a wrongly typed field without array indexes and map keys: the
// diagnostics take no path with a bare number, and a key is the caller's data.
func TestRefusedResourceFieldOfAWrongType(t *testing.T) {
	for data, want := range map[string]string{
		`{"devices":[{"allow":"yes"}]}`:                       "linux.resources.devices.allow",
		`{"hugepageLimits":[{"limit":1},{"limit":"x"}]}`:      "linux.resources.hugepageLimits.limit",
		`{"blockIO":{"throttleReadBpsDevice":[{"rate":""}]}}`: "linux.resources.blockIO.throttleReadBpsDevice.rate",
		`{"unified":{"memory.123":1}}`:                        "linux.resources.unified",
		`{"unified":{"hugetlb.2MB.max":1}}`:                   "linux.resources.unified",
		`{"rdma":{"mlx5.0":{"hcaHandles":"x"}}}`:              "linux.resources.rdma.hcaHandles",
		`{"memory":{"limit":"x"}}`:                            "linux.resources.memory.limit",
	} {
		if field, _ := RefusedField(ValidateResources([]byte(data))); field != want {
			t.Errorf("%s: refused field %q, want %q", data, field, want)
		}
	}
}

// kubelet's defaults are accepted for a container, with the two values that
// Kubernetes 1.37 added and without; what asks for more is refused.
func TestUnifiedDefaultsOfKubelet(t *testing.T) {
	const before = `"memory.oom.group":"1","memory.swap.max":"0"`
	for values, want := range map[string]bool{
		before: true,
		before + `,"memory.min":"0","memory.low":"0"`:                   true,
		before + `,"memory.min":"0"`:                                    true,
		before + `,"memory.low":"0"`:                                    true,
		before + `,"memory.min":"1048576","memory.low":"0"`:             false,
		before + `,"memory.min":"0","memory.low":"1048576"`:             false,
		before + `,"memory.min":"0","memory.low":"0","memory.high":"0"`: false,
		`"memory.min":"0","memory.low":"0"`:                             false,
		`"memory.oom.group":"1","memory.swap.max":"max"`:                false,
	} {
		data := []byte(`{"unified":{` + values + `}}`)
		if err := validateResources(data, "linux.resources", true); (err == nil) != want {
			t.Errorf("shared container, %s: %v, want accepted %v", values, err, want)
		}
		if err := validateResourcesPolicy(data, "linux.resources", true, new(DedicatedLimits)); (err == nil) != want {
			t.Errorf("dedicated container, %s: %v, want accepted %v", values, err, want)
		}
		if err := ValidateResources(data); err == nil {
			t.Errorf("update, %s: accepted", values)
		}
	}
}
