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
