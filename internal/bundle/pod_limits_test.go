package bundle

import (
	"errors"
	"testing"
)

func TestRefusalForDedicatedPods(t *testing.T) {
	const mib = 1 << 20
	const floor = DedicatedMemoryFloorBytes
	if floor != 192*mib {
		t.Fatalf("the floor is %d, want 192 MiB", floor)
	}
	cases := []struct {
		name      string
		limits    PodLimits
		dedicated bool
		want      string // "", "declared", "unknown" or "required"
	}{
		{"shared, no limits", PodLimits{}, false, ""},
		{"shared, memory limit", PodLimits{MemoryBytes: 256 * mib}, false, "declared"},
		{"shared, CPU limit", PodLimits{CPUQuota: 50000, CPUPeriod: 100000}, false, "declared"},
		{"shared, annotation unknown", PodLimits{Unknown: &PodLimitsUnknown{Annotation: AnnotationSandboxMemory, Cause: "absent"}}, false, "unknown"},
		{"dedicated, both limits at the floor", PodLimits{MemoryBytes: floor, CPUQuota: 50000, CPUPeriod: 100000}, true, ""},
		{"dedicated, both limits above the floor", PodLimits{MemoryBytes: 256 * mib, CPUQuota: 50000, CPUPeriod: 100000}, true, ""},
		{"dedicated, one byte below the floor", PodLimits{MemoryBytes: floor - 1, CPUQuota: 50000, CPUPeriod: 100000}, true, "required"},
		{"dedicated, no limits", PodLimits{}, true, "required"},
		{"dedicated, memory only", PodLimits{MemoryBytes: 256 * mib}, true, "required"},
		{"dedicated, CPU only", PodLimits{CPUQuota: 50000, CPUPeriod: 100000}, true, "required"},
		{"dedicated, quota without a period", PodLimits{MemoryBytes: 256 * mib, CPUQuota: 50000}, true, "required"},
		{"dedicated, annotation unknown", PodLimits{Unknown: &PodLimitsUnknown{Annotation: AnnotationSandboxCPUPeriod, Cause: "unparsable"}}, true, "unknown"},
	}
	for _, c := range cases {
		err := c.limits.RefusalFor(c.dedicated)
		var declared PodLimitsDeclared
		var unknown PodLimitsUnknown
		var required PodLimitsRequired
		got := ""
		switch {
		case err == nil:
		case errors.As(err, &declared):
			got = "declared"
		case errors.As(err, &unknown):
			got = "unknown"
		case errors.As(err, &required):
			got = "required"
		default:
			t.Errorf("%s: unexpected refusal %v", c.name, err)
		}
		if got != c.want {
			t.Errorf("%s: refused as %q, want %q", c.name, got, c.want)
		}
		if err != nil && got != "unknown" && !errors.Is(err, ErrUnsupportedProfile) {
			t.Errorf("%s: %v does not answer as an unsupported profile", c.name, err)
		}
	}
}

func TestPodLimitsRequiredNamesWhatIsMissing(t *testing.T) {
	below := PodLimitsRequired{MemoryBytes: 100, CPUQuota: 1, CPUPeriod: 1}.Error()
	missing := PodLimitsRequired{MemoryBytes: 0, CPUQuota: 1, CPUPeriod: 1}.Error()
	if below == missing || below == "" || missing == "" {
		t.Errorf("a memory limit below the floor and a missing limit must read differently: %q, %q", below, missing)
	}
}
