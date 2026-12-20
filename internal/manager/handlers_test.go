package manager

import (
	"errors"
	"testing"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
)

func TestHandlersAdmit(t *testing.T) {
	cases := []struct {
		role      Handlers
		handler   string
		dedicated bool
		refused   bool
	}{
		{HandlersShared, api.SharedRuntimeHandler, false, false},
		{HandlersShared, api.DedicatedRuntimeHandler, true, true},
		{HandlersDedicated, api.DedicatedRuntimeHandler, true, false},
		{HandlersDedicated, api.SharedRuntimeHandler, false, true},
		{HandlersBoth, api.SharedRuntimeHandler, false, false},
		{HandlersBoth, api.DedicatedRuntimeHandler, true, false},
		// A handler that is neither of the two is refused by every role, not
		// taken for a shared one ("runv8" is a name that is not served).
		{HandlersShared, "runv8", false, true},
		{HandlersShared, "", false, true},
		{HandlersShared, "another", false, true},
		{HandlersDedicated, "runv8", false, true},
		{HandlersDedicated, "", false, true},
		{HandlersBoth, "runv8", false, true},
		{HandlersBoth, "", false, true},
	}
	for _, c := range cases {
		dedicated, err := c.role.Admit(c.handler)
		if dedicated != c.dedicated {
			t.Errorf("role %d handler %q: dedicated=%v, want %v", c.role, c.handler, dedicated, c.dedicated)
		}
		if (err != nil) != c.refused {
			t.Errorf("role %d handler %q: err=%v, refused wanted %v", c.role, c.handler, err, c.refused)
			continue
		}
		if err == nil {
			continue
		}
		if reason, stage := api.RefusalOf(err); reason != api.ReasonHandlerNotServed || stage != api.StageBootstrap {
			t.Errorf("role %d handler %q: reason=%q stage=%q", c.role, c.handler, reason, stage)
		}
		if !errors.Is(err, ErrFailedPrecondition) {
			t.Errorf("role %d handler %q: the refusal does not answer as a failed precondition", c.role, c.handler)
		}
	}
	if HandlersShared != 0 {
		t.Error("the zero Handlers must be the shared handler alone")
	}
}

func TestHostHeapFits(t *testing.T) {
	const mib = 1 << 20
	manager := &Manager{cfg: Config{HostMemoryMaxBytes: 16 << 30, Limits: BudgetLimits{CommonHostCostBytes: bundle.HostCostBytes, TaskHeapLimitBytes: bundle.TaskHeapBytes}}}
	shared := &createCall{m: manager, owner: &ownerCapability{}}
	dedicated := func(limit int64) *createCall {
		return &createCall{m: manager, owner: &ownerCapability{dedicated: true, limits: bundle.PodLimits{MemoryBytes: limit}}}
	}
	cases := []struct {
		name     string
		call     *createCall
		reserved uint64
		heap     uint64
		fits     bool
	}{
		{"shared: empty Host", shared, 0, 64 * mib, true},
		{"shared: a heap short of the ceiling", shared, 16<<30 - 128*mib - 64*mib, 64 * mib, true},
		{"shared: one byte over the ceiling", shared, 16<<30 - 128*mib - 64*mib + 1, 64 * mib, false},
		{"dedicated 256Mi: the first task", dedicated(256 * mib), 0, 64 * mib, true},
		{"dedicated 256Mi: the second task", dedicated(256 * mib), 64 * mib, 64 * mib, true},
		{"dedicated 256Mi: the third task does not fit", dedicated(256 * mib), 128 * mib, 64 * mib, false},
		{"dedicated 192Mi: exactly the Host and one task", dedicated(192 * mib), 0, 64 * mib, true},
		{"dedicated 192Mi: a second task does not fit", dedicated(192 * mib), 64 * mib, 64 * mib, false},
		// The least memory limit a Pod is admitted with (the bundle's floor) is the
		// least this formula admits one task in.
		{"dedicated at the floor: the first task", dedicated(bundle.DedicatedMemoryFloorBytes), 0, bundle.TaskHeapBytes, true},
		{"dedicated a byte below the floor: not even one task", dedicated(bundle.DedicatedMemoryFloorBytes - 1), 0, bundle.TaskHeapBytes, false},
		{"dedicated below the Host's own cost never underflows", dedicated(100 * mib), 0, 0, false},
		{"reserved above the limit never underflows", dedicated(256 * mib), 512 * mib, 0, false},
		{"already reserved heaps alone (no new heap)", dedicated(256 * mib), 128 * mib, 0, true},
		{"already reserved heaps alone, over", dedicated(256 * mib), 128*mib + 1, 0, false},
	}
	for _, c := range cases {
		if got := c.call.hostHeapFits(c.reserved, c.heap); got != c.fits {
			t.Errorf("%s: hostHeapFits(%d, %d) = %v, want %v", c.name, c.reserved, c.heap, got, c.fits)
		}
	}
}

func TestHostRSSThreshold(t *testing.T) {
	const mib = 1 << 20
	const gib = 1 << 30
	manager := &Manager{cfg: Config{HostMemoryMaxBytes: 16 * gib, Limits: BudgetLimits{CommonHostCostBytes: bundle.HostCostBytes, TaskHeapLimitBytes: bundle.TaskHeapBytes, RSSAdmissionThresholdBytes: 5 * gib}}}
	shared := &createCall{m: manager, owner: &ownerCapability{}}
	dedicated := func(limit int64) *createCall {
		return &createCall{m: manager, owner: &ownerCapability{dedicated: true, limits: bundle.PodLimits{MemoryBytes: limit}}}
	}
	cases := []struct {
		name string
		call *createCall
		heap uint64
		want uint64
	}{
		{"shared: the configured threshold", shared, 64 * mib, 5 * gib},
		{"dedicated in a large Pod: the configured threshold", dedicated(8 * gib), 64 * mib, 5 * gib},
		{"dedicated 192Mi: the limit less the heap", dedicated(192 * mib), 64 * mib, 128 * mib},
		{"dedicated 256Mi: the limit less the heap", dedicated(256 * mib), 64 * mib, 192 * mib},
		{"dedicated: a heap as large as the limit", dedicated(64 * mib), 64 * mib, 0},
		{"dedicated: a heap larger than the limit never underflows", dedicated(32 * mib), 64 * mib, 0},
	}
	for _, c := range cases {
		if got := c.call.hostRSSThreshold(c.heap); got != c.want {
			t.Errorf("%s: hostRSSThreshold(%d) = %d, want %d", c.name, c.heap, got, c.want)
		}
	}
}
