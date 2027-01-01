package manager

import (
	"context"
	"sync"

	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
)

// nodeLimitsReading reads, once, the limits the node sets on the ancestors of
// Pod slices. It is taken at a sandbox bootstrap, when kubelet has made the
// slices (at boot the Manager starts before them); a reading that cannot be
// made is tried again at the next bootstrap until one is made.
type nodeLimitsReading struct {
	mu   sync.Mutex
	done bool
}

// readNodeLimits records each limit found as a warning: modules run in
// shared Hosts outside the Pod slices and are not held to it. It refuses and
// stops nothing; a concurrent bootstrap does not wait for it. A Manager that
// takes dedicated Pods alone has no shared Host to warn about: its Hosts run in
// their Pods' cgroups, which hold them to the limits.
func (m *Manager) readNodeLimits(ctx context.Context) {
	if m.cfg.Handlers == HandlersDedicated || m.deps.PodCgroups == nil || !m.nodeLimits.mu.TryLock() {
		return
	}
	defer m.nodeLimits.mu.Unlock()
	if m.nodeLimits.done {
		return
	}
	restrictions, err := m.deps.PodCgroups.NodeLimits(ctx)
	if err != nil {
		return
	}
	m.nodeLimits.done = true
	for _, restriction := range restrictions {
		r := diag.New(diag.LevelWarn, diag.EventNodeLimitNotHeld)
		r.Result, r.Reason, r.Scope, r.Next = diag.ResultOK, "modules_run_outside_pod_slices", diag.ScopeProcess, diag.NextOperator
		r.Str(diag.FieldSlice, restriction.Slice).Str(diag.FieldCgroupFile, restriction.File)
		if restriction.Value != 0 {
			r.Int(diag.FieldLimit, restriction.Value)
		}
		// A fact of the node, not of the bootstrap that read it: no RPC keys.
		m.emit(context.Background(), r)
	}
}

// keepCpuset makes sure the parent of the Pod's slice keeps the cpuset
// controller enabled for its Pod slices. kubelet stops a running Pod whose
// cgroup lacks it. A failure refuses nothing: it is recorded once for this
// bootstrap, and the next bootstrap tries again.
func (m *Manager) keepCpuset(ctx context.Context, cgroupsPath, parent string) {
	if m.deps.PodCgroups == nil {
		return
	}
	slice, err := m.deps.PodCgroups.KeepCpuset(ctx, cgroupsPath, parent)
	if err == nil || ctx.Err() != nil {
		return
	}
	r := diag.New(diag.LevelWarn, diag.EventNodeCpusetNotKept)
	r.Result, r.Reason, r.Scope, r.Next = diag.ResultFailed, "pod_slices_may_lose_cpuset", diag.ScopeProcess, diag.NextOperator
	r.Str(diag.FieldSlice, slice)
	diag.Classify(err).Apply(&r)
	if name := podcgroup.SystemdErrorName(err); name != "" {
		r.Str(diag.FieldType, name)
	}
	// A fact of the node, not of the bootstrap that tried: no RPC keys.
	m.emit(context.Background(), r)
}
