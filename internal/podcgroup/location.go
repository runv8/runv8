package podcgroup

import (
	"context"
	"errors"
	"fmt"
)

// UnitInfo is the system manager's current description of one unit.
type UnitInfo struct {
	LoadState, ActiveState, ControlGroup string
}

// CGIdentity binds a cgroup to its filesystem identity and opaque kernel handle.
type CGIdentity struct {
	Device     uint64 `json:"device"`
	Inode      uint64 `json:"inode"`
	MountID    int    `json:"mount_id"`
	HandleType int32  `json:"handle_type"`
	Handle     []byte `json:"handle"`
}

func (identity CGIdentity) valid() bool {
	return identity.Device != 0 && identity.Inode != 0 && identity.MountID > 0 && len(identity.Handle) != 0
}

// Target is the Pod cgroup supplied by the bundle, with the Pod's network namespace.
// Path is absolute in the cgroup hierarchy, without the filesystem mount prefix.
type Target struct {
	Path     string     `json:"path"`
	Slice    string     `json:"slice,omitempty"`
	Identity CGIdentity `json:"identity"`
	// NetworkNSPath is the Pod's network namespace from the same validated
	// sandbox config; the sandbox's Front listens for HTTP in it.
	NetworkNSPath string `json:"network_ns_path,omitempty"`
	// NetworkNSDevice and NetworkNSInode, when set, are the identity the
	// namespace at NetworkNSPath must have when it is opened: a Front refuses
	// any other file. Both are zero for a path that is trusted by name.
	NetworkNSDevice uint64 `json:"network_ns_device,omitempty"`
	NetworkNSInode  uint64 `json:"network_ns_inode,omitempty"`
}

// Resolver validates the bundle's location against the configured kubelet root.
type Resolver struct {
	driver  string
	root    string
	unit    func(context.Context, string) (UnitInfo, error)
	inspect func(string) (CGIdentity, error)
}

// lookupFailure is a failed lookup or inspection (pod_cgroup_unavailable: a
// retry can succeed). The caller's own end stays the cancellation or deadline
// that it is, as the answer to a request that ended.
func lookupFailure(ctx context.Context, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if ended := ctx.Err(); ended != nil {
		return fmt.Errorf("%w: %w", ended, err)
	}
	return refuse(ReasonUnavailable, err)
}

// Resolve does not create a unit or change a controller. It rejects an unknown
// location rather than guessing a Pod path from its UID or sandbox name.
func (r *Resolver) Resolve(ctx context.Context, cgroupsPath, parent string) (Target, error) {
	if ctx == nil {
		return Target{}, fmt.Errorf("Pod lookup requires a context")
	}
	if err := ctx.Err(); err != nil {
		return Target{}, err
	}
	if r == nil || r.inspect == nil {
		return Target{}, refuse(ReasonConfig, fmt.Errorf("Pod cgroup resolver is not initialized"))
	}
	selected, err := parseInput(r.driver, cgroupsPath, parent)
	if err != nil {
		return Target{}, err
	}
	root, target := r.root, Target{Path: selected}
	if r.driver == "systemd" {
		if !validSlice(root) || r.unit == nil {
			return Target{}, refuse(ReasonConfig, fmt.Errorf("cgroup_root %q needs a systemd slice and unit lookup", root))
		}
		rootUnit, err := r.unit(ctx, root)
		if err != nil {
			return Target{}, lookupFailure(ctx, fmt.Errorf("look up cgroup_root %q: %w", root, err))
		}
		if rootUnit.LoadState != "loaded" || rootUnit.ActiveState != "active" {
			return Target{}, refuse(ReasonConfig, fmt.Errorf("cgroup_root %q is not a loaded active slice", root))
		}
		podUnit, err := r.unit(ctx, selected)
		if err != nil {
			return Target{}, lookupFailure(ctx, fmt.Errorf("look up Pod slice %q: %w", selected, err))
		}
		if podUnit.LoadState != "loaded" || podUnit.ActiveState != "active" {
			return Target{}, refuse(ReasonInactive, fmt.Errorf("Pod slice %q is not loaded and active", selected))
		}
		root, target.Path, target.Slice = rootUnit.ControlGroup, podUnit.ControlGroup, selected
	}
	if !below(root, target.Path) {
		return Target{}, refuse(ReasonOutsideRoot, fmt.Errorf("Pod cgroup %q is not below cgroup_root %q", target.Path, root))
	}
	if err := ctx.Err(); err != nil {
		return Target{}, err
	}
	target.Identity, err = r.inspect(target.Path)
	if err != nil {
		return Target{}, lookupFailure(ctx, fmt.Errorf("inspect Pod cgroup %q: %w", target.Path, err))
	}
	if !target.Identity.valid() {
		return Target{}, refuse(ReasonIncomplete, fmt.Errorf("Pod cgroup %q has no complete kernel identity", target.Path))
	}
	if err := ctx.Err(); err != nil {
		return Target{}, err
	}
	return target, nil
}
