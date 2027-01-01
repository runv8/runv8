package podcgroup

import (
	"context"
	"errors"
	"fmt"

	systemd "github.com/coreos/go-systemd/v22/dbus"
)

type unitManager interface {
	GetAllPropertiesContext(context.Context, string) (map[string]interface{}, error)
}

// Controller resolves a Pod's cgroup, reads once the limits the node sets on
// the ancestors of Pod slices, and keeps one slice of its own beside the Pod
// slices of each parent (KeepCpuset). It never changes the kubelet's own
// cgroups.
type Controller struct {
	resolver *Resolver
	fs       *hierarchy
	units    systemManager
	keepers  cpusetKeepers
	close    func() error
}

// ValidateConfig checks driver/root syntax without opening a hierarchy or bus.
func ValidateConfig(driver, root string) error {
	if driver != "systemd" && driver != "cgroupfs" || driver == "systemd" && !validSlice(root) || driver == "cgroupfs" && !cleanCgroupPath(root) {
		return fmt.Errorf("invalid cgroup_driver/cgroup_root %q/%q", driver, root)
	}
	return nil
}

// New uses the host's cgroup v2 mount and, for systemd, its system manager.
func New(ctx context.Context, driver, root string) (*Controller, error) {
	if ctx == nil {
		return nil, fmt.Errorf("Pod cgroup controller requires a context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidateConfig(driver, root); err != nil {
		return nil, err
	}
	fs, err := openHierarchy("/sys/fs/cgroup")
	if err != nil {
		return nil, err
	}
	c := &Controller{fs: fs, resolver: &Resolver{driver: driver, root: root, inspect: fs.inspect}, close: fs.Close}
	if driver == "systemd" {
		conn, closeConn, err := connectSystemManager(ctx, func(lifetime context.Context) (systemManager, func(), error) {
			conn, err := systemd.NewSystemConnectionContext(lifetime)
			if err != nil {
				return nil, nil, err
			}
			return conn, conn.Close, nil
		})
		if err != nil {
			fs.Close()
			return nil, err
		}
		c.units, c.resolver.unit = conn, unitLookup(conn)
		c.close = func() error { closeConn(); return fs.Close() }
	}
	return c, nil
}

func connectSystemManager(ctx context.Context, dial func(context.Context) (systemManager, func(), error)) (systemManager, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	// godbus ties the connection lifetime to its dial context. Retain a
	// separate lifetime, while startup cancellation still interrupts dialing.
	lifetime, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stopStartup := context.AfterFunc(ctx, cancel)
	conn, closeConn, err := dial(lifetime)
	stopStartup()
	if err = errors.Join(err, ctx.Err()); err != nil {
		cancel()
		if closeConn != nil {
			closeConn()
		}
		return nil, nil, err
	}
	return conn, func() { cancel(); closeConn() }, nil
}

func (c *Controller) Close() error {
	if c == nil || c.close == nil {
		return nil
	}
	close := c.close
	c.close = nil
	return close()
}

func (c *Controller) Resolve(ctx context.Context, cgroupsPath, parent string) (Target, error) {
	if c == nil || c.resolver == nil {
		return Target{}, fmt.Errorf("Pod cgroup controller is not initialized")
	}
	return c.resolver.Resolve(ctx, cgroupsPath, parent)
}

func unitLookup(units unitManager) func(context.Context, string) (UnitInfo, error) {
	return func(ctx context.Context, name string) (UnitInfo, error) {
		// ControlGroup belongs to Slice/Scope, not the Unit interface that
		// holds LoadState and ActiveState. Read all interfaces on the object.
		properties, err := units.GetAllPropertiesContext(ctx, name)
		if err != nil {
			return UnitInfo{}, err
		}
		load, _ := properties["LoadState"].(string)
		active, _ := properties["ActiveState"].(string)
		group, _ := properties["ControlGroup"].(string)
		return UnitInfo{LoadState: load, ActiveState: active, ControlGroup: group}, nil
	}
}
