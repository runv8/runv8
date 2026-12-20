package podcgroup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"

	systemd "github.com/coreos/go-systemd/v22/dbus"
	"github.com/godbus/dbus/v5"
)

// kubelet stops a running Pod whose cgroup lacks one of the controllers it
// uses, cpuset among them. systemd enables a controller for a slice's children
// only while one of its units asks for it, and rewrites the slice's
// cgroup.subtree_control each time it realizes a unit there. A Pod slice asks
// for cpu, io, memory and pids but not cpuset. Under runc a container's
// delegated scope asks for every controller; a runv8 Pod has none. So for each
// parent of Pod slices the Manager starts one empty child slice that asks for
// cpuset. It is a node's, not a Pod's: nothing removes it.

// keeperSuffix names the child slice of a parent "<parent>-runv8.slice". kubelet
// takes a child of a QoS slice as a Pod cgroup when the last component of its
// name contains "pod"; "runv8" does not.
const keeperSuffix = "-runv8.slice"

// possibleCPUs is fixed at boot. Nothing runs in the keeper slice, so its CPU
// set restricts nobody; a set of every possible CPU stays valid without
// following CPUs going on- or offline.
const possibleCPUs = "/sys/devices/system/cpu/possible"

type systemManager interface {
	unitManager
	StartTransientUnitContext(context.Context, string, string, []systemd.Property, chan<- string) (int, error)
	StopUnitContext(context.Context, string, string, chan<- string) (int, error)
}

type cpusetKeepers struct {
	mu   sync.Mutex
	kept map[string]bool // parent slice unit -> its keeper was found or made active
}

// KeepCpuset makes sure the parent of the Pod's slice has an active keeper
// slice, once per parent in the life of the Manager. It does nothing with the
// cgroupfs driver, for a parent other than the cgroup root and its two QoS
// slices, for input that the Pod's own lookup refuses, and while another
// bootstrap is at it. On an error it returns the parent's short name ("pods",
// "burstable" or "besteffort"); the next bootstrap tries again.
func (c *Controller) KeepCpuset(ctx context.Context, cgroupsPath, parent string) (string, error) {
	if c == nil || c.resolver == nil || c.resolver.driver != "systemd" || c.units == nil {
		return "", nil
	}
	selected, err := parseInput("systemd", cgroupsPath, parent)
	if err != nil {
		return "", nil
	}
	parentUnit, slice := podSliceParent(c.resolver.root, selected)
	if slice == "" || !c.keepers.mu.TryLock() {
		return "", nil
	}
	defer c.keepers.mu.Unlock()
	if c.keepers.kept[parentUnit] {
		return "", nil
	}
	if err := c.ensureKeeper(ctx, strings.TrimSuffix(parentUnit, ".slice")+keeperSuffix); err != nil {
		return slice, err
	}
	if c.keepers.kept == nil {
		c.keepers.kept = map[string]bool{}
	}
	c.keepers.kept[parentUnit] = true
	return "", nil
}

// podSliceParent is the slice that holds a Pod slice, by systemd's naming (the
// name up to its last dash), when it is the cgroup root or one of its QoS
// slices.
func podSliceParent(root, pod string) (string, string) {
	name := strings.TrimSuffix(pod, ".slice")
	cut := strings.LastIndexByte(name, '-')
	if cut <= 0 {
		return "", ""
	}
	unit, base := name[:cut]+".slice", strings.TrimSuffix(root, ".slice")
	switch unit {
	case root:
		return unit, "pods"
	case base + "-burstable.slice":
		return unit, "burstable"
	case base + "-besteffort.slice":
		return unit, "besteffort"
	}
	return "", ""
}

// ensureKeeper leaves an active keeper with a CPU set alone and otherwise
// starts it as a transient unit. systemd loads a slice by name without a unit
// file, so an absent keeper reads as loaded and inactive; one active without a
// CPU set (started by name only) asks for nothing and is stopped first.
func (c *Controller) ensureKeeper(ctx context.Context, unit string) error {
	properties, err := c.units.GetAllPropertiesContext(ctx, unit)
	if err != nil {
		return err
	}
	active, _ := properties["ActiveState"].(string)
	allowed, _ := properties["AllowedCPUs"].([]byte)
	if active == "active" && len(allowed) != 0 {
		return nil
	}
	if active == "active" {
		done := make(chan string, 1)
		if _, err := c.units.StopUnitContext(ctx, unit, "fail", done); err != nil {
			return err
		}
		if err := waitJob(ctx, unit, done); err != nil {
			return err
		}
	}
	text, err := os.ReadFile(possibleCPUs)
	if err != nil {
		return err
	}
	mask, err := cpuMask(string(text))
	if err != nil {
		return err
	}
	done := make(chan string, 1)
	if _, err := c.units.StartTransientUnitContext(ctx, unit, "fail", []systemd.Property{
		systemd.PropDescription("runv8: keeps the cpuset controller enabled for kubelet's Pod slices"),
		{Name: "AllowedCPUs", Value: dbus.MakeVariant(mask)},
	}, done); err != nil {
		return err
	}
	return waitJob(ctx, unit, done)
}

func waitJob(ctx context.Context, unit string, done <-chan string) error {
	select {
	case result := <-done:
		if result != "done" {
			return &UnitJobError{Unit: unit, Result: result}
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// UnitJobError is a systemd job that ended other than "done".
type UnitJobError struct {
	Unit, Result string
}

func (e *UnitJobError) Error() string {
	return fmt.Sprintf("%s: job %s", e.Unit, e.Result)
}

// SystemdErrorName is systemd's name for an error KeepCpuset returned: the
// D-Bus error name, or "job." and the job's result; "" for any other error.
func SystemdErrorName(err error) string {
	var job *UnitJobError
	var value dbus.Error
	var pointer *dbus.Error
	switch {
	case errors.As(err, &job):
		return "job." + job.Result
	case errors.As(err, &value):
		return value.Name
	case errors.As(err, &pointer) && pointer != nil:
		return pointer.Name
	}
	return ""
}
