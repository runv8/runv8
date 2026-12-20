package podcgroup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// NodeRestriction is a limit the node sets on an ancestor of Pod slices: the
// cgroup root or one of its QoS slices. A module runs in a shared Host,
// outside every Pod slice, so it is not held to it.
type NodeRestriction struct {
	// Slice is "pods" (the cgroup root), "burstable" or "besteffort".
	Slice string
	File  string
	// Value is the limit in bytes for memory, the quota in microseconds for
	// cpu.max, and 0 for a CPU set.
	Value int64
}

// NodeReadError is a file of an ancestor of Pod slices that could not be read
// or did not parse: a fault of the node, never of a Pod.
type NodeReadError struct {
	Slice, File string
	Err         error
}

func (e *NodeReadError) Error() string {
	return fmt.Sprintf("read %s of the %s slice: %v", e.File, e.Slice, e.Err)
}

func (e *NodeReadError) Unwrap() error { return e.Err }

// NodeLimits reads the cgroup root and its burstable and besteffort slices,
// apart from any Pod, and returns every limit they set. A QoS slice or a file
// that is absent sets none. The root's memory.max is kubelet's node
// allocatable, held by all Pods together, and is not read; every other limit
// file must be "max", and a CPU set empty or the online CPUs. An error is a
// reading that could not be made, never a restriction: a root that does not
// exist yet, or a file that cannot be read or does not parse.
func (c *Controller) NodeLimits(ctx context.Context) ([]NodeRestriction, error) {
	if c == nil || c.resolver == nil || c.fs == nil {
		return nil, fmt.Errorf("Pod cgroup controller is not initialized")
	}
	root, burstable, besteffort, err := c.nodeSlices(ctx)
	if err != nil {
		return nil, err
	}
	var restrictions []NodeRestriction
	for _, slice := range []struct{ name, path string }{{"pods", root}, {"burstable", burstable}, {"besteffort", besteffort}} {
		found, err := c.sliceLimits(ctx, slice.name, slice.path)
		if err != nil {
			return nil, err
		}
		restrictions = append(restrictions, found...)
	}
	return restrictions, nil
}

// nodeSlices are the cgroup paths of the root and its QoS slices.
func (c *Controller) nodeSlices(ctx context.Context) (string, string, string, error) {
	root := c.resolver.root
	if c.resolver.driver != "systemd" {
		return root, root + "/burstable", root + "/besteffort", nil
	}
	if c.resolver.unit == nil {
		return "", "", "", &NodeReadError{Slice: "pods", File: "unit", Err: fmt.Errorf("no unit lookup")}
	}
	unit, err := c.resolver.unit(ctx, root)
	if err != nil {
		return "", "", "", &NodeReadError{Slice: "pods", File: "unit", Err: err}
	}
	if unit.LoadState != "loaded" || unit.ActiveState != "active" || unit.ControlGroup == "" {
		return "", "", "", &NodeReadError{Slice: "pods", File: "unit", Err: fmt.Errorf("not a loaded active slice yet")}
	}
	prefix := strings.TrimSuffix(root, ".slice")
	return unit.ControlGroup, unit.ControlGroup + "/" + prefix + "-burstable.slice", unit.ControlGroup + "/" + prefix + "-besteffort.slice", nil
}

func (c *Controller) sliceLimits(ctx context.Context, slice, path string) ([]NodeRestriction, error) {
	directory, err := c.fs.open(path)
	if errors.Is(err, unix.ENOENT) && slice != "pods" {
		return nil, nil
	}
	if err != nil {
		return nil, &NodeReadError{Slice: slice, File: "directory", Err: err}
	}
	defer directory.Close()
	files := []string{"cpuset.cpus", "cpu.max", "memory.high", "memory.max"}
	if slice == "pods" {
		files = files[:3]
	}
	var restrictions []NodeRestriction
	for _, name := range files {
		data, err := readCgroupFileAt(ctx, directory, name)
		if errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil {
			return nil, &NodeReadError{Slice: slice, File: name, Err: err}
		}
		restricted, value, err := fileLimit(name, strings.TrimSpace(string(data)))
		if err != nil {
			return nil, &NodeReadError{Slice: slice, File: name, Err: err}
		}
		if restricted {
			restrictions = append(restrictions, NodeRestriction{Slice: slice, File: name, Value: value})
		}
	}
	return restrictions, nil
}

// fileLimit says whether a limit file restricts, and its value.
func fileLimit(name, text string) (bool, int64, error) {
	switch name {
	case "cpuset.cpus":
		if text == "" {
			return false, 0, nil
		}
		all, err := allOnlineCPUs(text)
		return err == nil && !all, 0, err
	case "cpu.max":
		parts := strings.Fields(text)
		if len(parts) != 2 {
			return false, 0, fmt.Errorf("not <quota> <period>")
		}
		text = parts[0]
	}
	if text == "max" {
		return false, 0, nil
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return false, 0, fmt.Errorf("not max or a number")
	}
	return true, value, nil
}

// allOnlineCPUs reports whether a CPU set names every online CPU. kubelet
// writes the full set on its slices; that pins nothing, unlike a subset.
func allOnlineCPUs(cpus string) (bool, error) {
	requested, err := cpuMask(cpus)
	if err != nil {
		return false, err
	}
	data, err := os.ReadFile("/sys/devices/system/cpu/online")
	if err != nil {
		return false, fmt.Errorf("read online CPUs: %w", err)
	}
	online, err := cpuMask(string(data))
	if err != nil {
		return false, fmt.Errorf("online CPUs: %w", err)
	}
	return string(requested) == string(online), nil
}

func readCgroupFileAt(ctx context.Context, directory *os.File, name string) ([]byte, error) {
	if ctx == nil || directory == nil || name == "" || name == "." || name == ".." || strings.Contains(name, "/") {
		return nil, fmt.Errorf("invalid cgroup read")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fd, err := unix.Openat2(int(directory.Fd()), name, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	file := os.NewFile(uintptr(fd), name)
	defer file.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, fmt.Errorf("read %s: not a cgroup data file", name)
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	return data, nil
}
