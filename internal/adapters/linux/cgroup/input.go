// Package podcgroup locates the kubelet's Pod cgroup from a trusted OCI bundle
// and checks, once at the Manager's start, the limits the node sets on the
// ancestors of Pod slices. A Pod's own limits are decided from its sandbox's
// annotations (package bundle), not here. The one unit it creates is a slice
// of its own beside the Pod slices of each parent (keep_cpuset.go); it changes
// no cgroup of the kubelet.
package podcgroup

import (
	"fmt"
	"path"
	"regexp"
	"strings"

	"github.com/runv8/runv8/internal/adapters/task/criruntime"
)

var sliceName = regexp.MustCompile(`^(?:[A-Za-z0-9_.:-]|\\x[0-9A-Fa-f]{2})+\.slice$`)

func validSlice(value string) bool {
	return !strings.HasPrefix(value, ".") && sliceName.MatchString(value)
}

func cleanCgroupPath(value string) bool {
	return strings.HasPrefix(value, "/") && path.Clean(value) == value && !strings.ContainsRune(value, 0)
}

// parseInput selects the Pod's cgroup from the bundle's linux.cgroupsPath and
// the cgroup parent its runtime names, if any, for both drivers (systemd and
// cgroupfs). An input that does not fit the driver, is missing, or names
// two Pods is the bundle's fault (pod_cgroup_invalid); a driver the Manager
// does not know is its configuration's (pod_cgroup_config).
func parseInput(driver, cgroupsPath, parent string) (string, error) {
	if strings.ContainsRune(cgroupsPath, 0) || strings.ContainsRune(parent, 0) {
		return "", refuse(ReasonInvalid, fmt.Errorf("Pod cgroup input contains a NUL"))
	}
	var fromPath string
	switch driver {
	case "systemd":
		if cgroupsPath != "" {
			parts := strings.Split(cgroupsPath, ":")
			if len(parts) != 3 || !validSlice(parts[0]) || parts[1] == "" || parts[2] == "" {
				return "", refuse(ReasonInvalid, fmt.Errorf("linux.cgroupsPath %q is not <slice>:<prefix>:<name>", cgroupsPath))
			}
			fromPath = parts[0]
		}
		if parent != "" && !validSlice(parent) {
			return "", refuse(ReasonInvalid, fmt.Errorf("%s %q is not a slice", criruntime.CgroupParentName, parent))
		}
	case "cgroupfs":
		if cgroupsPath != "" {
			if !cleanCgroupPath(cgroupsPath) {
				return "", refuse(ReasonInvalid, fmt.Errorf("linux.cgroupsPath %q is not an absolute clean cgroup path", cgroupsPath))
			}
			fromPath = path.Dir(cgroupsPath)
		}
		if parent != "" && !cleanCgroupPath(parent) {
			return "", refuse(ReasonInvalid, fmt.Errorf("%s %q is not an absolute clean cgroup path", criruntime.CgroupParentName, parent))
		}
	default:
		return "", refuse(ReasonConfig, fmt.Errorf("unsupported cgroup_driver %q", driver))
	}
	if parent != "" {
		if fromPath != "" && fromPath != parent {
			return "", refuse(ReasonInvalid, fmt.Errorf("linux.cgroupsPath names Pod %q, but %s is %q", fromPath, criruntime.CgroupParentName, parent))
		}
		return parent, nil
	}
	if fromPath == "" {
		return "", refuse(ReasonInvalid, fmt.Errorf("Pod cgroup input is missing for cgroup_driver=%s", driver))
	}
	return fromPath, nil
}

// ValidPodUID reports whether uid can be a Pod's UID in a path: one component
// of at most 255 bytes. It has no fixed form, as a static Pod keeps the UID its
// author wrote.
func ValidPodUID(uid string) bool {
	return uid != "" && uid != "." && uid != ".." && len(uid) <= 255 && !strings.ContainsAny(uid, "/\x00")
}

// PodUID is the UID of the Pod that a container's linux.cgroupsPath lies in, as
// the kubelet names that Pod's cgroup with the systemd driver
// (<slice>:<prefix>:<name>, the slice ending in -pod<uid>.slice with "_" for
// "-") or the cgroupfs one (.../pod<uid>/<container>).
func PodUID(cgroupsPath string) (string, bool) {
	var uid string
	if strings.HasPrefix(cgroupsPath, "/") {
		if !cleanCgroupPath(cgroupsPath) {
			return "", false
		}
		name, found := strings.CutPrefix(path.Base(path.Dir(cgroupsPath)), "pod")
		if !found {
			return "", false
		}
		uid = name
	} else {
		parts := strings.Split(cgroupsPath, ":")
		if len(parts) != 3 || !validSlice(parts[0]) {
			return "", false
		}
		slice := strings.TrimSuffix(parts[0], ".slice")
		at := strings.LastIndex(slice, "-pod")
		if at < 0 {
			return "", false
		}
		uid = strings.ReplaceAll(slice[at+len("-pod"):], "_", "-")
	}
	if !ValidPodUID(uid) {
		return "", false
	}
	return uid, true
}

func below(root, child string) bool {
	return cleanCgroupPath(root) && cleanCgroupPath(child) && child != root &&
		strings.HasPrefix(child, strings.TrimSuffix(root, "/")+"/")
}
