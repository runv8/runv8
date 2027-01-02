package wiring

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

var installInstanceUnit = regexp.MustCompile(`^runv8-(gw@|app-)[0-9a-f]{32}\.service$`)

func installUnitName(name string) bool {
	return name == "runv8-manager.service" || name == "runv8-dedicated.service" || installInstanceUnit.MatchString(name)
}

type installUnitState struct {
	active, slice, group string
	sliceGroup           string
	pid                  uint64
	invocation           [16]byte // systemd's sd_id128_t
}

func (s installUnitState) stopped() bool {
	return s.pid == 0 && (s.active == "inactive" || s.active == "failed")
}

func installSystemctl(args ...string) ([]byte, error) {
	return exec.Command("systemctl", append([]string{"--system", "--no-ask-password"}, args...)...).CombinedOutput()
}

func readInstallUnit(name string) (installUnitState, error) {
	var state installUnitState
	data, err := installSystemctl("show", "--all", "-p", "Id,ActiveState,MainPID,InvocationID,Slice,ControlGroup", "--", name)
	if err != nil {
		return state, fmt.Errorf("systemctl show: %w (%s)", err, strings.TrimSpace(string(data)))
	}
	properties, err := installUnitProperties(data, name)
	if err != nil {
		return state, err
	}
	state.active = properties["ActiveState"]
	switch state.active {
	case "active", "reloading", "inactive", "failed", "activating", "deactivating", "maintenance", "refreshing":
	default:
		return state, fmt.Errorf("unknown ActiveState %q", state.active)
	}
	if state.pid, err = strconv.ParseUint(properties["MainPID"], 10, 32); err != nil {
		return state, fmt.Errorf("invalid MainPID: %w", err)
	}
	invocation, hasInvocation := properties["InvocationID"]
	slice, hasSlice := properties["Slice"]
	group, hasGroup := properties["ControlGroup"]
	if !hasInvocation || !hasSlice || !hasGroup {
		return state, errors.New("systemd omitted InvocationID, Slice or ControlGroup")
	}
	if invocation != "" {
		if len(invocation) != hex.EncodedLen(len(state.invocation)) {
			return state, errors.New("invalid InvocationID length")
		}
		if _, err := hex.Decode(state.invocation[:], []byte(invocation)); err != nil {
			return state, fmt.Errorf("invalid InvocationID: %w", err)
		}
	}
	state.slice, state.group = slice, group
	if err := state.validateLocation(name); err != nil {
		return state, err
	}
	if state.group == "" && state.slice != "" && state.slice != "system.slice" && state.slice != "-.slice" &&
		!strings.HasPrefix(name, "runv8-app-") {
		state.sliceGroup, err = readInstallSlice(state.slice)
	}
	return state, err
}

func installUnitProperties(data []byte, name string) (map[string]string, error) {
	properties := make(map[string]string)
	for line := range strings.SplitSeq(strings.TrimSuffix(string(data), "\n"), "\n") {
		key, value, found := strings.Cut(line, "=")
		if _, duplicate := properties[key]; !found || duplicate {
			return nil, errors.New("invalid systemctl show response")
		}
		properties[key] = value
	}
	if properties["Id"] != name {
		return nil, fmt.Errorf("systemd reported unit %q when asked for %q", properties["Id"], name)
	}
	return properties, nil
}

// systemd.slice(5) describes the dash-separated slice hierarchy. systemd
// escapes each slice component with cg_escape before creating the cgroup.
var installSliceName = regexp.MustCompile(`^(?:[A-Za-z0-9_.:-]|\\x[0-9A-Fa-f]{2})+\.slice$`)

type installPathPart struct{ name, alternate string }

func (p installPathPart) matches(name string) bool {
	return name == p.name || p.alternate != "" && name == p.alternate
}

type installPath []installPathPart

func exactInstallPath(path string) installPath {
	if path == "/" {
		return nil
	}
	var parts installPath
	for name := range strings.SplitSeq(strings.TrimPrefix(path, "/"), "/") {
		parts = append(parts, installPathPart{name: name})
	}
	return parts
}

func (p installPath) contains(other installPath) bool {
	if len(p) != len(other) {
		return false
	}
	for i, part := range other {
		if !p[i].matches(part.name) || part.alternate != "" && !p[i].matches(part.alternate) {
			return false
		}
	}
	return true
}

func (p installPath) overlaps(path string) bool {
	other := exactInstallPath(path)
	length := min(len(p), len(other))
	return p[:length].contains(other[:length])
}

func installSlicePath(slice string) (installPath, error) {
	if slice == "-.slice" {
		return nil, nil
	}
	if !installSliceName.MatchString(slice) {
		return nil, fmt.Errorf("invalid Slice %q", slice)
	}
	var parent installPath
	prefix := ""
	for part := range strings.SplitSeq(strings.TrimSuffix(slice, ".slice"), "-") {
		if part == "" {
			return nil, fmt.Errorf("invalid Slice %q", slice)
		}
		prefix += part
		name := prefix + ".slice"
		switch {
		case name == "system.slice":
			parent = append(parent, installPathPart{name: name})
		case strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || strings.HasPrefix(name, "cgroup."):
			parent = append(parent, installPathPart{name: "_" + name})
		default:
			// cg_escape also prefixes controller names, a set which differs
			// across systemd releases. Use live path evidence for that choice.
			parent = append(parent, installPathPart{name: name, alternate: "_" + name})
		}
		prefix += "-"
	}
	return parent, nil
}

func readInstallSlice(slice string) (string, error) {
	data, err := installSystemctl("show", "--all", "-p", "Id,ControlGroup", "--", slice)
	if err != nil {
		return "", fmt.Errorf("show Slice %q: %w (%s)", slice, err, strings.TrimSpace(string(data)))
	}
	properties, err := installUnitProperties(data, slice)
	if err != nil {
		return "", err
	}
	group, found := properties["ControlGroup"]
	if !found {
		return "", fmt.Errorf("systemd omitted ControlGroup for Slice %q", slice)
	}
	if group != "" {
		expected, err := installSlicePath(slice)
		if err != nil {
			return "", err
		}
		if !validManagerOptionPath(group) || !expected.contains(exactInstallPath(group)) {
			return "", fmt.Errorf("ControlGroup %q disagrees with Slice %q", group, slice)
		}
	}
	return group, nil
}

func (s *installUnitState) validateLocation(name string) error {
	if s.group != "" {
		if !validManagerOptionPath(s.group) || filepath.Base(s.group) != name {
			return fmt.Errorf("ControlGroup %q is not the cgroup of %s", s.group, name)
		}
		parent := filepath.Dir(s.group)
		if s.slice == "" {
			s.slice = strings.TrimPrefix(filepath.Base(parent), "_")
			if parent == "/" {
				s.slice = "-.slice"
			}
		}
		expected, err := installSlicePath(s.slice)
		if err != nil {
			return err
		}
		if !expected.contains(exactInstallPath(parent)) || (s.sliceGroup != "" && s.sliceGroup != parent) {
			return fmt.Errorf("ControlGroup %q disagrees with Slice %q", s.group, s.slice)
		}
	} else if s.slice != "" {
		if _, err := installSlicePath(s.slice); err != nil {
			return err
		}
	}
	if strings.HasPrefix(name, "runv8-app-") {
		if s.group != "" && (s.slice == "-.slice" || s.slice == "system.slice") {
			return fmt.Errorf("dedicated Host is outside a Pod slice (%q)", s.slice)
		}
		if s.group == "" && !s.stopped() {
			return errors.New("systemd did not identify the active dedicated Host's ControlGroup")
		}
	}
	return nil
}

func (s *installUnitState) confirmStopped(name string) error {
	current, err := readInstallUnit(name)
	if err != nil {
		return err
	}
	if !current.stopped() {
		return fmt.Errorf("unit did not stop (ActiveState=%s, MainPID=%d)", current.active, current.pid)
	}
	if current.invocation != [16]byte{} {
		if s.invocation != [16]byte{} && current.invocation != s.invocation {
			return errors.New("the systemd invocation changed")
		}
		s.invocation = current.invocation
	}
	if current.slice != "" {
		if s.slice != "" && current.slice != s.slice {
			return fmt.Errorf("Slice changed from %q to %q", s.slice, current.slice)
		}
		s.slice = current.slice
	}
	if current.group != "" {
		if s.group != "" && current.group != s.group {
			return fmt.Errorf("ControlGroup changed from %q to %q", s.group, current.group)
		}
		s.group = current.group
	}
	if current.sliceGroup != "" {
		if s.sliceGroup != "" && current.sliceGroup != s.sliceGroup {
			return fmt.Errorf("Slice ControlGroup changed from %q to %q", s.sliceGroup, current.sliceGroup)
		}
		s.sliceGroup = current.sliceGroup
	}
	s.active, s.pid = current.active, current.pid
	return s.validateLocation(name)
}

// candidates returns the recovery path first. A second path is checked for
// ambiguity when a custom Slice is known and systemd reports no ControlGroup.
func (s installUnitState) candidates(name string) ([]installPath, error) {
	legacy := exactInstallPath(filepath.Join("/system.slice", name))
	switch {
	case s.group != "":
		return []installPath{exactInstallPath(s.group)}, nil
	case strings.HasPrefix(name, "runv8-app-"):
		return nil, nil
	case s.slice == "" || s.slice == "system.slice":
		return []installPath{legacy}, nil
	case s.sliceGroup != "":
		return []installPath{exactInstallPath(filepath.Join(s.sliceGroup, name)), legacy}, nil
	default:
		parent, err := installSlicePath(s.slice)
		if err != nil {
			return nil, err
		}
		return []installPath{append(parent, installPathPart{name: name}), legacy}, nil
	}
}
