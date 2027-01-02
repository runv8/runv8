package wiring

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"golang.org/x/sys/unix"
)

// InstallStop is the installer's one-shot lifecycle operation. It neither runs
// a Manager nor uses the installed executable or its configuration.
func InstallStop(args []string) error {
	if len(args) < 4 || (args[0] != "--install-stop=prepare" && (args[0] != "--install-stop=stop" || len(args) != 4)) {
		return errors.New("expected --install-stop=prepare|stop ATTEMPTS INTERVAL UNIT [UNIT...]")
	}
	attempts, err := strconv.ParseUint(args[1], 10, 64)
	if err != nil || attempts == 0 {
		return errors.New("--cgroup-cleanup-attempts must be a positive integer")
	}
	interval, err := time.ParseDuration(args[2])
	if err != nil || interval <= 0 {
		return errors.New("--cgroup-retry-interval must be a positive duration")
	}
	for _, unit := range args[3:] {
		if !installUnitName(unit) {
			return fmt.Errorf("invalid runv8 unit name %q", unit)
		}
	}
	if os.Geteuid() != 0 {
		return errors.New("install stop requires root")
	}
	root, err := openAbsoluteDirectoryNoFollow(supervisor.CgroupMountPath)
	if err != nil {
		return fmt.Errorf("open cgroup hierarchy: %w", err)
	}
	defer unix.Close(root)
	for _, unit := range args[3:] {
		if err := stopInstallUnit(root, unit, args[0] == "--install-stop=prepare", attempts, interval); err != nil {
			return fmt.Errorf("%s: %w", unit, err)
		}
	}
	return nil
}

type installCgroup struct {
	group        string
	parent, leaf *os.File
}

func (c *installCgroup) close() {
	_ = closeStartupFile(&c.leaf)
	_ = closeStartupFile(&c.parent)
}

// openInstallCgroup reports absence only when a lookup from the verified
// hierarchy returned ENOENT. The caller owns both descriptors on success.
func openInstallCgroup(root int, group string) (installCgroup, error) {
	target := installCgroup{group: group}
	parentPath := filepath.Dir(group)
	parent, err := openHierarchyCgroup(root, parentPath)
	if errors.Is(err, unix.ENOENT) {
		return target, nil
	}
	if err != nil {
		return target, fmt.Errorf("open cgroup parent %q: %w", parentPath, err)
	}
	target.parent = os.NewFile(uintptr(parent), parentPath)
	leaf, err := supervisor.OpenCgroupAt(parent, filepath.Base(group), unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		target.close()
		if errors.Is(err, unix.ENOENT) {
			return target, nil
		}
		return target, fmt.Errorf("open cgroup %q: %w", group, err)
	}
	target.leaf = os.NewFile(uintptr(leaf), group)
	if _, err := supervisor.CgroupDirectoryID(leaf); err != nil {
		target.close()
		return installCgroup{}, fmt.Errorf("identify cgroup %q: %w", group, err)
	}
	return target, nil
}

func stopInstallUnit(root int, name string, prepare bool, attempts uint64, interval time.Duration) error {
	state, err := readInstallUnit(name)
	if err != nil {
		return err
	}
	paths, err := state.candidates(name)
	if err != nil {
		return err
	}
	before, err := inspectInstallCgroups(root, paths)
	if err != nil {
		return err
	}
	defer before.close()
	if prepare {
		return nil
	}
	output, stopErr := installSystemctl("stop", "--", name)
	err = cleanStoppedUnit(root, name, &state, paths, before, attempts, interval)
	if err != nil && stopErr != nil {
		return errors.Join(err, fmt.Errorf("systemctl stop: %w (%s)", stopErr, strings.TrimSpace(string(output))))
	}
	return err
}

func cleanStoppedUnit(root int, name string, state *installUnitState, checked []installPath, before installCgroup, remaining uint64, interval time.Duration) error {
	var last error
	for {
		if err := state.confirmStopped(name); err != nil {
			return err
		}
		target, err := remainingInstallCgroup(root, name, *state, checked, before)
		if err != nil {
			return err
		}
		if target.leaf == nil {
			return nil
		}
		if remaining == 0 {
			target.close()
			if last == nil {
				return fmt.Errorf("cgroup %q remains after removal", target.group)
			}
			return fmt.Errorf("cgroup %q remains: %w", target.group, last)
		}
		remaining--
		last = removeInstallCgroup(target)
		target.close()
		if last != nil && !retryInstallCleanup(last) {
			return last
		}
		if last != nil && remaining > 0 {
			time.Sleep(interval)
		}
	}
}

func remainingInstallCgroup(root int, name string, state installUnitState, checked []installPath, before installCgroup) (installCgroup, error) {
	paths, err := state.candidates(name)
	if err != nil {
		return installCgroup{}, err
	}
	for i, path := range paths {
		if i >= len(checked) || !checked[i].contains(path) {
			return installCgroup{}, fmt.Errorf("cgroup %q in Slice %q was not established before stopping", state.group, state.slice)
		}
	}
	if before.leaf != nil && (len(paths) == 0 || !paths[0].contains(exactInstallPath(before.group))) {
		return installCgroup{}, fmt.Errorf("cgroup %q disagrees with stopped Slice %q or ControlGroup %q", before.group, state.slice, state.group)
	}
	// Recheck every candidate inspected before stop, even if systemd has
	// since reported the exact ControlGroup.
	current, err := inspectInstallCgroups(root, checked)
	if err != nil || current.leaf == nil {
		return current, err
	}
	if before.leaf == nil {
		current.close()
		return installCgroup{}, fmt.Errorf("cgroup %q appeared after stopping", current.group)
	}
	if err := errors.Join(sameCgroup(before.parent, current.parent), sameCgroup(before.leaf, current.leaf)); err != nil {
		current.close()
		return installCgroup{}, fmt.Errorf("cgroup %q or its parent changed after stopping: %w", current.group, err)
	}
	return current, nil
}

func inspectInstallCgroups(root int, paths []installPath) (installCgroup, error) {
	if err := checkInstallMounts(root, paths); err != nil {
		return installCgroup{}, err
	}
	if len(paths) == 0 {
		return installCgroup{}, nil
	}
	for _, path := range paths[1:] {
		other, err := path.open(root)
		if err != nil {
			return installCgroup{}, err
		}
		if other.leaf != nil {
			other.close()
			return installCgroup{}, fmt.Errorf("cgroup %q conflicts with the reported Slice", other.group)
		}
	}
	return paths[0].open(root)
}

// When systemd supplied no exact path, follow the existing hierarchy only.
// Two spellings at one level give no safe way to choose a parent.
func (p installPath) open(root int) (installCgroup, error) {
	group := "/"
	for _, part := range p {
		if part.alternate == "" {
			group = filepath.Join(group, part.name)
			continue
		}
		var found string
		for _, name := range []string{part.name, part.alternate} {
			candidate := filepath.Join(group, name)
			fd, err := openHierarchyCgroup(root, candidate)
			if errors.Is(err, unix.ENOENT) {
				continue
			}
			if err != nil {
				return installCgroup{}, fmt.Errorf("open candidate Slice cgroup %q: %w", candidate, err)
			}
			_ = unix.Close(fd)
			if found != "" {
				return installCgroup{}, fmt.Errorf("ambiguous Slice cgroups %q and %q", found, candidate)
			}
			found = candidate
		}
		if found == "" {
			return installCgroup{}, nil
		}
		group = found
	}
	return openInstallCgroup(root, group)
}

func retryInstallCleanup(err error) bool {
	var errno unix.Errno
	return errors.As(err, &errno) && errno != unix.EXDEV && errno != unix.ELOOP && errno != unix.ENOTDIR
}

func removeInstallCgroup(target installCgroup) error {
	kill, err := supervisor.OpenCgroupControl(int(target.leaf.Fd()), "cgroup.kill", unix.O_WRONLY)
	if err != nil {
		return fmt.Errorf("open %s/cgroup.kill: %w", target.group, err)
	}
	_, written := kill.WriteString("1")
	if err := errors.Join(written, kill.Close()); err != nil {
		return fmt.Errorf("write %s/cgroup.kill: %w", target.group, err)
	}
	return removeInstallCgroupTree(int(target.parent.Fd()), target.leaf)
}

func removeInstallCgroupTree(parent int, leaf *os.File) error {
	entries, err := leaf.ReadDir(-1)
	if err != nil {
		return fmt.Errorf("list cgroup %q: %w", leaf.Name(), err)
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		fd, err := supervisor.OpenCgroupAt(int(leaf.Fd()), entry.Name(), unix.O_RDONLY|unix.O_DIRECTORY)
		if errors.Is(err, unix.ENOENT) {
			continue
		}
		childPath := filepath.Join(leaf.Name(), entry.Name())
		if err != nil {
			return fmt.Errorf("open child cgroup %q: %w", childPath, err)
		}
		child := os.NewFile(uintptr(fd), childPath)
		err = removeInstallCgroupTree(int(leaf.Fd()), child)
		_ = child.Close()
		if err != nil {
			return err
		}
	}
	name := filepath.Base(leaf.Name())
	fd, err := supervisor.OpenCgroupAt(parent, name, unix.O_RDONLY|unix.O_DIRECTORY)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reopen cgroup %q: %w", leaf.Name(), err)
	}
	current := os.NewFile(uintptr(fd), leaf.Name())
	defer current.Close()
	if err := sameCgroup(leaf, current); err != nil {
		return fmt.Errorf("cgroup %q changed before removal: %w", leaf.Name(), err)
	}
	if err := unix.Unlinkat(parent, name, unix.AT_REMOVEDIR); err != nil && !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("remove cgroup %q: %w", leaf.Name(), err)
	}
	return nil
}
