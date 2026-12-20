//go:build linux && amd64

package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// startGateway only accepts a fresh private runtime and an empty delegated
// subtree. It never removes resources whose ownership has not been proved.
func startGateway(options managerOptions, lock *managerRuntimeWriterLock) error {
	var runtimeStat unix.Stat_t
	if err := unix.Fstat(lock.runtimeDirFD, &runtimeStat); err != nil || runtimeStat.Uid != 0 {
		return fmt.Errorf("gateway: runtime must be owned by root")
	}
	if err := verifyManagerDirectoryPath(lock.runtimePath, lock.runtimeDirFD, lock.runtimeDev, lock.runtimeIno); err != nil {
		return fmt.Errorf("gateway: verify runtime: %w", err)
	}
	entries, err := os.ReadDir(lock.runtimePath)
	if err != nil {
		return fmt.Errorf("gateway: read runtime: %w", err)
	}
	for _, entry := range entries {
		if entry.Name() != managerRuntimeWriterLockName {
			return fmt.Errorf("gateway: runtime contains existing resource %q", entry.Name())
		}
	}
	own, err := ownCgroupPath()
	if err != nil {
		return fmt.Errorf("gateway: own cgroup: %w", err)
	}
	unit := own
	for unit != "/sys/fs/cgroup" && !strings.HasSuffix(filepath.Base(unit), ".service") {
		parent := filepath.Dir(unit)
		if parent == unit || !pathWithin("/sys/fs/cgroup", parent) {
			return fmt.Errorf("gateway: own systemd service cgroup not found")
		}
		unit = parent
	}
	subtree := options.supervisorCgroup
	if unit == "/sys/fs/cgroup" || !pathWithin(unit, subtree) || subtree == unit || own == subtree || pathWithin(subtree, own) {
		return fmt.Errorf("gateway: supervisor subtree must be inside own service and exclude own cgroup")
	}
	fd, err := openAbsoluteDirectoryNoFollow(subtree)
	if err != nil {
		return fmt.Errorf("gateway: open supervisor subtree: %w", err)
	}
	defer unix.Close(fd)
	var fs unix.Statfs_t
	if err := unix.Fstatfs(fd, &fs); err != nil || uint64(fs.Type) != unix.CGROUP2_SUPER_MAGIC {
		return fmt.Errorf("gateway: supervisor subtree is not cgroup v2")
	}
	controlFD, err := unix.Openat(fd, "cgroup.subtree_control", unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return fmt.Errorf("gateway: open cgroup.subtree_control: %w", err)
	}
	control := os.NewFile(uintptr(controlFD), "cgroup.subtree_control")
	data, err := io.ReadAll(io.LimitReader(control, 4097))
	closeErr := control.Close()
	if err != nil || closeErr != nil || len(data) > 4096 {
		return fmt.Errorf("gateway: cannot read cgroup.subtree_control")
	}
	memoryEnabled := false
	for _, controller := range strings.Fields(string(data)) {
		if controller == "memory" {
			memoryEnabled = true
		}
	}
	if !memoryEnabled {
		return fmt.Errorf("gateway: memory controller is not enabled")
	}
	eventsFD, err := unix.Openat(fd, "cgroup.events", unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return fmt.Errorf("gateway: open cgroup.events: %w", err)
	}
	events := os.NewFile(uintptr(eventsFD), "cgroup.events")
	defer events.Close()
	data, err = io.ReadAll(io.LimitReader(events, 4097))
	if err != nil || len(data) > 4096 {
		return fmt.Errorf("gateway: cannot read cgroup.events")
	}
	if err := gatewayEmptyEvents(string(data)); err != nil {
		return err
	}
	return nil
}

func gatewayEmptyEvents(data string) error {
	seen := false
	for _, line := range strings.Split(data, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != "populated" {
			continue
		}
		if seen || len(fields) != 2 || fields[1] != "0" {
			return fmt.Errorf("gateway: invalid or populated cgroup.events")
		}
		seen = true
	}
	if !seen {
		return fmt.Errorf("gateway: cgroup.events lacks populated")
	}
	return nil
}
