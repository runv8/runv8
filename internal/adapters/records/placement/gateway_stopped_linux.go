package placement

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"golang.org/x/sys/unix"
)

// ConfirmGatewayUnitStopped checks a snapshot and the current cgroup state.
// The result is point-in-time evidence, not an exclusion against a new start.
func ConfirmGatewayUnitStopped(observation GatewayUnitObservation) error {
	const prefix, suffix = "runv8-gw@", ".service"
	name := observation.Name
	if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
		return fmt.Errorf("invalid gateway unit name")
	}
	id := strings.TrimSuffix(strings.TrimPrefix(name, prefix), suffix)
	if !id128(id) ||
		(observation.ActiveState != "inactive" && observation.ActiveState != "failed") ||
		observation.Running || observation.MainPID != 0 ||
		(observation.ControlGroup != "" && observation.ControlGroup != "/system.slice/"+name) ||
		(observation.Slice != "" && observation.Slice != "system.slice") {
		return fmt.Errorf("gateway unit snapshot does not establish stopped state")
	}
	root, err := unix.Open("/sys/fs/cgroup", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return fmt.Errorf("open cgroup root: %w", err)
	}
	defer unix.Close(root)
	if err := verifyCgroupRoot(root); err != nil {
		return err
	}
	how := &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV}
	parent, err := unix.Openat2(root, "system.slice", how)
	if err != nil {
		return fmt.Errorf("open system.slice: %w", err)
	}
	defer unix.Close(parent)
	unit, err := unix.Openat2(parent, name, how)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open unit cgroup: %w", err)
	}
	defer unix.Close(unit)
	fileFD, err := unix.Openat2(unit, "cgroup.events", &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV})
	if err != nil {
		return fmt.Errorf("open cgroup.events: %w", err)
	}
	file := os.NewFile(uintptr(fileFD), "cgroup.events")
	defer file.Close()
	if err := fsguard.CheckKernelDataFile(fileFD, unix.CGROUP2_SUPER_MAGIC); err != nil {
		return fmt.Errorf("invalid cgroup.events: %w", err)
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return fmt.Errorf("invalid cgroup.events")
	}
	found := false
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return fmt.Errorf("invalid cgroup.events")
		}
		if fields[0] == "populated" {
			if found || fields[1] != "0" {
				return fmt.Errorf("cgroup is populated or unknown")
			}
			found = true
		}
	}
	if !found {
		return fmt.Errorf("cgroup population unknown")
	}
	return nil
}

// verifyCgroupRoot requires the opened mount to expose the hierarchy root.
func verifyCgroupRoot(fd int) error {
	var fs unix.Statfs_t
	if err := unix.Fstatfs(fd, &fs); err != nil || fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return fmt.Errorf("cgroup2 root unavailable")
	}
	info, err := os.Open(fmt.Sprintf("/proc/self/fdinfo/%d", fd))
	if err != nil {
		return fmt.Errorf("read cgroup mount identity: %w", err)
	}
	defer info.Close()
	mountID := ""
	s := bufio.NewScanner(info)
	for s.Scan() {
		fields := strings.Fields(s.Text())
		if len(fields) == 2 && fields[0] == "mnt_id:" {
			mountID = fields[1]
		}
	}
	if s.Err() != nil || mountID == "" {
		return fmt.Errorf("cgroup mount identity unknown")
	}
	if _, err := strconv.ParseUint(mountID, 10, 64); err != nil {
		return fmt.Errorf("invalid cgroup mount identity")
	}
	mounts, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return fmt.Errorf("read mountinfo: %w", err)
	}
	defer mounts.Close()
	s = bufio.NewScanner(mounts)
	for s.Scan() {
		fields := strings.Fields(s.Text())
		if len(fields) < 10 || fields[0] != mountID {
			continue
		}
		for i := 6; i+1 < len(fields); i++ {
			if fields[i] == "-" && fields[i+1] == "cgroup2" && fields[3] == "/" && fields[4] == "/sys/fs/cgroup" {
				return nil
			}
		}
	}
	return fmt.Errorf("cgroup hierarchy root unknown")
}
