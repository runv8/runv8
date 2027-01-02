package wiring

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"golang.org/x/sys/unix"
)

func checkInstallMounts(hierarchy int, candidates []installPath) error {
	const cgroupMount = supervisor.CgroupMountPath
	identity, err := supervisor.CgroupDirectoryID(hierarchy)
	if err != nil {
		return err
	}
	proc, err := openAbsoluteDirectoryNoFollow("/proc")
	if err != nil {
		return err
	}
	defer unix.Close(proc)
	var fs unix.Statfs_t
	if err := unix.Fstatfs(proc, &fs); err != nil {
		return err
	}
	if fs.Type != unix.PROC_SUPER_MAGIC {
		return errors.New("/proc is not procfs")
	}
	// The procfs self link provides the PID as seen by this procfs. Require
	// it to agree with getpid so that the PID 1 view is the local system's.
	pid := strconv.Itoa(os.Getpid())
	link := make([]byte, len(pid)+1)
	n, err := unix.Readlinkat(proc, "self", link)
	if err != nil {
		return fmt.Errorf("read /proc/self: %w", err)
	}
	if string(link[:n]) != pid {
		return errors.New("/proc does not expose the installer's PID namespace")
	}
	self, err := supervisor.OpenCgroupAt(proc, pid, unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	defer unix.Close(self)
	if err := checkInstallMountView(self, hierarchy, identity, candidates); err != nil {
		return fmt.Errorf("installer mount view: %w", err)
	}
	init, err := supervisor.OpenCgroupAt(proc, "1", unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	defer unix.Close(init)
	// Follow procfs's root magic link intentionally to open the hierarchy
	// in PID 1's mount tree. Reject symlinks within that root.
	initRoot, err := unix.Openat(init, "root", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open PID 1 root: %w", err)
	}
	defer unix.Close(initRoot)
	initHierarchy, err := unix.Openat2(initRoot, strings.TrimPrefix(cgroupMount, "/"), &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return fmt.Errorf("open PID 1 cgroup hierarchy: %w", err)
	}
	defer unix.Close(initHierarchy)
	initID, err := supervisor.CgroupDirectoryID(initHierarchy)
	if err != nil {
		return err
	}
	if initID != identity {
		return errors.New("PID 1 and the installer see different cgroup v2 hierarchy roots")
	}
	if err := checkInstallMountView(init, initHierarchy, identity, candidates); err != nil {
		return fmt.Errorf("PID 1 mount view: %w", err)
	}
	return nil
}

func checkInstallMountView(procPID, hierarchy int, identity supervisor.CgroupID, candidates []installPath) error {
	const cgroupMount = supervisor.CgroupMountPath
	var stat unix.Statx_t
	if err := unix.Statx(hierarchy, "", unix.AT_EMPTY_PATH, unix.STATX_MNT_ID, &stat); err != nil {
		return err
	}
	if stat.Mask&unix.STATX_MNT_ID == 0 {
		return errors.New("kernel did not identify the mount")
	}
	device := fmt.Sprintf("%d:%d", unix.Major(identity.Device), unix.Minor(identity.Device))
	mountID := strconv.FormatUint(stat.Mnt_id, 10)
	fd, err := supervisor.OpenCgroupAt(procPID, "mountinfo", unix.O_RDONLY|unix.O_NONBLOCK)
	if err != nil {
		return err
	}
	mountinfo := os.NewFile(uintptr(fd), "mountinfo")
	defer mountinfo.Close()
	if err := fsguard.CheckKernelDataFile(fd, unix.PROC_SUPER_MAGIC); err != nil {
		return err
	}
	data, err := io.ReadAll(mountinfo)
	if err != nil {
		return err
	}
	if len(data) == 0 || data[len(data)-1] != '\n' {
		return errors.New("incomplete mountinfo")
	}
	hierarchyFound := false
	seen := make(map[uint64]bool)
	for line := range strings.SplitSeq(string(data[:len(data)-1]), "\n") {
		// proc_pid_mountinfo(5): six fields before optional tags, the
		// separator, filesystem type, source and superblock options.
		fields := strings.Split(line, " ")
		if len(fields) < 10 || fields[len(fields)-4] != "-" || strings.Contains(line, "  ") {
			return errors.New("invalid mountinfo record")
		}
		id, idErr := strconv.ParseUint(fields[0], 10, 64)
		_, parentErr := strconv.ParseUint(fields[1], 10, 64)
		major, minor, hasDevice := strings.Cut(fields[2], ":")
		_, majorErr := strconv.ParseUint(major, 10, 32)
		_, minorErr := strconv.ParseUint(minor, 10, 32)
		if idErr != nil || id == 0 || seen[id] || parentErr != nil || !hasDevice || majorErr != nil || minorErr != nil {
			return errors.New("invalid mountinfo identity")
		}
		seen[id] = true
		point := supervisor.UnescapeMountField(fields[4])
		if fields[3] == "" || !validManagerOptionPath(point) || fields[5] == "" || fields[len(fields)-1] == "" {
			return errors.New("invalid mountinfo path or options")
		}
		if fields[0] == mountID {
			// Other root fields can be filesystem-specific, for example
			// net:[...] in nsfs when a CNI mounts a network namespace.
			root := supervisor.UnescapeMountField(fields[3])
			if root != "/" || point != cgroupMount || fields[2] != device || fields[len(fields)-3] != "cgroup2" {
				return errors.New("mount does not expose the cgroup v2 hierarchy root")
			}
			hierarchyFound = true
			continue
		}
		if point == cgroupMount {
			return fmt.Errorf("another mount covers %s: %w", point, unix.EXDEV)
		}
		member, below := strings.CutPrefix(point, cgroupMount)
		if !below || !strings.HasPrefix(member, "/") {
			continue
		}
		for _, candidate := range candidates {
			if candidate.overlaps(member) {
				return fmt.Errorf("mount %q overlaps a candidate unit cgroup: %w", point, unix.EXDEV)
			}
		}
	}
	if !hierarchyFound {
		return errors.New("mountinfo did not identify the cgroup v2 hierarchy root")
	}
	return nil
}
