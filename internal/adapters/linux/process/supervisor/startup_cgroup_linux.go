package supervisor

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"golang.org/x/sys/unix"
)

const CgroupMountPath = "/sys/fs/cgroup"

// OpenCgroupAt keeps a lookup on the same mount as the pinned directory.
func OpenCgroupAt(parent int, relative string, flags uint64) (int, error) {
	return unix.Openat2(parent, relative, &unix.OpenHow{
		Flags:   flags | unix.O_CLOEXEC | unix.O_NOFOLLOW,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
}

func OpenCgroupControl(parent int, name string, flags uint64) (*os.File, error) {
	fd, err := OpenCgroupAt(parent, name, flags|unix.O_NONBLOCK)
	if err != nil {
		return nil, err
	}
	if err := fsguard.CheckKernelDataFile(fd, unix.CGROUP2_SUPER_MAGIC); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func CgroupDirectoryID(fd int) (CgroupID, error) {
	var info unix.Stat_t
	if err := unix.Fstat(fd, &info); err != nil {
		return CgroupID{}, err
	}
	if info.Mode&unix.S_IFMT != unix.S_IFDIR || info.Ino == 0 {
		return CgroupID{}, fmt.Errorf("not an identifiable directory")
	}
	var fs unix.Statfs_t
	if err := unix.Fstatfs(fd, &fs); err != nil {
		return CgroupID{}, err
	}
	if fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return CgroupID{}, fmt.Errorf("not a cgroup v2 directory")
	}
	return CgroupID{Device: uint64(info.Dev), Inode: info.Ino}, nil
}

// CgroupMemberPath maps the actual mount of fd to its cgroup hierarchy path.
func CgroupMemberPath(fd int, absolute string) (string, error) {
	if _, err := CgroupDirectoryID(fd); err != nil {
		return "", err
	}
	var info unix.Statx_t
	if err := unix.Statx(fd, "", unix.AT_EMPTY_PATH, unix.STATX_MNT_ID, &info); err != nil {
		return "", err
	}
	if info.Mask&unix.STATX_MNT_ID == 0 {
		return "", fmt.Errorf("kernel did not identify the cgroup mount")
	}
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return "", err
	}
	mountID := strconv.FormatUint(info.Mnt_id, 10)
	for line := range strings.SplitSeq(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 10 || fields[0] != mountID {
			continue
		}
		_, filesystem, found := strings.Cut(line, " - ")
		if !found || !strings.HasPrefix(filesystem, "cgroup2 ") {
			break
		}
		root, mount := UnescapeMountField(fields[3]), UnescapeMountField(fields[4])
		relative, err := filepath.Rel(mount, absolute)
		if err != nil || relative == ".." || strings.HasPrefix(relative, "../") {
			break
		}
		return filepath.Join(root, relative), nil
	}
	return "", fmt.Errorf("cannot map %q to its cgroup v2 hierarchy", absolute)
}

// RejectNestedCgroupMounts also detects a mount that hides a directory or a
// control file which enumeration of the directory could no longer identify.
func RejectNestedCgroupMounts(scopes ...string) error {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 10 {
			continue
		}
		mount := UnescapeMountField(fields[4])
		for _, scope := range scopes {
			if scope != "" && strings.HasPrefix(mount, scope+"/") {
				return fmt.Errorf("unexpected mount %q below cgroup %q: %w", mount, scope, unix.EXDEV)
			}
		}
	}
	return nil
}

func verifyStartupCgroupPath(cfg Config, mount *os.File, want CgroupID) error {
	relative, ok := strings.CutPrefix(cfg.CgroupSubtree, CgroupMountPath+"/")
	if !ok {
		return ErrInvalidConfig
	}
	currentMount, err := openAbsoluteDirectory(CgroupMountPath)
	if err != nil {
		return err
	}
	defer currentMount.Close()
	pinned, err := CgroupDirectoryID(int(mount.Fd()))
	if err != nil {
		return err
	}
	current, err := CgroupDirectoryID(int(currentMount.Fd()))
	if err != nil || current != pinned {
		return fmt.Errorf("cgroup hierarchy path changed: %w", ErrIdentityMismatch)
	}
	fd, err := OpenCgroupAt(int(currentMount.Fd()), relative, unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return err
	}
	got, err := CgroupDirectoryID(fd)
	_ = unix.Close(fd)
	if err != nil || got != want {
		return fmt.Errorf("canonical cgroup path changed: %w", ErrIdentityMismatch)
	}
	if cfg.ConfiguredCgroupPath != cfg.CgroupSubtree {
		alias, err := openAbsoluteDirectory(cfg.ConfiguredCgroupPath)
		if err != nil {
			return err
		}
		defer alias.Close()
		got, err := CgroupDirectoryID(int(alias.Fd()))
		if err != nil || got != want {
			return fmt.Errorf("configured cgroup path changed: %w", ErrIdentityMismatch)
		}
	}
	return nil
}
