package podcgroup

import (
	"fmt"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

// hierarchy pins the cgroup mount. All subsequent walks stay below this FD.
type hierarchy struct{ root *os.File }

func openHierarchy(mount string) (*hierarchy, error) {
	fd, err := unix.Open(mount, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	root := os.NewFile(uintptr(fd), mount)
	var stat unix.Statfs_t
	if err = unix.Fstatfs(fd, &stat); err != nil || stat.Type != unix.CGROUP2_SUPER_MAGIC {
		root.Close()
		if err == nil {
			err = fmt.Errorf("%s is not cgroup v2", mount)
		}
		return nil, err
	}
	return &hierarchy{root: root}, nil
}

func (fs *hierarchy) Close() error { return fs.root.Close() }

func (fs *hierarchy) open(name string) (*os.File, error) {
	if fs == nil || fs.root == nil || !cleanCgroupPath(name) {
		return nil, fmt.Errorf("invalid cgroup path %q", name)
	}
	relative := strings.TrimPrefix(name, "/")
	if relative == "" {
		relative = "."
	}
	fd, err := unix.Openat2(int(fs.root.Fd()), relative, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func (fs *hierarchy) inspect(name string) (CGIdentity, error) {
	fd, err := fs.open(name)
	if err != nil {
		return CGIdentity{}, err
	}
	defer fd.Close()
	return cgroupIdentity(fd)
}

func cgroupIdentity(fd *os.File) (CGIdentity, error) {
	var stat unix.Stat_t
	var filesystem unix.Statfs_t
	if err := unix.Fstat(int(fd.Fd()), &stat); err != nil {
		return CGIdentity{}, err
	}
	if err := unix.Fstatfs(int(fd.Fd()), &filesystem); err != nil {
		return CGIdentity{}, err
	}
	if filesystem.Type != unix.CGROUP2_SUPER_MAGIC || stat.Mode&unix.S_IFMT != unix.S_IFDIR {
		return CGIdentity{}, fmt.Errorf("not a cgroup v2 directory")
	}
	handle, mount, err := unix.NameToHandleAt(int(fd.Fd()), "", unix.AT_EMPTY_PATH)
	if err != nil {
		return CGIdentity{}, fmt.Errorf("cgroup handle: %w", err)
	}
	identity := CGIdentity{Device: uint64(stat.Dev), Inode: stat.Ino, MountID: mount, HandleType: handle.Type(), Handle: append([]byte(nil), handle.Bytes()...)}
	if !identity.valid() {
		return CGIdentity{}, fmt.Errorf("incomplete cgroup identity")
	}
	return identity, nil
}
