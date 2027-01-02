package fsguard

import (
	"errors"
	"fmt"
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

// ChmodPinnedSocket sets mode 0600 through the procfs link to fd, which also
// works on Linux kernels without fchmodat2. The caller passes the trusted
// /proc/self/fd directory and keeps fd open on the verified socket in pinned.
func ChmodPinnedSocket(procFDDir string, fd int, pinned unix.Stat_t) error {
	dirFD, err := unix.Open(procFDDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return fmt.Errorf("open process descriptor directory: %w", err)
	}
	defer unix.Close(dirFD)
	var fs unix.Statfs_t
	if err := unix.Fstatfs(dirFD, &fs); err != nil || uint64(fs.Type) != unix.PROC_SUPER_MAGIC {
		if err == nil {
			err = errors.New("process descriptor directory is not procfs")
		}
		return err
	}
	if err := unix.Fchmodat(dirFD, strconv.Itoa(fd), 0o600, 0); err != nil {
		return err
	}
	var after unix.Stat_t
	if err := unix.Fstat(fd, &after); err != nil {
		return fmt.Errorf("inspect pinned socket after chmod: %w", err)
	}
	if after.Dev != pinned.Dev || after.Ino != pinned.Ino || after.Mode&unix.S_IFMT != unix.S_IFSOCK ||
		after.Uid != uint32(os.Geteuid()) || after.Mode&0o7777 != 0o600 {
		return errors.New("pinned socket did not become a private socket")
	}
	return nil
}
