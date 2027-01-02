package fsguard

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

// All allocation names are single trusted components beneath an already
// walked directory. The returned FD owns the privacy check and pin source.
func MakePrivateDirectoryAt(parent int, name string) (int, error) {
	if !ValidID(name) {
		return -1, api.ErrInvalidConfig
	}
	if err := unix.Mkdirat(parent, name, 0o700); err != nil && !errors.Is(err, unix.EEXIST) {
		return -1, err
	}
	fd, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return -1, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	if !IsPrivateDirectory(IdentityFromStat(&st)) {
		_ = unix.Close(fd)
		return -1, api.ErrUncertainCleanup
	}
	return fd, nil
}

func ValidatePrivateDirectory(path string) error {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || resolved != path {
		return api.ErrInvalidConfig
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0o700 {
		return api.ErrInvalidConfig
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || uint32(stat.Uid) != uint32(os.Geteuid()) {
		return api.ErrInvalidConfig
	}
	return nil
}
