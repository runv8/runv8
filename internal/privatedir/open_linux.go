// Package privatedir opens an owned runtime directory without following any
// symlink in its ancestors. The caller owns the returned close-on-exec FD.
package privatedir

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// Open walks path from /. Every directory from privateRoot through path must
// belong to the effective UID and have exactly mode 0700. Outer ancestors
// need only be directories: /tmp, for example, is deliberately shared.
func Open(path, privateRoot string) (int, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || strings.IndexByte(path, 0) >= 0 ||
		!filepath.IsAbs(privateRoot) || filepath.Clean(privateRoot) != privateRoot || privateRoot == "/" ||
		(path != privateRoot && !strings.HasPrefix(path, privateRoot+"/")) {
		return -1, unix.EINVAL
	}
	flags := unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Open("/", flags, 0)
	if err != nil {
		return -1, err
	}
	current := ""
	for _, component := range strings.Split(strings.TrimPrefix(path, "/"), "/") {
		next, err := unix.Openat(fd, component, flags, 0)
		_ = unix.Close(fd)
		if err != nil {
			return -1, err
		}
		fd = next
		current += "/" + component
		if current == privateRoot || strings.HasPrefix(current, privateRoot+"/") {
			var stat unix.Stat_t
			if err := unix.Fstat(fd, &stat); err != nil {
				_ = unix.Close(fd)
				return -1, err
			}
			if stat.Mode&unix.S_IFMT != unix.S_IFDIR || stat.Mode&0o7777 != 0o700 || stat.Uid != uint32(os.Geteuid()) {
				_ = unix.Close(fd)
				return -1, fmt.Errorf("%w: not_private", unix.EPERM)
			}
		}
	}
	return fd, nil
}
