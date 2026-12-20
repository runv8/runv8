//go:build linux && amd64

package rootfs

import "golang.org/x/sys/unix"

// kernelOps is the helper's ordinary syscall boundary.
type kernelOps interface {
	open(string, int) (int, error)
	openat(int, string, int) (int, error)
	fstat(int, *unix.Stat_t) error
	close(int) error
	mknod(string, uint32, int) error
	setxattr(string, string, []byte, int) error
	fsopen(string, int) (int, error)
	fsconfig(int, string, string) error
	fscreate(int) error
	fsmount(int, int, int) (int, error)
}

type linuxOps struct{}

func (linuxOps) open(name string, flags int) (int, error) { return unix.Open(name, flags, 0) }
func (linuxOps) openat(fd int, name string, flags int) (int, error) {
	return unix.Openat(fd, name, flags, 0)
}
func (linuxOps) fstat(fd int, st *unix.Stat_t) error        { return unix.Fstat(fd, st) }
func (linuxOps) close(fd int) error                         { return unix.Close(fd) }
func (linuxOps) fsopen(name string, flags int) (int, error) { return unix.Fsopen(name, flags) }
func (linuxOps) fsconfig(fd int, key, value string) error {
	return unix.FsconfigSetString(fd, key, value)
}
func (linuxOps) fscreate(fd int) error { return unix.FsconfigCreate(fd) }
func (linuxOps) fsmount(fd, flags, attrs int) (int, error) {
	return unix.Fsmount(fd, flags, attrs)
}

func (linuxOps) mknod(name string, mode uint32, dev int) error { return unix.Mknod(name, mode, dev) }
func (linuxOps) setxattr(name, key string, value []byte, flags int) error {
	return unix.Setxattr(name, key, value, flags)
}
