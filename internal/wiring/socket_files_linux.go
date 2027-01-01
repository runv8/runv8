//go:build linux && amd64

package wiring

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

type managerSocketFileOperations interface {
	Fstatat(int, string, *unix.Stat_t, int) error
	Unlinkat(int, string, int) error
}
type realManagerSocketFiles struct{}

func (realManagerSocketFiles) Fstatat(fd int, name string, stat *unix.Stat_t, flags int) error {
	return unix.Fstatat(fd, name, stat, flags)
}
func (realManagerSocketFiles) Unlinkat(fd int, name string, flags int) error {
	return unix.Unlinkat(fd, name, flags)
}
func (o *managerControlSocketOwner) fileOperations() managerSocketFileOperations {
	if o.socketFiles == nil {
		return realManagerSocketFiles{}
	}
	return o.socketFiles
}

func managerSocketIdentityRefusal(actual unix.Stat_t, want managerControlSocketRecord) error {
	if actual.Mode&unix.S_IFMT != unix.S_IFSOCK {
		return errors.New("refusing manager socket retirement: not_socket")
	}
	if actual.Uid != uint32(os.Geteuid()) || actual.Mode&0o7777 != 0o600 {
		return errors.New("refusing manager socket retirement: not_private")
	}
	if actual.Dev != want.SocketDevice {
		return errors.New("refusing manager socket retirement: device_mismatch")
	}
	if actual.Ino != want.SocketInode {
		return errors.New("refusing manager socket retirement: inode_mismatch")
	}
	return nil
}
