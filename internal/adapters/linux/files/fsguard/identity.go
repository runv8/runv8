package fsguard

import (
	"os"

	"golang.org/x/sys/unix"
)

type Identity struct {
	Path   string
	Device uint64
	Inode  uint64
	UID    uint32
	Mode   uint32
}

func IdentityFromStat(stat *unix.Stat_t) Identity {
	if stat == nil {
		return Identity{}
	}
	return Identity{Device: uint64(stat.Dev), Inode: stat.Ino, UID: stat.Uid, Mode: uint32(stat.Mode)}
}

func SameIdentity(left, right Identity) bool {
	return left.Device == right.Device && left.Inode == right.Inode && left.UID == right.UID && left.Mode == right.Mode
}

func IsPrivateDirectory(identity Identity) bool {
	return identity.Mode&unix.S_IFMT == unix.S_IFDIR && identity.Mode&0o7777 == DirectoryMode &&
		identity.UID == uint32(os.Geteuid())
}

func IsPrivateSocket(identity Identity) bool {
	return identity.Mode&unix.S_IFMT == unix.S_IFSOCK && identity.Mode&0o7777 == SocketMode &&
		identity.UID == uint32(os.Geteuid())
}

type Pin struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
	UID    uint32 `json:"uid"`
	Mode   uint32 `json:"mode"`
}

func PinOf(identity Identity) Pin {
	return Pin{Device: identity.Device, Inode: identity.Inode, UID: identity.UID, Mode: identity.Mode}
}

func (pin Pin) At(path string) Identity {
	return Identity{Path: path, Device: pin.Device, Inode: pin.Inode, UID: pin.UID, Mode: pin.Mode}
}

const (
	DirectoryMode = 0o700
	SocketMode    = 0o600
)
