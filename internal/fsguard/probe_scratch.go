package fsguard

import (
	"errors"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

// RemoveProbeScratch empties the directory probe, which the caller has opened
// and identified as the scratch parent of rootfs probes, of what they left
// there. Nothing is removed when it holds what no probe makes in it: anything but
// directories with a probe's names. refusal is the answer for that, and for an
// entry below which is not a probe's. A mount is not crossed.
func RemoveProbeScratch(probe int, refusal error) error {
	return removeProbeEntries(probe, refusal, 0)
}

func removeProbeEntries(parent int, refusal error, depth int) error {
	if depth > 256 {
		return refusal
	}
	duplicate, err := unix.FcntlInt(uintptr(parent), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return err
	}
	dir := os.NewFile(uintptr(duplicate), "rootfs probe scratch")
	entries, readErr := dir.ReadDir(-1)
	closeErr := dir.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return err
	}
	if depth == 0 {
		for _, entry := range entries {
			if !entry.IsDir() || !strings.HasPrefix(entry.Name(), ".rootfs-probe-") {
				return refusal
			}
		}
	}
	for _, entry := range entries {
		name := entry.Name()
		var stat unix.Stat_t
		if err := unix.Fstatat(parent, name, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if stat.Uid != uint32(os.Geteuid()) {
			return refusal
		}
		switch stat.Mode & unix.S_IFMT {
		case unix.S_IFDIR:
			child, err := unix.Openat2(parent, name, &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV})
			if err != nil {
				return err
			}
			var opened unix.Stat_t
			if err := unix.Fstat(child, &opened); err != nil || opened.Dev != stat.Dev || opened.Ino != stat.Ino || opened.Uid != stat.Uid {
				_ = unix.Close(child)
				return refusal
			}
			err = removeProbeEntries(child, refusal, depth+1)
			closeErr := unix.Close(child)
			if err := errors.Join(err, closeErr); err != nil {
				return err
			}
			// The name is looked at again after what was below it has gone. A
			// root process could still put another there before the unlink.
			var last unix.Stat_t
			if err := unix.Fstatat(parent, name, &last, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				return err
			}
			if !SameIdentity(IdentityFromStat(&stat), IdentityFromStat(&last)) {
				return refusal
			}
			if err := unix.Unlinkat(parent, name, unix.AT_REMOVEDIR); err != nil {
				return err
			}
		case unix.S_IFREG:
			if stat.Nlink != 1 {
				return refusal
			}
			if err := unix.Unlinkat(parent, name, 0); err != nil {
				return err
			}
		case unix.S_IFCHR:
			if stat.Rdev != 0 || stat.Nlink != 1 {
				return refusal
			}
			if err := unix.Unlinkat(parent, name, 0); err != nil {
				return err
			}
		default:
			return refusal
		}
	}
	return unix.Fsync(parent)
}
