package placement

import "golang.org/x/sys/unix"

// openRecord opens name, a record or lock file of the placement directory open
// as dir. A symlink or a mount over the name is refused: what a mount shows
// there, an older copy of the record included, is not the record. A writer
// that renames onto a mounted name is refused by the kernel (EBUSY, or EEXIST
// where it may not replace), so the record stays as it was until the mount is
// gone. With O_CREAT the file is made with mode 0600.
func openRecord(dir int, name string, flags int) (int, error) {
	// openat2 accepts only path flags for O_PATH. There is no I/O to block.
	if flags&unix.O_PATH == 0 {
		flags |= unix.O_NONBLOCK
	}
	how := unix.OpenHow{
		Flags:   uint64(flags | unix.O_NOFOLLOW | unix.O_CLOEXEC),
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	}
	if flags&unix.O_CREAT != 0 {
		how.Mode = 0o600
	}
	return unix.Openat2(dir, name, &how)
}
