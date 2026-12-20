package fsguard

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// Ordinary filesystem operations at the guarded unlink boundary. Directory
// ownership and process proofs remain the lifecycle caller's responsibility.
type Operations interface {
	Fstatat(int, string, *unix.Stat_t, int) error
	Unlinkat(int, string, int) error
}

type realSocketFiles struct{}

func (realSocketFiles) Fstatat(fd int, name string, stat *unix.Stat_t, flags int) error {
	return unix.Fstatat(fd, name, stat, flags)
}

func (realSocketFiles) Unlinkat(fd int, name string, flags int) error {
	return unix.Unlinkat(fd, name, flags)
}

func OrReal(files Operations) Operations {
	if files == nil {
		return realSocketFiles{}
	}
	return files
}

func Refusal(cause error, reason string) error {
	return fmt.Errorf("%w: %s", cause, reason)
}

func SocketRefusal(actual, expected Identity, cause error) error {
	if actual.Mode&unix.S_IFMT != unix.S_IFSOCK || expected.Mode&unix.S_IFMT != unix.S_IFSOCK {
		return Refusal(cause, "not_socket")
	}
	if !IsPrivateSocket(actual) || !IsPrivateSocket(expected) {
		return Refusal(cause, "not_private")
	}
	if actual.Device != expected.Device {
		return Refusal(cause, "device_mismatch")
	}
	if actual.Inode != expected.Inode {
		return Refusal(cause, "inode_mismatch")
	}
	return nil
}

func DirectoryRefusal(actual, expected Identity, cause error) error {
	if !IsPrivateDirectory(actual) || !IsPrivateDirectory(expected) {
		return Refusal(cause, "not_private")
	}
	if actual.Device != expected.Device {
		return Refusal(cause, "device_mismatch")
	}
	if actual.Inode != expected.Inode {
		return Refusal(cause, "inode_mismatch")
	}
	return nil
}

// unlinkObserver tells onUnlinked the name of each entry it unlinked (flags 0)
// without error. Used only for exact endpoint cleanup: it observes the unlink
// itself, before callers normalize ENOENT or proceed to directory or record
// cleanup.
type unlinkObserver struct {
	Operations
	onUnlinked func(name string)
}

// Observed is files (or the real operations) observed by
// onUnlinked; nil onUnlinked observes nothing.
func Observed(files Operations, onUnlinked func(name string)) Operations {
	files = OrReal(files)
	if onUnlinked == nil {
		return files
	}
	return unlinkObserver{Operations: files, onUnlinked: onUnlinked}
}

func (f unlinkObserver) Unlinkat(fd int, name string, flags int) error {
	err := f.Operations.Unlinkat(fd, name, flags)
	if err != nil || flags != 0 {
		return err
	}
	f.onUnlinked(name)
	return nil
}
