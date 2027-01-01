//go:build linux && amd64

// The copy of the config file in a runtime directory. A Manager that is not a
// Gateway publishes there the bytes it has judged, and a Gateway reads the copy
// of its placement Manager instead of a config file of its own.

package settings

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// PublishCopy puts content in the runtime directory open as directoryFD
// under name, mode 0600: written under stagingName and
// renamed, so that a reader sees one whole copy. What a start that was cut off
// left at the staging name is removed first. A failure leaves an earlier copy as
// it was.
func PublishCopy(directoryFD int, name, stagingName string, content []byte) error {
	if err := unix.Unlinkat(directoryFD, stagingName, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return &os.PathError{Op: "remove", Path: stagingName, Err: err}
	}
	fd, err := unix.Openat(directoryFD, stagingName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return &os.PathError{Op: "create", Path: stagingName, Err: err}
	}
	file := os.NewFile(uintptr(fd), stagingName)
	// The umask does not decide its mode.
	err = file.Chmod(0o600)
	if err == nil {
		_, err = file.Write(content)
	}
	err = errors.Join(err, file.Close())
	if err == nil {
		if renameErr := unix.Renameat(directoryFD, stagingName, directoryFD, name); renameErr != nil {
			err = &os.LinkError{Op: "rename", Old: stagingName, New: name, Err: renameErr}
		}
	}
	if err != nil {
		_ = unix.Unlinkat(directoryFD, stagingName, 0)
	}
	return err
}

// ReadCopy reads the copy in the placement Manager's runtime directory,
// open as directoryFD, whose pathname is directory. A Gateway starts with no
// other values than the copy's, so it does not start without one.
func ReadCopy(directoryFD int, directory, name string) (File, error) {
	path := filepath.Join(directory, name)
	fd, err := unix.Openat(directoryFD, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) {
		return File{}, fmt.Errorf("%w: there is none: the placement Manager publishes it when it starts, so restart runv8-manager", ErrInvalidConfigFile)
	}
	if err != nil {
		return File{}, &os.PathError{Op: "open", Path: path, Err: err}
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	return readOpenConfig(file, path)
}
