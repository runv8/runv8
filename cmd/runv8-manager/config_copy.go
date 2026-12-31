//go:build linux && amd64

// The copy of the config file in a runtime directory. A Manager that is not a
// Gateway publishes there the bytes it has judged, and a Gateway reads the copy
// of its placement Manager instead of a config file of its own.

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// publishConfigCopy puts content in the runtime directory open as directoryFD
// under configCopyName, mode 0600: written under configCopyStagingName and
// renamed, so that a reader sees one whole copy. What a start that was cut off
// left at the staging name is removed first. A failure leaves an earlier copy as
// it was.
func publishConfigCopy(directoryFD int, content []byte) error {
	if err := unix.Unlinkat(directoryFD, configCopyStagingName, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return &os.PathError{Op: "remove", Path: configCopyStagingName, Err: err}
	}
	fd, err := unix.Openat(directoryFD, configCopyStagingName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return &os.PathError{Op: "create", Path: configCopyStagingName, Err: err}
	}
	file := os.NewFile(uintptr(fd), configCopyStagingName)
	// The umask does not decide its mode.
	err = file.Chmod(0o600)
	if err == nil {
		_, err = file.Write(content)
	}
	err = errors.Join(err, file.Close())
	if err == nil {
		if renameErr := unix.Renameat(directoryFD, configCopyStagingName, directoryFD, configCopyName); renameErr != nil {
			err = &os.LinkError{Op: "rename", Old: configCopyStagingName, New: configCopyName, Err: renameErr}
		}
	}
	if err != nil {
		_ = unix.Unlinkat(directoryFD, configCopyStagingName, 0)
	}
	return err
}

// readConfigCopy reads the copy in the placement Manager's runtime directory,
// open as directoryFD, whose pathname is directory. A Gateway starts with no
// other values than the copy's, so it does not start without one.
func readConfigCopy(directoryFD int, directory string) (configFile, error) {
	path := filepath.Join(directory, configCopyName)
	fd, err := unix.Openat(directoryFD, configCopyName, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) {
		return configFile{}, refusedConfigFile(path, fmt.Errorf("%w: there is none: the placement Manager publishes it when it starts, so restart runv8-manager", errInvalidConfigFile))
	}
	if err != nil {
		return configFile{}, refusedConfigFile(path, &os.PathError{Op: "open", Path: path, Err: err})
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	config, err := readOpenConfig(file, path)
	if err != nil {
		return configFile{}, refusedConfigFile(path, err)
	}
	return config, nil
}
