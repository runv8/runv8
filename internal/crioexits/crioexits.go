// Package crioexits tells CRI-O that a container ended as conmon does, with an
// empty file named after the container in CRI-O's exits directory.
package crioexits

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// CheckDir refuses an exits directory outside /run, where a file system could
// make the Manager wait, and one below a runtime directory of runv8, which a
// service empties when it starts.
func CheckDir(dir string) error {
	path, ok := strings.CutPrefix(strings.TrimPrefix(dir, "/var"), "/run/")
	if !ok || filepath.Clean(dir) != dir || strings.HasPrefix(path, "runv8") {
		return errors.New("CRI-O's exits directory must be a clean path in /run, outside the directories of runv8")
	}
	return nil
}

// Leave leaves the file of the container id in dir.
func Leave(dir, id string) error {
	file, err := os.OpenFile(filepath.Join(dir, id), os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	return file.Close()
}

// LeaveUnserved leaves in dir the file of each container whose bundle, below
// bundleRoot, names a task socket of runv8 that no process holds any more. It
// asks with a datagram socket, which cannot connect to a task socket: the
// kernel answers EPROTOTYPE where a process holds it, and the service sees
// nothing; ECONNREFUSED where only its file is left; ENOENT where that is gone
// too. Any other answer leaves no file: a container that runs must not be
// called ended. One that cannot be left does not keep the others from being.
func LeaveUnserved(bundleRoot, dir string) error {
	if err := CheckDir(dir); err != nil {
		return err
	}
	bundles, err := os.ReadDir(bundleRoot)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	probe, err := unix.Socket(unix.AF_UNIX, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("probe socket: %w", err)
	}
	defer unix.Close(probe)
	var failed error
	for _, bundle := range bundles {
		address, err := os.ReadFile(filepath.Join(bundleRoot, bundle.Name(), "userdata", "address"))
		socket, ok := strings.CutPrefix(string(address), "unix://")
		if err != nil || !ok || !strings.HasPrefix(socket, "/run/runv8") {
			continue
		}
		err = unix.Connect(probe, &unix.SockaddrUnix{Name: socket})
		if !errors.Is(err, unix.ECONNREFUSED) && !errors.Is(err, unix.ENOENT) {
			continue
		}
		if err := Leave(dir, bundle.Name()); err != nil && failed == nil {
			failed = err
		}
	}
	return failed
}
