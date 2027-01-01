package placement

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"golang.org/x/sys/unix"
)

type taskSocketPin struct {
	AssignmentID      string      `json:"assignment_id"`
	GatewayGeneration string      `json:"gateway_generation"`
	Socket            fsguard.Pin `json:"socket"`
}

// StoreSandboxTaskSocketPin records the exact task.sock held by socketFD. The
// caller retains the publication and sandbox ownership locks and descriptor
// from bind until the pin is durable.
// A failed sync or a changed pathname can leave a record for a later retry.
func StoreSandboxTaskSocketPin(path, runtimeDir string, publication *os.File, lockFD int, assignment SandboxAssignment, socketFD int) error {
	if err := checkTaskPublicationLock(path, runtimeDir, assignment.SandboxID, publication); err != nil {
		return err
	}
	records, parent, directory, _, err := openPinnedTaskSocketDirectory(path, runtimeDir, lockFD, assignment)
	if err != nil {
		return err
	}
	defer unix.Close(records)
	defer unix.Close(parent)
	defer unix.Close(directory)
	pin, err := verifyTaskSocketFD(directory, socketFD)
	if err != nil {
		return err
	}
	if err := unix.Fsync(directory); err != nil {
		return err
	}
	record := taskSocketPin{AssignmentID: assignment.AssignmentID, GatewayGeneration: assignment.GatewayGeneration, Socket: pin}
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if err := storeTaskPinRecord(records, assignment.SandboxID+".task-socket-pin", ".task-socket-pin-", data); err != nil {
		return err
	}
	if err := verifyTaskSocketDirectoryPath(runtimeDir, parent, directory, assignment.SandboxID); err != nil {
		return err
	}
	current, err := verifyTaskSocketFD(directory, socketFD)
	if err != nil {
		return err
	}
	if current != pin {
		return unix.ESTALE
	}
	return nil
}

// LoadSandboxTaskSocketPin verifies the durable pin against the current socket.
// The caller retains both locks through this call and any action using its result.
func LoadSandboxTaskSocketPin(path, runtimeDir string, publication *os.File, lockFD int, assignment SandboxAssignment) (fsguard.Pin, error) {
	var zero fsguard.Pin
	if err := checkTaskPublicationLock(path, runtimeDir, assignment.SandboxID, publication); err != nil {
		return zero, err
	}
	records, parent, directory, _, err := openPinnedTaskSocketDirectory(path, runtimeDir, lockFD, assignment)
	if err != nil {
		return zero, err
	}
	defer unix.Close(records)
	defer unix.Close(parent)
	defer unix.Close(directory)
	record, err := readTaskSocketPin(records, assignment.SandboxID+".task-socket-pin")
	if err != nil {
		return zero, err
	}
	if record.AssignmentID != assignment.AssignmentID || record.GatewayGeneration != assignment.GatewayGeneration {
		return zero, unix.ESTALE
	}
	fd, err := unix.Openat(directory, "task.sock", unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return zero, err
	}
	defer unix.Close(fd)
	current, err := verifyTaskSocketFD(directory, fd)
	if err != nil {
		return zero, err
	}
	if current != record.Socket {
		return zero, unix.ESTALE
	}
	if err := verifyTaskSocketDirectoryPath(runtimeDir, parent, directory, assignment.SandboxID); err != nil {
		return zero, err
	}
	return current, nil
}

func checkTaskPublicationLock(path, runtimeDir, sandboxID string, publication *os.File) error {
	if publication == nil {
		return unix.EINVAL
	}
	dir, _, err := sandboxLockDir(path, runtimeDir, sandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	return checkSandboxLock(dir, sandboxID+".assignment", int(publication.Fd()))
}

// openPinnedTaskSocketDirectory opens the records, the parent and the task
// directory of the assignment, and returns the pins it has checked them against.
func openPinnedTaskSocketDirectory(path, runtimeDir string, lockFD int, assignment SandboxAssignment) (int, int, int, taskDirectoryPins, error) {
	var none taskDirectoryPins
	reservation, err := LoadSandboxTaskDirectoryReservation(path, runtimeDir, lockFD, assignment)
	if err != nil {
		return -1, -1, -1, none, err
	}
	records, lockName, err := sandboxLockDir(path, runtimeDir, assignment.SandboxID)
	if err != nil {
		return -1, -1, -1, none, err
	}
	parent, directory := -1, -1
	keep := false
	defer func() {
		if !keep {
			unix.Close(records)
			if parent >= 0 {
				unix.Close(parent)
			}
			if directory >= 0 {
				unix.Close(directory)
			}
		}
	}()
	if err := checkSandboxLock(records, lockName, lockFD); err != nil {
		return -1, -1, -1, none, err
	}
	pins, err := readTaskDirectoryPins(records, assignment.SandboxID+".task-directory-pins")
	if err != nil {
		return -1, -1, -1, none, err
	}
	if pins.AssignmentID != assignment.AssignmentID || pins.GatewayGeneration != assignment.GatewayGeneration {
		return -1, -1, -1, none, unix.ESTALE
	}
	parent, err = privatedir.Open(filepath.Join(runtimeDir, "task-services"), runtimeDir)
	if err != nil {
		return -1, -1, -1, none, err
	}
	var stat unix.Stat_t
	if err := unix.Fstat(parent, &stat); err != nil {
		return -1, -1, -1, none, err
	}
	if uint64(stat.Dev) != reservation.ParentDevice || stat.Ino != reservation.ParentInode || stat.Uid != reservation.ParentUID || stat.Mode != reservation.ParentMode {
		return -1, -1, -1, none, unix.ESTALE
	}
	if err := verifyTaskDirectoryPins(parent, assignment.SandboxID, pins, false); err != nil {
		return -1, -1, -1, none, err
	}
	directory, err = unix.Openat(parent, assignment.SandboxID, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, -1, -1, none, err
	}
	actual, err := preparedDirectoryPin(directory)
	if err != nil || actual != pins.Directory {
		return -1, -1, -1, none, unix.ESTALE
	}
	if err := verifyTaskSocketDirectoryPath(runtimeDir, parent, directory, assignment.SandboxID); err != nil {
		return -1, -1, -1, none, err
	}
	keep = true
	return records, parent, directory, pins, nil
}

func verifyTaskSocketDirectoryPath(runtimeDir string, parent, directory int, sandboxID string) error {
	root, err := privatedir.Open(runtimeDir, runtimeDir)
	if err != nil {
		return err
	}
	defer unix.Close(root)
	return verifyTaskSocketDirectoryFDs(root, parent, directory, sandboxID)
}

func verifyTaskSocketDirectoryFDs(root, parent, directory int, sandboxID string) error {
	for _, item := range []struct {
		parent int
		name   string
		fd     int
	}{{root, "task-services", parent}, {parent, sandboxID, directory}} {
		var held, named unix.Stat_t
		if err := unix.Fstat(item.fd, &held); err != nil {
			return err
		}
		if err := unix.Fstatat(item.parent, item.name, &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if !fsguard.IsPrivateDirectory(fsguard.IdentityFromStat(&held)) || !fsguard.SameIdentity(fsguard.IdentityFromStat(&held), fsguard.IdentityFromStat(&named)) {
			return unix.ESTALE
		}
	}
	return nil
}

func verifyTaskSocketFD(directory, socketFD int) (fsguard.Pin, error) {
	var zero fsguard.Pin
	var held, named unix.Stat_t
	if err := unix.Fstat(socketFD, &held); err != nil {
		return zero, err
	}
	if err := unix.Fstatat(directory, "task.sock", &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return zero, err
	}
	identity := fsguard.IdentityFromStat(&held)
	if identity.Inode == 0 || !fsguard.IsPrivateSocket(identity) || !fsguard.SameIdentity(identity, fsguard.IdentityFromStat(&named)) {
		return zero, unix.ESTALE
	}
	return fsguard.PinOf(identity), nil
}

func readTaskSocketPin(dir int, name string) (taskSocketPin, error) {
	var record taskSocketPin
	fd, err := openRecord(dir, name, unix.O_RDONLY)
	if err != nil {
		return record, err
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		return record, err
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFREG || stat.Mode&07777 != 0600 || stat.Uid != 0 || stat.Nlink != 1 || stat.Size <= 0 || stat.Size > 4096 {
		return record, unix.ESTALE
	}
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil {
		return record, err
	}
	if err := json.Unmarshal(data, &record); err != nil {
		return record, err
	}
	canonical, err := json.Marshal(record)
	if err != nil || !bytes.Equal(data, canonical) || record.Socket.Inode == 0 || !fsguard.IsPrivateSocket(record.Socket.At("")) {
		return taskSocketPin{}, unix.ESTALE
	}
	if err := unix.Fsync(dir); err != nil {
		return taskSocketPin{}, err
	}
	return record, nil
}
