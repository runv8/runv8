package placement

import (
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"golang.org/x/sys/unix"
)

// VerifyPublishedTaskDirectory verifies the assignment and durable pins before
// the caller removes resources. Both sandbox locks remain held throughout.
func VerifyPublishedTaskDirectory(path, runtimeDir string, lockFD int, assignment SandboxAssignment) error {
	reservation, err := LoadSandboxTaskDirectoryReservation(path, runtimeDir, lockFD, assignment)
	if err != nil {
		return err
	}
	records, name, err := sandboxLockDir(path, runtimeDir, assignment.SandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(records)
	if err := checkSandboxLock(records, name, lockFD); err != nil {
		return err
	}
	pins, err := readTaskDirectoryPins(records, assignment.SandboxID+".task-directory-pins")
	if err != nil {
		return err
	}
	if pins.AssignmentID != assignment.AssignmentID || pins.GatewayGeneration != assignment.GatewayGeneration {
		return unix.ESTALE
	}
	parent, err := privatedir.Open(filepath.Join(runtimeDir, "task-services"), runtimeDir)
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	parentPin, err := preparedDirectoryPin(parent)
	if err != nil {
		return err
	}
	if parentPin != (fsguard.Pin{Device: reservation.ParentDevice, Inode: reservation.ParentInode, UID: reservation.ParentUID, Mode: reservation.ParentMode}) {
		return unix.ESTALE
	}
	var st unix.Stat_t
	if err := unix.Fstatat(parent, reservation.DirectoryName(), &st, unix.AT_SYMLINK_NOFOLLOW); err != unix.ENOENT {
		if err != nil {
			return err
		}
		return unix.ESTALE
	}
	if err := verifyTaskDirectoryPins(parent, assignment.SandboxID, pins, false); err != nil && err != unix.ENOENT {
		return err
	}
	return nil
}
