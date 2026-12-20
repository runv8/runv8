package placement

import (
	"encoding/hex"
	"os"
	"path/filepath"

	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/privatedir"
	"golang.org/x/sys/unix"
)

// ReclaimStoppedGatewayTaskResources removes only resources pinned to the
// stopped assignment. The caller holds the sandbox ownership lock and then the
// sandbox publication lock; the recorded proof that the assignment's gateway
// invocation ended is read here, and no gateway exclusion is needed to use it.
// It never removes the assignment.
func ReclaimStoppedGatewayTaskResources(path, root, instance string, publication *os.File, lockFD int, assignment SandboxAssignment) error {
	if assignment.SocketPath != filepath.Join(filepath.Dir(root), "runv8-gw-"+instance, "manager.sock") {
		return unix.EINVAL
	}
	raw, err := hex.DecodeString(assignment.GatewayGeneration)
	if err != nil || len(raw) != 16 {
		return unix.EINVAL
	}
	var invocation [16]byte
	copy(invocation[:], raw)
	if err := LoadGatewayStopEvidence(path, root, instance, invocation); err != nil {
		return err
	}
	if err := checkTaskPublicationLock(path, root, assignment.SandboxID, publication); err != nil {
		return err
	}
	records, name, err := sandboxLockDir(path, root, assignment.SandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(records)
	if err := checkSandboxLock(records, name, lockFD); err != nil {
		return err
	}
	current, err := loadSandboxAssignment(records, assignment.SandboxID, nil, nil)
	if err != nil {
		return err
	}
	if current != assignment {
		return unix.ESTALE
	}
	parent, err := privatedir.Open(filepath.Join(root, "task-services"), root)
	if err == unix.ENOENT {
		return ReclaimSandboxTaskDirectory(path, root, lockFD, assignment)
	}
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	directory, err := unix.Openat(parent, assignment.SandboxID, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err == unix.ENOENT {
		return ReclaimSandboxTaskDirectory(path, root, lockFD, assignment)
	}
	if err != nil {
		return err
	}
	defer unix.Close(directory)
	var named unix.Stat_t
	err = unix.Fstatat(directory, "task.sock", &named, unix.AT_SYMLINK_NOFOLLOW)
	if err == unix.ENOENT {
		return ReclaimSandboxTaskDirectory(path, root, lockFD, assignment)
	}
	if err != nil {
		return err
	}
	// The complete directory, probe and record pins are checked before any
	// unlink. A live name without its own durable socket pin is not adopted.
	checkedRecords, checkedParent, checkedDirectory, err := openPinnedTaskSocketDirectory(path, root, lockFD, assignment)
	if err != nil {
		return err
	}
	defer unix.Close(checkedRecords)
	defer unix.Close(checkedParent)
	defer unix.Close(checkedDirectory)
	socket, err := readTaskSocketPin(checkedRecords, assignment.SandboxID+".task-socket-pin")
	if err != nil {
		return err
	}
	if socket.AssignmentID != assignment.AssignmentID || socket.GatewayGeneration != assignment.GatewayGeneration {
		return unix.ESTALE
	}
	var stage unix.Stat_t
	if err := unix.Fstatat(checkedParent, ".sandbox-"+assignment.AssignmentID, &stage, unix.AT_SYMLINK_NOFOLLOW); err != unix.ENOENT {
		if err != nil {
			return err
		}
		return unix.ESTALE
	}
	entries, err := preparedDirectoryEntries(checkedDirectory)
	if err != nil {
		return err
	}
	if len(entries) != 2 {
		return unix.ESTALE
	}
	hasSocket, hasProbe := false, false
	for _, entry := range entries {
		hasSocket = hasSocket || entry.Name() == "task.sock"
		hasProbe = hasProbe || entry.Name() == "rootfs-probe" && entry.IsDir()
	}
	if !hasSocket || !hasProbe {
		return unix.ESTALE
	}
	probe, err := unix.Openat(checkedDirectory, "rootfs-probe", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(probe)
	probeEntries, err := preparedDirectoryEntries(probe)
	if err != nil {
		return err
	}
	if len(probeEntries) != 0 {
		return unix.ESTALE
	}
	if err := verifyTaskSocketDirectoryPath(root, checkedParent, checkedDirectory, assignment.SandboxID); err != nil {
		return err
	}
	if err := unix.Fstatat(checkedDirectory, "task.sock", &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if fsguard.PinOf(fsguard.IdentityFromStat(&named)) != socket.Socket {
		return unix.ESTALE
	}
	if err := unix.Unlinkat(checkedDirectory, "task.sock", 0); err != nil {
		return err
	}
	if err := unix.Fsync(checkedDirectory); err != nil {
		return err
	}
	return ReclaimSandboxTaskDirectory(path, root, lockFD, assignment)
}

// ReclaimSandboxTaskDirectory requires the publication and ownership locks and
// proof that all task service writers have ended. Unknown entries are retained.
func ReclaimSandboxTaskDirectory(path, root string, lockFD int, assignment SandboxAssignment) error {
	records, name, err := sandboxLockDir(path, root, assignment.SandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(records)
	if err := checkSandboxLock(records, name, lockFD); err != nil {
		return err
	}
	current, err := loadSandboxAssignment(records, assignment.SandboxID, nil, nil)
	if err != nil {
		return err
	}
	if current != assignment {
		return unix.ESTALE
	}
	reservationName := assignment.SandboxID + ".task-directory-reservation"
	pinsName := assignment.SandboxID + ".task-directory-pins"
	socketName := assignment.SandboxID + ".task-socket-pin"
	var before [3]unix.Stat_t
	for i, name := range []string{reservationName, pinsName, socketName} {
		err := unix.Fstatat(records, name, &before[i], unix.AT_SYMLINK_NOFOLLOW)
		if err != nil && err != unix.ENOENT {
			return err
		}
	}
	r, rerr := readTaskDirectoryReservation(records, reservationName)
	pins, perr := readTaskDirectoryPins(records, pinsName)
	socket, serr := readTaskSocketPin(records, socketName)
	for _, err := range []error{rerr, perr, serr} {
		if err != nil && err != unix.ENOENT {
			return err
		}
	}
	if rerr == nil && (r.AssignmentID != assignment.AssignmentID || r.GatewayGeneration != assignment.GatewayGeneration) ||
		perr == nil && (pins.AssignmentID != assignment.AssignmentID || pins.GatewayGeneration != assignment.GatewayGeneration) ||
		serr == nil && (socket.AssignmentID != assignment.AssignmentID || socket.GatewayGeneration != assignment.GatewayGeneration) {
		return unix.ESTALE
	}
	if rerr == unix.ENOENT && (perr == nil || serr == nil) {
		return unix.ESTALE
	}
	parent, err := privatedir.Open(filepath.Join(root, "task-services"), root)
	if err == unix.ENOENT && rerr == unix.ENOENT {
		return unix.Fsync(records)
	}
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	if rerr == nil {
		pin, err := preparedDirectoryPin(parent)
		if err != nil {
			return err
		}
		if pin != (fsguard.Pin{Device: r.ParentDevice, Inode: r.ParentInode, UID: r.ParentUID, Mode: r.ParentMode}) {
			return unix.ESTALE
		}
	}
	stage := ".sandbox-" + assignment.AssignmentID
	var st unix.Stat_t
	stageErr := unix.Fstatat(parent, stage, &st, unix.AT_SYMLINK_NOFOLLOW)
	finalErr := unix.Fstatat(parent, assignment.SandboxID, &st, unix.AT_SYMLINK_NOFOLLOW)
	for _, err := range []error{stageErr, finalErr} {
		if err != nil && err != unix.ENOENT {
			return err
		}
	}
	if stageErr == nil && finalErr == nil || rerr == unix.ENOENT && (stageErr == nil || finalErr == nil) || perr == unix.ENOENT && (stageErr == nil || finalErr == nil) {
		return unix.ESTALE
	}
	if stageErr == nil || finalErr == nil {
		name := stage
		if finalErr == nil {
			name = assignment.SandboxID
		}
		if err := reclaimTaskDirectory(parent, name, pins, perr == nil); err != nil {
			return err
		}
	}
	if err := unix.Fsync(parent); err != nil {
		return err
	}
	for _, entry := range []struct {
		name     string
		present  bool
		original unix.Stat_t
	}{{socketName, serr == nil, before[2]}, {pinsName, perr == nil, before[1]}, {reservationName, rerr == nil, before[0]}} {
		if entry.present {
			var current unix.Stat_t
			if err := unix.Fstatat(records, entry.name, &current, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				return err
			}
			if current.Dev != entry.original.Dev || current.Ino != entry.original.Ino || current.Mode != entry.original.Mode || current.Uid != entry.original.Uid || current.Nlink != entry.original.Nlink {
				return unix.ESTALE
			}
			if err := unix.Unlinkat(records, entry.name, 0); err != nil {
				return err
			}
			if err := unix.Fsync(records); err != nil {
				return err
			}
		}
	}
	return unix.Fsync(records)
}

func reclaimTaskDirectory(parent int, name string, pins taskDirectoryPins, pinned bool) error {
	dir, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	dirPin, err := preparedDirectoryPin(dir)
	if err != nil {
		return err
	}
	if pinned && dirPin != pins.Directory {
		return unix.ESTALE
	}
	entries, err := preparedDirectoryEntries(dir)
	if err != nil {
		return err
	}
	if len(entries) > 1 || len(entries) == 1 && (entries[0].Name() != "rootfs-probe" || !entries[0].IsDir()) {
		return unix.ESTALE
	}
	if len(entries) == 1 {
		probe, err := unix.Openat(dir, "rootfs-probe", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		defer unix.Close(probe)
		probePin, err := preparedDirectoryPin(probe)
		if err != nil {
			return err
		}
		if pinned && probePin != pins.Probe {
			return unix.ESTALE
		}
		entries, err := preparedDirectoryEntries(probe)
		if err != nil {
			return err
		}
		if len(entries) != 0 {
			return unix.ESTALE
		}
		if err := reclaimTaskName(parent, name, dirPin); err != nil {
			return err
		}
		if err := reclaimTaskName(dir, "rootfs-probe", probePin); err != nil {
			return err
		}
		if err := unix.Unlinkat(dir, "rootfs-probe", unix.AT_REMOVEDIR); err != nil {
			return err
		}
	}
	if err := unix.Fsync(dir); err != nil {
		return err
	}
	if err := reclaimTaskName(parent, name, dirPin); err != nil {
		return err
	}
	return unix.Unlinkat(parent, name, unix.AT_REMOVEDIR)
}

func reclaimTaskName(parent int, name string, pin fsguard.Pin) error {
	var st unix.Stat_t
	if err := unix.Fstatat(parent, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if fsguard.PinOf(fsguard.IdentityFromStat(&st)) != pin {
		return unix.ESTALE
	}
	return nil
}

// SandboxTaskRecordsAbsent checks for retained records before stale assignment removal.
func SandboxTaskRecordsAbsent(path, root, sandboxID string) error {
	dir, _, err := sandboxLockDir(path, root, sandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	for _, suffix := range []string{".task-directory-reservation", ".task-directory-pins", ".task-socket-pin"} {
		var st unix.Stat_t
		err := unix.Fstatat(dir, sandboxID+suffix, &st, unix.AT_SYMLINK_NOFOLLOW)
		if err == nil {
			return unix.ESTALE
		}
		if err != unix.ENOENT {
			return err
		}
	}
	return nil
}
