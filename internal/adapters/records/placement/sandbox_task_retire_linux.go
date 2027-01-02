package placement

import (
	"os"
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"golang.org/x/sys/unix"
)

// ReclaimStoppedGatewayTaskResources removes only resources pinned to the
// stopped assignment. The caller holds the sandbox ownership lock and then the
// sandbox publication lock; the recorded proof that the assignment's gateway
// invocation ended is read here, and no gateway exclusion is needed to use it.
// It never removes the assignment.
func ReclaimStoppedGatewayTaskResources(path, root, instance string, publication *os.File, lockFD int, assignment SandboxAssignment) error {
	behind, invocation, err := assignment.Gateway(root)
	if err != nil {
		return err
	}
	if behind != instance {
		return unix.EINVAL
	}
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
		return reclaimSandboxTaskDirectory(path, root, lockFD, assignment, true)
	}
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	directory, err := openTaskDirectory(parent, assignment.SandboxID)
	if err == unix.ENOENT {
		return reclaimSandboxTaskDirectory(path, root, lockFD, assignment, true)
	}
	if err != nil {
		return err
	}
	defer unix.Close(directory)
	var named unix.Stat_t
	err = unix.Fstatat(directory, "task.sock", &named, unix.AT_SYMLINK_NOFOLLOW)
	if err == unix.ENOENT {
		return reclaimSandboxTaskDirectory(path, root, lockFD, assignment, true)
	}
	if err != nil {
		return err
	}
	first := named
	// The complete directory, probe and record pins are checked before any
	// unlink. A name with a socket pin is taken only as the pin says. One without
	// is taken only as a bind leaves it: the Gateway, which has ended, did not
	// come to store its pin.
	checkedRecords, checkedParent, checkedDirectory, pins, err := openPinnedTaskSocketDirectory(path, root, lockFD, assignment)
	if err != nil {
		return err
	}
	defer unix.Close(checkedRecords)
	defer unix.Close(checkedParent)
	defer unix.Close(checkedDirectory)
	socket, err := readTaskSocketPin(checkedRecords, assignment.SandboxID+".task-socket-pin")
	unrecorded := err == unix.ENOENT
	if err != nil && !unrecorded {
		return err
	}
	if !unrecorded && (socket.AssignmentID != assignment.AssignmentID || socket.GatewayGeneration != assignment.GatewayGeneration) {
		return unix.ESTALE
	}
	found := fsguard.IdentityFromStat(&first)
	if unrecorded {
		if !fsguard.IsPrivateSocket(found) || first.Nlink != 1 {
			return unix.ESTALE
		}
		socket.Socket = fsguard.PinOf(found)
	}
	if fsguard.PinOf(found) != socket.Socket {
		return unix.ESTALE
	}
	var stage unix.Stat_t
	if err := unix.Fstatat(checkedParent, ".sandbox-"+assignment.AssignmentID, &stage, unix.AT_SYMLINK_NOFOLLOW); err != unix.ENOENT {
		if err != nil {
			return err
		}
		return unix.ESTALE
	}
	// What is emptied is directory, which was opened without crossing a mount.
	held, err := preparedDirectoryPin(directory)
	if err != nil {
		return err
	}
	if held != pins.Directory {
		return unix.ESTALE
	}
	entries, err := preparedDirectoryEntries(directory)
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
	probe, err := openTaskDirectory(directory, "rootfs-probe")
	if err != nil {
		return err
	}
	defer unix.Close(probe)
	probePin, err := preparedDirectoryPin(probe)
	if err != nil {
		return err
	}
	if probePin != pins.Probe {
		return unix.ESTALE
	}
	// A probe's scratch can be there beside the socket: a probe which fails to
	// remove it does not stop the task service from serving. It goes first, and
	// the names are looked at again after it.
	if err := fsguard.RemoveProbeScratch(probe, unix.ESTALE); err != nil {
		return err
	}
	if err := verifyTaskSocketDirectoryPath(root, checkedParent, directory, assignment.SandboxID); err != nil {
		return err
	}
	if err := reclaimTaskName(directory, "rootfs-probe", pins.Probe); err != nil {
		return err
	}
	if err := unix.Fstatat(directory, "task.sock", &named, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if fsguard.PinOf(fsguard.IdentityFromStat(&named)) != socket.Socket || unrecorded && named.Nlink != 1 {
		return unix.ESTALE
	}
	if err := unix.Unlinkat(directory, "task.sock", 0); err != nil {
		return err
	}
	if err := unix.Fsync(directory); err != nil {
		return err
	}
	return reclaimSandboxTaskDirectory(path, root, lockFD, assignment, true)
}

// reclaimSandboxTaskDirectory requires the publication and ownership locks and
// proof that all task service writers have ended. Unknown entries are retained.
// gatewayEnded says that the caller has the proof that the assignment's gateway
// invocation ended; only then is what that gateway left half made removed: the
// scratch of its rootfs probe, and a directory whose pins it had not stored.
func reclaimSandboxTaskDirectory(path, root string, lockFD int, assignment SandboxAssignment, gatewayEnded bool) error {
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
	var staged, published unix.Stat_t
	stageErr := unix.Fstatat(parent, stage, &staged, unix.AT_SYMLINK_NOFOLLOW)
	finalErr := unix.Fstatat(parent, assignment.SandboxID, &published, unix.AT_SYMLINK_NOFOLLOW)
	for _, err := range []error{stageErr, finalErr} {
		if err != nil && err != unix.ENOENT {
			return err
		}
	}
	if stageErr == nil || finalErr == nil {
		if stageErr == nil && finalErr == nil || rerr == unix.ENOENT {
			return unix.ESTALE
		}
		name, scratch := stage, false
		if finalErr == nil {
			// A rootfs probe works in the published directory only.
			name, scratch = assignment.SandboxID, gatewayEnded
		}
		if perr == unix.ENOENT {
			// A gateway which ended while it prepared the directory left it under
			// its private name with no pins. The reservation says whose it is, and
			// what is removed has to be what was found here.
			if !gatewayEnded || finalErr == nil || serr != unix.ENOENT {
				return unix.ESTALE
			}
			pins.Directory = fsguard.PinOf(fsguard.IdentityFromStat(&staged))
		}
		if err := reclaimTaskDirectory(parent, name, pins, scratch); err != nil {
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

// openTaskDirectory opens a task directory, or its probe directory, for a
// removal from it. A mount on the name is refused, one of the same filesystem
// too.
func openTaskDirectory(parent int, name string) (int, error) {
	return unix.Openat2(parent, name, &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV})
}

// reclaimTaskDirectory removes the task directory name, which has to be
// pins.Directory, with its probe directory, which has to be pins.Probe unless that
// is zero, as when no pins were recorded. With scratch, what rootfs probes left in
// the probe directory goes with them.
func reclaimTaskDirectory(parent int, name string, pins taskDirectoryPins, scratch bool) error {
	dir, err := openTaskDirectory(parent, name)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	dirPin, err := preparedDirectoryPin(dir)
	if err != nil {
		return err
	}
	if dirPin != pins.Directory {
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
		probe, err := openTaskDirectory(dir, "rootfs-probe")
		if err != nil {
			return err
		}
		defer unix.Close(probe)
		probePin, err := preparedDirectoryPin(probe)
		if err != nil {
			return err
		}
		if pins.Probe.Inode != 0 && probePin != pins.Probe {
			return unix.ESTALE
		}
		if scratch {
			if err := fsguard.RemoveProbeScratch(probe, unix.ESTALE); err != nil {
				return err
			}
		} else if left, err := preparedDirectoryEntries(probe); err != nil {
			return err
		} else if len(left) != 0 {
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

// reclaimTaskName looks at name again before something is removed. A root
// process could still put another there between this look and the unlink.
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
