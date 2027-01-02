package placement

import (
	"os"
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"golang.org/x/sys/unix"
)

// PrepareSandboxTaskDirectory prepares the reserved private staging directory.
// The caller retains the sandbox lock throughout preparation and subsequent use.
func PrepareSandboxTaskDirectory(path, runtimeDir string, lockFD int, assignment SandboxAssignment) error {
	if err := assignment.validate(assignment.SandboxID); err != nil {
		return err
	}
	records, lockName, err := sandboxLockDir(path, runtimeDir, assignment.SandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(records)
	if err := checkSandboxLock(records, lockName, lockFD); err != nil {
		return err
	}
	actual, err := loadSandboxAssignment(records, assignment.SandboxID, nil, nil)
	if err != nil {
		return err
	}
	if actual != assignment {
		return unix.ESTALE
	}
	var st unix.Stat_t
	reservationName := assignment.SandboxID + ".task-directory-reservation"
	reservationErr := unix.Fstatat(records, reservationName, &st, unix.AT_SYMLINK_NOFOLLOW)
	if reservationErr != nil && reservationErr != unix.ENOENT {
		return reservationErr
	}
	pinsName := assignment.SandboxID + ".task-directory-pins"
	pinsErr := unix.Fstatat(records, pinsName, &st, unix.AT_SYMLINK_NOFOLLOW)
	if pinsErr != nil && pinsErr != unix.ENOENT {
		return pinsErr
	}
	if reservationErr == unix.ENOENT && pinsErr == nil {
		return unix.ESTALE
	}
	runtime, err := privatedir.Open(runtimeDir, runtimeDir)
	if err != nil {
		return err
	}
	defer unix.Close(runtime)
	parent, err := privatedir.Open(filepath.Join(runtimeDir, "task-services"), runtimeDir)
	if err == unix.ENOENT && reservationErr == unix.ENOENT {
		parent, err = fsguard.MakePrivateDirectoryAt(runtime, "task-services")
	}
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	var reservation SandboxTaskDirectoryReservation
	if reservationErr == nil {
		reservation, err = LoadSandboxTaskDirectoryReservation(path, runtimeDir, lockFD, assignment)
	} else {
		for _, name := range []string{assignment.SandboxID, ".sandbox-" + assignment.AssignmentID} {
			err = unix.Fstatat(parent, name, &st, unix.AT_SYMLINK_NOFOLLOW)
			if err == nil {
				return unix.ESTALE
			}
			if err != unix.ENOENT {
				return err
			}
		}
		if err = unix.Fsync(runtime); err != nil {
			return err
		}
		reservation, err = ReserveSandboxTaskDirectory(path, runtimeDir, lockFD, assignment)
	}
	if err != nil {
		return err
	}
	if err = unix.Fstat(parent, &st); err != nil {
		return err
	}
	if uint64(st.Dev) != reservation.ParentDevice || st.Ino != reservation.ParentInode || st.Uid != reservation.ParentUID || st.Mode != reservation.ParentMode {
		return unix.ESTALE
	}
	pins, err := readTaskDirectoryPins(records, pinsName)
	if err == nil {
		if pins.AssignmentID != assignment.AssignmentID || pins.GatewayGeneration != assignment.GatewayGeneration {
			return unix.ESTALE
		}
		stageErr := verifyTaskDirectoryPins(parent, reservation.DirectoryName(), pins, true)
		finalErr := verifyTaskDirectoryPins(parent, assignment.SandboxID, pins, false)
		if stageErr == nil && finalErr == unix.ENOENT || stageErr == unix.ENOENT && finalErr == nil {
			return unix.Fsync(parent)
		}
		return unix.ESTALE
	}
	if err != unix.ENOENT {
		return err
	}
	if err = unix.Fstatat(parent, assignment.SandboxID, &st, unix.AT_SYMLINK_NOFOLLOW); err == nil {
		return unix.ESTALE
	} else if err != unix.ENOENT {
		return err
	}

	name := reservation.DirectoryName()
	if err = unix.Mkdirat(parent, name, 0700); err != nil {
		return err
	}
	dir, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	directoryPin, err := preparedDirectoryPin(dir)
	if err != nil {
		return err
	}
	entries, err := preparedDirectoryEntries(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name() != "rootfs-probe" || !entry.IsDir() {
			return unix.ESTALE
		}
	}
	if err := unix.Mkdirat(dir, "rootfs-probe", 0700); err != nil {
		return err
	}
	probe, err := unix.Openat(dir, "rootfs-probe", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(probe)
	probePin, err := preparedDirectoryPin(probe)
	if err != nil {
		return err
	}
	entries, err = preparedDirectoryEntries(probe)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return unix.ESTALE
	}
	for _, fd := range []int{probe, dir, parent} {
		if err = unix.Fsync(fd); err != nil {
			return err
		}
	}
	return StoreSandboxTaskDirectoryPins(path, runtimeDir, lockFD, assignment, directoryPin, probePin)
}

func preparedDirectoryPin(fd int) (fsguard.Pin, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return fsguard.Pin{}, err
	}
	identity := fsguard.IdentityFromStat(&st)
	if !fsguard.IsPrivateDirectory(identity) {
		return fsguard.Pin{}, unix.ESTALE
	}
	return fsguard.PinOf(identity), nil
}

func preparedDirectoryEntries(fd int) ([]os.DirEntry, error) {
	copyFD, err := unix.Openat(fd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(copyFD), "directory")
	entries, err := f.ReadDir(-1)
	closeErr := f.Close()
	if err != nil {
		return nil, err
	}
	return entries, closeErr
}
