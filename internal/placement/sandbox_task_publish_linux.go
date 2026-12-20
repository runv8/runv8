package placement

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"

	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/privatedir"
	"golang.org/x/sys/unix"
)

type taskDirectoryPins struct {
	AssignmentID      string      `json:"assignment_id"`
	GatewayGeneration string      `json:"gateway_generation"`
	Directory         fsguard.Pin `json:"directory"`
	Probe             fsguard.Pin `json:"probe"`
}

func readTaskDirectoryPins(dir int, name string) (taskDirectoryPins, error) {
	var pins taskDirectoryPins
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return pins, err
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return pins, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&07777 != 0600 || st.Uid != 0 || st.Nlink != 1 || st.Size <= 0 || st.Size > 4096 {
		return pins, unix.ESTALE
	}
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil {
		return pins, err
	}
	if err = json.Unmarshal(data, &pins); err != nil {
		return pins, err
	}
	canonical, err := json.Marshal(pins)
	if err != nil || !bytes.Equal(data, canonical) || pins.Directory.Inode == 0 || pins.Probe.Inode == 0 || !fsguard.IsPrivateDirectory(pins.Directory.At("")) || !fsguard.IsPrivateDirectory(pins.Probe.At("")) || (pins.Directory.Device == pins.Probe.Device && pins.Directory.Inode == pins.Probe.Inode) {
		return pins, unix.ESTALE
	}
	if err := unix.Fsync(dir); err != nil {
		return pins, err
	}
	return pins, nil
}

// PublishSandboxTaskDirectory publishes the prepared directory while the caller holds the sandbox lock.
func PublishSandboxTaskDirectory(path, runtimeDir string, lockFD int, assignment SandboxAssignment) error {
	reservation, err := LoadSandboxTaskDirectoryReservation(path, runtimeDir, lockFD, assignment)
	if err != nil {
		return err
	}
	dir, lockName, err := sandboxLockDir(path, runtimeDir, assignment.SandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	if err = checkSandboxLock(dir, lockName, lockFD); err != nil {
		return err
	}
	pins, err := readTaskDirectoryPins(dir, assignment.SandboxID+".task-directory-pins")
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
	var st unix.Stat_t
	if err = unix.Fstat(parent, &st); err != nil {
		return err
	}
	if uint64(st.Dev) != reservation.ParentDevice || st.Ino != reservation.ParentInode || st.Uid != reservation.ParentUID || st.Mode != reservation.ParentMode {
		return unix.ESTALE
	}
	stage := reservation.DirectoryName()
	var entry unix.Stat_t
	stageExists := true
	if err = unix.Fstatat(parent, stage, &entry, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if err != unix.ENOENT {
			return err
		}
		stageExists = false
	}
	stageErr := verifyTaskDirectoryPins(parent, stage, pins, true)
	finalErr := verifyTaskDirectoryPins(parent, assignment.SandboxID, pins, false)
	if !stageExists && stageErr == unix.ENOENT && finalErr == nil {
		return unix.Fsync(parent)
	}
	if stageErr != nil {
		return stageErr
	}
	if finalErr == nil {
		return unix.EEXIST
	}
	if finalErr != unix.ENOENT {
		return finalErr
	}
	if err = unix.Renameat2(parent, stage, parent, assignment.SandboxID, unix.RENAME_NOREPLACE); err != nil {
		return err
	}
	return unix.Fsync(parent)
}

func verifyTaskDirectoryPins(parent int, name string, pins taskDirectoryPins, requireEmpty bool) error {
	fd, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	pin, err := preparedDirectoryPin(fd)
	if err != nil {
		return err
	}
	if pin != pins.Directory {
		return unix.ESTALE
	}
	probe, err := unix.Openat(fd, "rootfs-probe", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(probe)
	pin, err = preparedDirectoryPin(probe)
	if err != nil {
		return err
	}
	if pin != pins.Probe {
		return unix.ESTALE
	}
	if requireEmpty {
		entries, err := preparedDirectoryEntries(fd)
		if err != nil {
			return err
		}
		if len(entries) != 1 || entries[0].Name() != "rootfs-probe" || !entries[0].IsDir() {
			return unix.ESTALE
		}
		entries, err = preparedDirectoryEntries(probe)
		if err != nil {
			return err
		}
		if len(entries) != 0 {
			return unix.ESTALE
		}
	}
	return nil
}
