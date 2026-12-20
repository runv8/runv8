package placement

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/privatedir"
	"golang.org/x/sys/unix"
)

// SandboxTaskDirectoryReservation identifies the private name and its pinned parent.
type SandboxTaskDirectoryReservation struct {
	AssignmentID      string `json:"assignment_id"`
	GatewayGeneration string `json:"gateway_generation"`
	ParentDevice      uint64 `json:"parent_device"`
	ParentInode       uint64 `json:"parent_inode"`
	ParentUID         uint32 `json:"parent_uid"`
	ParentMode        uint32 `json:"parent_mode"`
}

// DirectoryName returns the reserved private name.
func (r SandboxTaskDirectoryReservation) DirectoryName() string { return ".sandbox-" + r.AssignmentID }

// LoadSandboxTaskDirectoryReservation verifies the lock, assignment and parent pin.
func LoadSandboxTaskDirectoryReservation(path, runtimeDir string, lockFD int, assignment SandboxAssignment) (SandboxTaskDirectoryReservation, error) {
	return sandboxTaskDirectoryReservation(path, runtimeDir, lockFD, assignment, false)
}

// StoreSandboxTaskDirectoryPins durably records pins supplied by the owner of
// the staging parent. The caller retains the sandbox lock throughout the call.
func StoreSandboxTaskDirectoryPins(path, runtimeDir string, lockFD int, assignment SandboxAssignment, directory, probe fsguard.Pin) error {
	if _, err := LoadSandboxTaskDirectoryReservation(path, runtimeDir, lockFD, assignment); err != nil {
		return err
	}
	if os.Geteuid() != 0 || directory.Inode == 0 || probe.Inode == 0 || !fsguard.IsPrivateDirectory(directory.At("")) || !fsguard.IsPrivateDirectory(probe.At("")) || (directory.Device == probe.Device && directory.Inode == probe.Inode) {
		return unix.EINVAL
	}
	dir, lockName, err := sandboxLockDir(path, runtimeDir, assignment.SandboxID)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	if err = checkSandboxLock(dir, lockName, lockFD); err != nil {
		return err
	}
	data, err := json.Marshal(struct {
		AssignmentID      string      `json:"assignment_id"`
		GatewayGeneration string      `json:"gateway_generation"`
		Directory         fsguard.Pin `json:"directory"`
		Probe             fsguard.Pin `json:"probe"`
	}{assignment.AssignmentID, assignment.GatewayGeneration, directory, probe})
	if err != nil {
		return err
	}
	return storeTaskPinRecord(dir, assignment.SandboxID+".task-directory-pins", ".task-directory-pins-", data)
}

func storeTaskPinRecord(dir int, name, prefix string, data []byte) error {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	tmp := prefix + hex.EncodeToString(nonce[:])
	fd, err := unix.Openat(dir, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return err
	}
	defer unix.Unlinkat(dir, tmp, 0)
	f := os.NewFile(uintptr(fd), tmp)
	err = unix.Fchmod(fd, 0600)
	if err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	err = unix.Renameat2(dir, tmp, dir, name, unix.RENAME_NOREPLACE)
	if err == unix.EEXIST {
		fd, err = unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
		if err != nil {
			return err
		}
		existing := os.NewFile(uintptr(fd), name)
		defer existing.Close()
		var st unix.Stat_t
		if err = unix.Fstat(fd, &st); err != nil {
			return err
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&07777 != 0600 || st.Uid != 0 || st.Nlink != 1 || st.Size != int64(len(data)) {
			return unix.ESTALE
		}
		got, err := io.ReadAll(io.LimitReader(existing, int64(len(data))+1))
		if err != nil {
			return err
		}
		if !bytes.Equal(got, data) {
			return unix.ESTALE
		}
	} else if err != nil {
		return err
	}
	return unix.Fsync(dir)
}

// ReserveSandboxTaskDirectory durably reserves an absent private name without replacing a record.
func ReserveSandboxTaskDirectory(path, runtimeDir string, lockFD int, assignment SandboxAssignment) (SandboxTaskDirectoryReservation, error) {
	return sandboxTaskDirectoryReservation(path, runtimeDir, lockFD, assignment, true)
}

func sandboxTaskDirectoryReservation(path, runtimeDir string, lockFD int, assignment SandboxAssignment, reserve bool) (SandboxTaskDirectoryReservation, error) {
	var zero SandboxTaskDirectoryReservation
	if err := assignment.validate(assignment.SandboxID); err != nil {
		return zero, err
	}
	dir, lockName, err := sandboxLockDir(path, runtimeDir, assignment.SandboxID)
	if err != nil {
		return zero, err
	}
	defer unix.Close(dir)
	if err = checkSandboxLock(dir, lockName, lockFD); err != nil {
		return zero, err
	}
	actual, err := loadSandboxAssignment(dir, assignment.SandboxID, nil, nil)
	if err != nil {
		return zero, err
	}
	if actual != assignment {
		return zero, unix.ESTALE
	}
	parent, err := privatedir.Open(filepath.Join(runtimeDir, "task-services"), runtimeDir)
	if err != nil {
		return zero, err
	}
	defer unix.Close(parent)
	var st unix.Stat_t
	if err = unix.Fstat(parent, &st); err != nil {
		return zero, err
	}
	want := SandboxTaskDirectoryReservation{assignment.AssignmentID, assignment.GatewayGeneration, uint64(st.Dev), st.Ino, st.Uid, st.Mode}
	name := assignment.SandboxID + ".task-directory-reservation"
	if reserve {
		var entry unix.Stat_t
		err = unix.Fstatat(parent, want.DirectoryName(), &entry, unix.AT_SYMLINK_NOFOLLOW)
		if err == nil {
			return zero, unix.EEXIST
		}
		if err != unix.ENOENT {
			return zero, err
		}
	}
	got, err := readTaskDirectoryReservation(dir, name)
	if err == nil {
		if got != want {
			return zero, unix.ESTALE
		}
		if err = unix.Fsync(dir); err != nil {
			return zero, err
		}
		return got, nil
	}
	if err != unix.ENOENT || !reserve {
		return zero, err
	}
	data, err := json.Marshal(want)
	if err != nil {
		return zero, err
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return zero, err
	}
	tmp := ".task-directory-" + hex.EncodeToString(nonce[:])
	fd, err := unix.Openat(dir, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return zero, err
	}
	defer unix.Unlinkat(dir, tmp, 0)
	f := os.NewFile(uintptr(fd), tmp)
	err = unix.Fchmod(fd, 0600)
	if err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return zero, err
	}
	if closeErr != nil {
		return zero, closeErr
	}
	if err = unix.Renameat2(dir, tmp, dir, name, unix.RENAME_NOREPLACE); err != nil {
		return zero, err
	}
	if err = unix.Fsync(dir); err != nil {
		return zero, err
	}
	return want, nil
}

func readTaskDirectoryReservation(dir int, name string) (SandboxTaskDirectoryReservation, error) {
	var r SandboxTaskDirectoryReservation
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return r, err
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return r, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&07777 != 0600 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 || st.Size <= 0 || st.Size > 4096 {
		return r, unix.EPERM
	}
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil {
		return r, err
	}
	if len(data) > 4096 {
		return r, unix.EFBIG
	}
	if !utf8.Valid(data) {
		return r, unix.EINVAL
	}
	err = strictObject(data, map[string]any{"assignment_id": &r.AssignmentID, "gateway_generation": &r.GatewayGeneration, "parent_device": &r.ParentDevice, "parent_inode": &r.ParentInode, "parent_uid": &r.ParentUID, "parent_mode": &r.ParentMode})
	if err != nil {
		return r, err
	}
	canonical, err := json.Marshal(r)
	if err != nil || !bytes.Equal(data, canonical) {
		return r, fmt.Errorf("invalid reservation encoding: %w", unix.EINVAL)
	}
	if !fsguard.IsPrivateDirectory((fsguard.Pin{Device: r.ParentDevice, Inode: r.ParentInode, UID: r.ParentUID, Mode: r.ParentMode}).At("")) || r.ParentInode == 0 {
		return r, unix.EINVAL
	}
	return r, nil
}
