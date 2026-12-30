//go:build linux && amd64

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

const placementSocketPinMaxBytes = 8192

// The caller holds owner.mu and the runtime writer lock throughout both helpers.
func storePlacementSocketPin(owner *managerControlSocketOwner, record managerControlSocketRecord) error {
	if owner == nil || owner.closed || owner.socketParentFD < 0 {
		return errors.New("manager socket owner is closed")
	}
	if err := validateManagerControlSocketRecord(record, owner.runtimeDir, owner.socketPath); err != nil {
		return fmt.Errorf("validate placement socket pin: %w", err)
	}
	data, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode placement socket pin: %w", err)
	}
	if len(data) > placementSocketPinMaxBytes {
		return errors.New("placement socket pin is too large")
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return fmt.Errorf("generate placement socket pin staging name: %w", err)
	}
	stage := placementSocketPinStagePrefix + hex.EncodeToString(nonce[:])
	fd, err := unix.Openat(owner.socketParentFD, stage, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return fmt.Errorf("create placement socket pin staging file: %w", err)
	}
	published := false
	defer func() {
		if !published {
			_ = unix.Unlinkat(owner.socketParentFD, stage, 0)
		}
	}()
	file := os.NewFile(uintptr(fd), stage)
	writeErr := file.Chmod(0o600)
	if writeErr == nil {
		_, writeErr = file.Write(data)
	}
	if writeErr == nil {
		writeErr = file.Sync()
	}
	closeErr := file.Close()
	if writeErr != nil {
		return fmt.Errorf("write placement socket pin: %w", writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close placement socket pin: %w", closeErr)
	}
	if err := unix.Renameat2(owner.socketParentFD, stage, owner.socketParentFD, placementSocketPinName, unix.RENAME_NOREPLACE); err != nil {
		return fmt.Errorf("publish placement socket pin: %w", err)
	}
	published = true
	if err := unix.Fsync(owner.socketParentFD); err != nil {
		return fmt.Errorf("sync placement socket pin directory: %w", err)
	}
	return nil
}

// reconcilePlacement runs with the writer lock and pinned parent held.
func (owner *managerControlSocketOwner) reconcilePlacement(ctx context.Context) error {
	const stage = placementSocketStageName
	var public, staged unix.Stat_t
	publicErr := owner.fileOperations().Fstatat(owner.socketParentFD, owner.socketName, &public, unix.AT_SYMLINK_NOFOLLOW)
	stageErr := owner.fileOperations().Fstatat(owner.socketParentFD, stage, &staged, unix.AT_SYMLINK_NOFOLLOW)
	if publicErr != nil && !errors.Is(publicErr, unix.ENOENT) {
		return publicErr
	}
	if stageErr != nil && !errors.Is(stageErr, unix.ENOENT) {
		return stageErr
	}
	pin, pinErr := loadPlacementSocketPin(owner)
	if pinErr != nil && !errors.Is(pinErr, unix.ENOENT) {
		return pinErr
	}
	if pinErr == nil {
		if publicErr == nil && stageErr == nil {
			return errors.New("placement socket and stage both exist beside a pin")
		}
		if publicErr == nil {
			if err := managerSocketIdentityRefusal(public, pin); err != nil {
				return err
			}
		}
		if stageErr == nil {
			if err := managerSocketIdentityRefusal(staged, pin); err != nil {
				return err
			}
		}
		if err := placementPreviousOwnerAbsent(pin); err != nil {
			return err
		}
	}
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	if publicErr == nil {
		if err := owner.removeLeftSocket(ctx, owner.socketName, public, pinErr == nil); err != nil {
			return err
		}
	}
	if stageErr == nil {
		if err := owner.removeLeftSocket(ctx, stage, staged, pinErr == nil); err != nil {
			return err
		}
	}
	if pinErr != nil {
		return nil
	}
	return owner.removePlacementPin(ctx, pin)
}

// removeLeftSocket removes the socket at name if it is still the one expected.
// Without a pin, it must be private and a connection to it must be refused.
func (owner *managerControlSocketOwner) removeLeftSocket(ctx context.Context, name string, expected unix.Stat_t, pinned bool) error {
	if !pinned {
		if !isPrivateSocket(expected) {
			return fmt.Errorf("%s has no pin and is not a private socket", name)
		}
		if err := owner.checkUnanswered(name, expected); err != nil {
			return err
		}
	}
	var current unix.Stat_t
	if err := owner.fileOperations().Fstatat(owner.socketParentFD, name, &current, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if !sameSocket(current, expected) {
		return fmt.Errorf("%s changed before its removal", name)
	}
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	if err := owner.fileOperations().Unlinkat(owner.socketParentFD, name, 0); err != nil {
		return err
	}
	return unix.Fsync(owner.socketParentFD)
}

func sameSocket(a, b unix.Stat_t) bool {
	return a.Dev == b.Dev && a.Ino == b.Ino && a.Mode == b.Mode && a.Uid == b.Uid
}

// checkUnanswered refuses the socket expected, which has no pin, if something
// listens on it. A single Manager makes no pin, and a placement Manager can end
// before it has made one. Managers that hold the same writer lock take turns at
// binding and removing sockets here. One of 0.1.1 can have its socket here and
// hold only the lock of its runtime directory, which is another. A refused
// connection tells that nothing listens yet or any more, not that such a Manager
// is not just starting or stopping.
func (owner *managerControlSocketOwner) checkUnanswered(name string, expected unix.Stat_t) error {
	target, info, err := pinManagerSocket(owner.socketParentFD, name)
	if err != nil {
		return err
	}
	if !sameSocket(info, expected) {
		_ = unix.Close(target)
		return fmt.Errorf("%s changed before its removal", name)
	}
	// Through the descriptor, the length of the name does not matter.
	fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC|unix.SOCK_NONBLOCK, 0)
	if err == nil {
		err = unix.Connect(fd, &unix.SockaddrUnix{Name: fmt.Sprintf("%s/%d", owner.procFDDir, target)})
		_ = unix.Close(fd)
	}
	_ = unix.Close(target)
	switch {
	case errors.Is(err, unix.ECONNREFUSED):
		return nil
	case err != nil:
		return fmt.Errorf("%s has no pin and may be in use: %w", name, err)
	}
	return fmt.Errorf("%s has no pin and is in use", name)
}

func isPrivateSocket(st unix.Stat_t) bool {
	return st.Mode&unix.S_IFMT == unix.S_IFSOCK && st.Mode&0o7777 == 0o600 && st.Uid == uint32(os.Geteuid())
}

func (owner *managerControlSocketOwner) removePlacementPin(ctx context.Context, expected managerControlSocketRecord) error {
	actual, err := loadPlacementSocketPin(owner)
	if err != nil {
		return err
	}
	if actual != expected {
		return errors.New("placement socket pin changed before removal")
	}
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	if err := owner.fileOperations().Unlinkat(owner.socketParentFD, placementSocketPinName, 0); err != nil {
		return err
	}
	return unix.Fsync(owner.socketParentFD)
}

func placementPreviousOwnerAbsent(record managerControlSocketRecord) error {
	root, err := unix.Open(procRootForManager(), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer unix.Close(root)
	var fs unix.Statfs_t
	if err := unix.Fstatfs(root, &fs); err != nil {
		return err
	}
	if uint64(fs.Type) != linuxProcSuperMagic {
		return errors.New("process identity root is not procfs")
	}
	pidFD, err := unix.Openat(root, strconv.Itoa(record.DriverPID), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	defer unix.Close(pidFD)
	fd, err := unix.Openat(pidFD, "stat", unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), "placement-owner-stat")
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, managerProcStatMaxBytes+1))
	if err != nil {
		return err
	}
	pid, ticks, err := parseManagerProcStat(data)
	if err != nil {
		return err
	}
	if pid != record.DriverPID {
		return errors.New("placement owner process identity is inconsistent")
	}
	if ticks == record.DriverStartTimeTicks {
		return errors.New("placement socket owner is still running")
	}
	return nil
}

func loadPlacementSocketPin(owner *managerControlSocketOwner) (managerControlSocketRecord, error) {
	var record managerControlSocketRecord
	if owner == nil || owner.closed || owner.socketParentFD < 0 {
		return record, errors.New("manager socket owner is closed")
	}
	fd, err := unix.Openat(owner.socketParentFD, placementSocketPinName, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return record, fmt.Errorf("open placement socket pin: %w", err)
	}
	file := os.NewFile(uintptr(fd), placementSocketPinName)
	defer file.Close()
	var info unix.Stat_t
	if err := unix.Fstat(fd, &info); err != nil {
		return record, fmt.Errorf("stat placement socket pin: %w", err)
	}
	if info.Mode&unix.S_IFMT != unix.S_IFREG || info.Mode&0o7777 != 0o600 || info.Uid != uint32(os.Geteuid()) || info.Size < 0 || info.Size > placementSocketPinMaxBytes {
		return record, errors.New("placement socket pin has invalid file metadata")
	}
	data, err := io.ReadAll(io.LimitReader(file, placementSocketPinMaxBytes+1))
	if err != nil {
		return record, fmt.Errorf("read placement socket pin: %w", err)
	}
	if len(data) > placementSocketPinMaxBytes {
		return record, errors.New("placement socket pin is too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&record); err != nil {
		return managerControlSocketRecord{}, fmt.Errorf("decode placement socket pin: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return managerControlSocketRecord{}, errors.New("placement socket pin has trailing data")
	}
	if err := validateManagerControlSocketRecord(record, owner.runtimeDir, owner.socketPath); err != nil {
		return managerControlSocketRecord{}, fmt.Errorf("validate placement socket pin: %w", err)
	}
	return record, nil
}
