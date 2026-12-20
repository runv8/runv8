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

const (
	placementSocketPinName     = ".placement-socket-pin"
	placementSocketPinMaxBytes = 8192
)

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
	stage := placementSocketPinName + ".tmp-" + hex.EncodeToString(nonce[:])
	fd, err := unix.Openat(owner.socketParentFD, stage, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return fmt.Errorf("create placement socket pin staging file: %w", err)
	}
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
	if err := unix.Fsync(owner.socketParentFD); err != nil {
		return fmt.Errorf("sync placement socket pin directory: %w", err)
	}
	return nil
}

// reconcilePlacement runs with the writer lock and pinned parent held.
func (owner *managerControlSocketOwner) reconcilePlacement(ctx context.Context) error {
	const stage = ".placement-sock"
	if owner.socketName == stage {
		return errors.New("placement socket path conflicts with staging name")
	}
	var public, staged unix.Stat_t
	publicErr := owner.fileOperations().Fstatat(owner.socketParentFD, owner.socketName, &public, unix.AT_SYMLINK_NOFOLLOW)
	stageErr := owner.fileOperations().Fstatat(owner.socketParentFD, stage, &staged, unix.AT_SYMLINK_NOFOLLOW)
	if publicErr != nil && !errors.Is(publicErr, unix.ENOENT) {
		return publicErr
	}
	if stageErr != nil && !errors.Is(stageErr, unix.ENOENT) {
		return stageErr
	}
	if publicErr == nil && stageErr == nil {
		return errors.New("placement socket and stage both exist")
	}
	pin, pinErr := loadPlacementSocketPin(owner)
	if pinErr != nil && !errors.Is(pinErr, unix.ENOENT) {
		return pinErr
	}
	if publicErr == nil && pinErr != nil {
		return errors.New("placement socket exists without a valid pin")
	}
	if pinErr == nil {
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
	} else if stageErr == nil {
		if staged.Mode&unix.S_IFMT != unix.S_IFSOCK || staged.Mode&0o7777 != 0o600 || staged.Uid != uint32(os.Geteuid()) {
			return errors.New("placement socket stage is not a private socket")
		}
	}
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	name := ""
	if publicErr == nil {
		name = owner.socketName
	} else if stageErr == nil {
		name = stage
	}
	if name != "" {
		var current unix.Stat_t
		if err := owner.fileOperations().Fstatat(owner.socketParentFD, name, &current, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		expected := staged
		if publicErr == nil {
			expected = public
		}
		if current.Dev != expected.Dev || current.Ino != expected.Ino || current.Mode != expected.Mode || current.Uid != expected.Uid {
			return errors.New("placement socket changed before removal")
		}
		if err := owner.fileOperations().Unlinkat(owner.socketParentFD, name, 0); err != nil {
			return err
		}
		if err := unix.Fsync(owner.socketParentFD); err != nil {
			return err
		}
	}
	if pinErr == nil {
		if err := checkManagerContext(ctx); err != nil {
			return err
		}
		return owner.removePlacementPin(pin)
	}
	return nil
}

func (owner *managerControlSocketOwner) removePlacementPin(expected managerControlSocketRecord) error {
	actual, err := loadPlacementSocketPin(owner)
	if err != nil {
		return err
	}
	if actual != expected {
		return errors.New("placement socket pin changed before removal")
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
