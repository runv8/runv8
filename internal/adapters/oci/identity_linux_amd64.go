//go:build linux && amd64

package bundle

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

func fileIdentityFromStatx(st unix.Statx_t) (FileIdentity, error) {
	if st.Mask&unix.STATX_BTIME == 0 {
		return FileIdentity{}, ErrBirthTimeUnsupported
	}
	if st.Mask&unix.STATX_INO == 0 || st.Ino == 0 || st.Btime.Nsec >= 1_000_000_000 {
		return FileIdentity{}, errors.New("bundle file identity is invalid")
	}
	return FileIdentity{Device: unix.Mkdev(st.Dev_major, st.Dev_minor), Inode: st.Ino, BirthSeconds: st.Btime.Sec, BirthNanos: st.Btime.Nsec}, nil
}

func fileIdentityForFD(fd int) (FileIdentity, error) {
	return FileIdentityAt(fd, "", unix.AT_EMPTY_PATH)
}

// FileIdentityAt reads the identity of name beneath dirFD (the file dirFD names
// itself for an empty name with AT_EMPTY_PATH), with the given statx flags.
func FileIdentityAt(dirFD int, name string, flags int) (FileIdentity, error) {
	var st unix.Statx_t
	if err := unix.Statx(dirFD, name, flags, unix.STATX_BASIC_STATS|unix.STATX_BTIME, &st); err != nil {
		return FileIdentity{}, err
	}
	return fileIdentityFromStatx(st)
}

// ProbeBirthTime checks the root filesystem as a startup readiness gate.
// Loads repeat the check for filesystems mounted beneath that root.
func ProbeBirthTime(root string) (err error) {
	fd, err := unix.Open(root, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, unix.Close(fd)) }()
	_, err = fileIdentityForFD(fd)
	return err
}

// The successful caller owns directoryFD until its entire load is finished.
// A proc-fd directory supplied by a caller is already pinned; opening it here
// retains that directory rather than walking its original pathname again.
func readConfig(directory string) (data []byte, identity Identity, directoryFD int, err error) {
	directoryFD, err = unix.Open(directory, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, Identity{}, -1, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, unix.Close(directoryFD))
			directoryFD = -1
		}
	}()
	identity.Directory, err = fileIdentityForFD(directoryFD)
	if err != nil {
		return nil, Identity{}, directoryFD, err
	}
	fd, err := unix.Openat(directoryFD, "config.json", unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, Identity{}, directoryFD, err
	}
	file := os.NewFile(uintptr(fd), "config.json")
	defer file.Close()
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return nil, Identity{}, directoryFD, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, Identity{}, directoryFD, fmt.Errorf("%w: config.json", ErrNotRegularFile)
	}
	if st.Uid != uint32(os.Geteuid()) || st.Mode&0o022 != 0 {
		return nil, Identity{}, directoryFD, fmt.Errorf("%w: config owner or mode refused", ErrInvalidBundle)
	}
	identity.Config, err = fileIdentityForFD(fd)
	if err != nil {
		return nil, Identity{}, directoryFD, err
	}
	data, err = io.ReadAll(io.LimitReader(file, int64(maxConfigBytes)+1))
	if err != nil {
		return nil, Identity{}, directoryFD, err
	}
	if len(data) > maxConfigBytes {
		return nil, Identity{}, directoryFD, ErrFileTooLarge
	}
	sum := sha256.Sum256(data)
	identity.ConfigSHA256 = hex.EncodeToString(sum[:])
	return data, identity, directoryFD, nil
}
