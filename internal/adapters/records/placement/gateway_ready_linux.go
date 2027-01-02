package placement

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"

	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"golang.org/x/sys/unix"
)

const gatewayReadyPrefix = "gateway-ready-"

func gatewayReadyName(instance string) (string, []byte, error) {
	_, data, err := gatewayStopEvidenceName(instance, [16]byte{1})
	if err != nil {
		return "", nil, err
	}
	return gatewayReadyPrefix + instance, data[:16], nil
}

// LoadGatewayReady returns the last recorded running invocation. ENOENT means
// no record exists. The caller must hold exclusion for the unit.
func LoadGatewayReady(path, root, instance string) ([16]byte, error) {
	var zero [16]byte
	name, id, err := gatewayReadyName(instance)
	if err != nil {
		return zero, err
	}
	if os.Geteuid() != 0 {
		return zero, unix.EPERM
	}
	dir, err := privatedir.Open(path, root)
	if err != nil {
		return zero, err
	}
	defer unix.Close(dir)
	return loadGatewayReady(dir, name, id, false)
}

func loadGatewayReady(dir int, name string, id []byte, syncFile bool) ([16]byte, error) {
	var invocation [16]byte
	fd, err := openRecord(dir, name, unix.O_RDONLY)
	if err != nil {
		return invocation, err
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return invocation, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&07777 != 0600 || st.Uid != 0 || st.Nlink != 1 || st.Size != 32 {
		return invocation, fmt.Errorf("invalid gateway ready file: %w", unix.EPERM)
	}
	data, err := io.ReadAll(io.LimitReader(f, 33))
	if err != nil {
		return invocation, err
	}
	if len(data) != 32 || !bytes.Equal(data[:16], id) {
		return invocation, fmt.Errorf("gateway ready identity mismatch: %w", unix.ESTALE)
	}
	copy(invocation[:], data[16:])
	if invocation == [16]byte{} {
		return invocation, fmt.Errorf("invalid gateway invocation: %w", unix.ESTALE)
	}
	if syncFile {
		err = f.Sync()
	}
	return invocation, err
}

// StoreGatewayReady records a running observation. The caller must hold unit
// exclusion across observation, evidence verification, and publication. A
// sync failure after publication is retriable with the same observation.
func StoreGatewayReady(path, root, instance string, invocation [16]byte, observation GatewayUnitObservation) error {
	name, id, err := gatewayReadyName(instance)
	if err != nil {
		return err
	}
	if invocation == [16]byte{} || observation.Name != "runv8-gw@"+instance+".service" || !observation.Running || observation.InvocationID != invocation {
		return fmt.Errorf("gateway observation identity mismatch: %w", unix.EINVAL)
	}
	if os.Geteuid() != 0 {
		return unix.EPERM
	}
	dir, err := privatedir.Open(path, root)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	old, err := loadGatewayReady(dir, name, id, true)
	exists := err == nil
	if err != nil && err != unix.ENOENT {
		return err
	}
	if exists && old == invocation {
		return unix.Fsync(dir)
	}
	if exists {
		evidenceName, evidence, err := gatewayStopEvidenceName(instance, old)
		if err != nil {
			return err
		}
		if err = loadGatewayStopEvidence(dir, evidenceName, evidence, false); err != nil {
			return err
		}
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return err
	}
	tmp := ".gateway-ready-" + hex.EncodeToString(nonce[:])
	fd, err := unix.Openat(dir, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return err
	}
	defer unix.Unlinkat(dir, tmp, 0)
	f := os.NewFile(uintptr(fd), tmp)
	err = unix.Fchmod(fd, 0600)
	if err == nil {
		_, err = f.Write(append(id, invocation[:]...))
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
	flags := uint(0)
	if !exists {
		flags = unix.RENAME_NOREPLACE
	}
	if err = unix.Renameat2(dir, tmp, dir, name, flags); err != nil {
		return err
	}
	return unix.Fsync(dir)
}
