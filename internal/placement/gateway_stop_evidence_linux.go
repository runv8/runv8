package placement

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/runv8/runv8/internal/privatedir"
	"golang.org/x/sys/unix"
)

// gatewayStopEvidenceName binds each record to a unit and an invocation.
func gatewayStopEvidenceName(instance string, invocation [16]byte) (string, []byte, error) {
	if len(instance) != 32 || strings.Trim(instance, "0123456789abcdef") != "" || instance == strings.Repeat("0", 32) || invocation == [16]byte{} {
		return "", nil, unix.EINVAL
	}
	id, err := hex.DecodeString(instance)
	if err != nil {
		return "", nil, err
	}
	data := append(id, invocation[:]...)
	return "gateway-stop-" + instance + "-" + hex.EncodeToString(invocation[:]), data, nil
}

// StoreGatewayStopEvidence records a stopped unit and its known old invocation.
// The caller must hold exclusion for this unit against starts and other lifecycle
// changes, and supply the previously known invocation, not infer it from the
// stopped observation. A zero observation invocation is allowed because systemd
// may clear it. Another invocation is allowed only when the supplied one is the
// one recorded as ready: that one was seen running, so the one the unit reports
// now is later (systemd begins it only once the earlier one has stopped), and the
// cgroup that both ran in is empty. Exclusion must cover observation,
// confirmation, and publication. A sync failure after publication leaves the
// record in place; retry is safe.
func StoreGatewayStopEvidence(path, root, instance string, invocation [16]byte, observation GatewayUnitObservation) error {
	name, data, err := gatewayStopEvidenceName(instance, invocation)
	if err != nil {
		return err
	}
	if observation.Name != "runv8-gw@"+instance+".service" {
		return fmt.Errorf("gateway observation identity mismatch: %w", unix.EINVAL)
	}
	if err := ConfirmGatewayUnitStopped(observation); err != nil {
		return err
	}
	if os.Geteuid() != 0 {
		return unix.EPERM
	}
	dir, err := privatedir.Open(path, root)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	if observation.InvocationID != [16]byte{} && observation.InvocationID != invocation {
		readyName, id, err := gatewayReadyName(instance)
		if err != nil {
			return err
		}
		if ready, err := loadGatewayReady(dir, readyName, id, false); err != nil || ready != invocation {
			return fmt.Errorf("gateway observation identity mismatch: %w", unix.EINVAL)
		}
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	tmp := ".gateway-stop-" + hex.EncodeToString(nonce[:])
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
	if err = unix.Renameat2(dir, tmp, dir, name, unix.RENAME_NOREPLACE); err != nil {
		if err != unix.EEXIST {
			return err
		}
		if err = loadGatewayStopEvidence(dir, name, data, true); err != nil {
			return err
		}
	}
	return unix.Fsync(dir)
}

// LoadGatewayStopEvidence verifies evidence for the supplied known old
// invocation. A record stands for that invocation for good and is read without
// any lock; it does not establish that a later invocation is stopped. Only
// writing one needs the unit's lifecycle exclusion. ENOENT means no record was
// present at open time.
func LoadGatewayStopEvidence(path, root, instance string, invocation [16]byte) error {
	name, data, err := gatewayStopEvidenceName(instance, invocation)
	if err != nil {
		return err
	}
	if os.Geteuid() != 0 {
		return unix.EPERM
	}
	dir, err := privatedir.Open(path, root)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	if err := loadGatewayStopEvidence(dir, name, data, false); err != nil {
		return err
	}
	return unix.Fsync(dir)
}

func loadGatewayStopEvidence(dir int, name string, want []byte, syncFile bool) error {
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Mode&07777 != 0600 || st.Uid != 0 || st.Nlink != 1 || st.Size != int64(len(want)) {
		return fmt.Errorf("invalid gateway stop evidence file: %w", unix.EPERM)
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(len(want)+1)))
	if err != nil {
		return err
	}
	if !bytes.Equal(data, want) {
		return fmt.Errorf("gateway stop evidence identity mismatch: %w", unix.ESTALE)
	}
	if syncFile {
		return f.Sync()
	}
	return nil
}
