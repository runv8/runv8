package hostpool

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

// hostSocketPinRecordKind names a READY Host's socket pins in the dump. The
// pool keeps them by SpawnID (socketPins). After the Host's exact exit proof
// and its acknowledgment, the Manager unlinks the Host's endpoints only when
// they are the inodes pinned here; the paths are always derived from the
// trusted runtime root and the identity, never read from the pin.
const (
	hostSocketPinRecordKind = "manager-host-sockets"
	hostSocketPinSchema     = 1
)

type hostSocketPinRow struct {
	SchemaVersion uint32                     `json:"schema_version"`
	Identity      supervisor.ProcessIdentity `json:"identity"`
	Hosts         fsguard.Pin                `json:"hosts"`
	Directory     fsguard.Pin                `json:"directory"`
	Control       fsguard.Pin                `json:"control"`
	Invoke        fsguard.Pin                `json:"invoke"`
}

func hostSocketPinFromCleanup(cleanup hostSocketCleanupRecord) hostSocketPinRow {
	return hostSocketPinRow{
		SchemaVersion: hostSocketPinSchema, Identity: cleanup.Identity,
		Hosts: fsguard.PinOf(cleanup.Hosts), Directory: fsguard.PinOf(cleanup.Directory),
		Control: fsguard.PinOf(cleanup.Control), Invoke: fsguard.PinOf(cleanup.Invoke),
	}
}

// hostSocketCleanupFromPin rebuilds the cleanup record of an exited Host from
// its pin, with every path derived from the trusted runtime root and
// the exact identity. A pin of another schema or identity, or with pins that
// are not a private directory and sockets, is corrupt.
func hostSocketCleanupFromPin(runtimeDir string, identity supervisor.ProcessIdentity, pin hostSocketPinRow) (hostSocketCleanupRecord, error) {
	if pin.SchemaVersion != hostSocketPinSchema || pin.Identity != identity || identity.Role != supervisor.RoleHost ||
		identity.Validate() != nil || !fsguard.ValidID(identity.SubjectID) ||
		!filepath.IsAbs(runtimeDir) || filepath.Clean(runtimeDir) != runtimeDir {
		return hostSocketCleanupRecord{}, fmt.Errorf("Host socket pin %s does not match the exited Host: %w", identity.SpawnID, supervisor.ErrCorrupt)
	}
	hostsPath := filepath.Join(runtimeDir, "hosts")
	hostDir := filepath.Join(hostsPath, identity.SubjectID)
	cleanup := hostSocketCleanupRecord{
		Identity: identity, HostsPath: hostsPath, HostName: identity.SubjectID,
		Hosts: pin.Hosts.At(hostsPath), Directory: pin.Directory.At(hostDir),
		Control: pin.Control.At(filepath.Join(hostDir, "control.sock")), Invoke: pin.Invoke.At(filepath.Join(hostDir, "invoke.sock")),
	}
	if !fsguard.IsPrivateDirectory(cleanup.Hosts) || !fsguard.IsPrivateDirectory(cleanup.Directory) ||
		!fsguard.IsPrivateSocket(cleanup.Control) || !fsguard.IsPrivateSocket(cleanup.Invoke) {
		return hostSocketCleanupRecord{}, fmt.Errorf("Host socket pin %s holds no private directory and socket pins: %w", identity.SpawnID, supervisor.ErrCorrupt)
	}
	return cleanup, nil
}

// pinHostSockets keeps a READY Host's socket pins, after checking them
// against its directory note, before the Host is published.
func (p *Pool) pinHostSockets(cleanup hostSocketCleanupRecord) error {
	pin := hostSocketPinFromCleanup(cleanup)
	if err := p.validateHostDirectoryForPin(pin); err != nil {
		return err
	}
	p.socketPinMu.Lock()
	defer p.socketPinMu.Unlock()
	if p.socketPins == nil {
		p.socketPins = make(map[string]hostSocketPinRow)
	}
	p.socketPins[pin.Identity.SpawnID] = pin
	return nil
}

// loadHostSocketPin returns the pin of an exited Host, if any.
func (p *Pool) loadHostSocketPin(identity supervisor.ProcessIdentity) (hostSocketCleanupRecord, bool, error) {
	p.socketPinMu.RLock()
	pin, ok := p.socketPins[identity.SpawnID]
	p.socketPinMu.RUnlock()
	if !ok {
		return hostSocketCleanupRecord{}, false, nil
	}
	cleanup, err := hostSocketCleanupFromPin(p.config.RuntimeDir, identity, pin)
	if err == nil {
		err = p.validateHostDirectoryForPin(pin)
	}
	return cleanup, true, err
}

// deleteHostSocketPin removes the pin and the directory note after the exact
// cleanup; a missing one is already deleted.
func (p *Pool) deleteHostSocketPin(identity supervisor.ProcessIdentity, cleanup hostSocketCleanupRecord) error {
	// The exact FS cleanup, the directory's absence and the parent's sync
	// precede removing both.
	if cleanup.Identity != identity || cleanup.HostsPath != filepath.Join(p.config.RuntimeDir, "hosts") || !fsguard.IsPrivateDirectory(cleanup.Hosts) {
		return api.ErrFailedPrecondition
	}
	parent, err := privatedir.Open(cleanup.HostsPath, p.config.RuntimeDir)
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	var st unix.Stat_t
	if err := unix.Fstat(parent, &st); err != nil {
		return err
	}
	if !fsguard.SameIdentity(fsguard.IdentityFromStat(&st), cleanup.Hosts) {
		return api.ErrUncertainCleanup
	}
	if err := unix.Fstatat(parent, identity.SubjectID, &st, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(err, unix.ENOENT) {
		return errors.Join(api.ErrUncertainCleanup, err)
	}
	if err := unix.Fsync(parent); err != nil {
		return err
	}
	p.socketPinMu.Lock()
	defer p.socketPinMu.Unlock()
	delete(p.hostDirectories, identity.SubjectID)
	delete(p.socketPins, identity.SpawnID)
	return nil
}

// CleanupExitedHostSockets cleans the endpoints of an exited Host after the
// Supervisor has acknowledged this exact exit proof. It goes by the identity
// alone, not by any pool entry: through the Host's pin; without a pin, through
// its directory's allocation note (the directory and the endpoints in it are
// checked against the note and the Host's exited writers before the endpoints
// are unlinked and the directory removed); with neither, only when the
// identity-derived endpoint names are already absent (fail-closed). It never
// changes task ownership or reservation accounting.
func (p *Pool) CleanupExitedHostSockets(identity supervisor.ProcessIdentity, proof supervisor.ProcessExitProof) error {
	if p == nil || identity.Role != supervisor.RoleHost || identity.Validate() != nil || !proof.Matches(identity) {
		return api.ErrFailedPrecondition
	}
	cleanup, found, err := p.loadHostSocketPin(identity)
	if err != nil {
		return err
	}
	if !found {
		if allocated, err := p.cleanupAllocatedHostDirectory(identity); allocated || err != nil {
			return err
		}
		return verifyAbsentUnpinnedHostEndpoints(p.config.RuntimeDir, identity)
	}
	if err := cleanupHostSocketEndpointsWithFiles(cleanup, identity, proof, fsguard.Observed(p.socketFiles, hostSocketRetiredLog(p.config.Diag, identity))); err != nil {
		return err
	}
	return p.deleteHostSocketPin(identity, cleanup)
}
