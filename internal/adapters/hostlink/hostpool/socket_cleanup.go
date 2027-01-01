package hostpool

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

// hostSocketCleanupRecord pins the manager-created directory and both Host
// endpoints at successful readiness. Cleanup later uses these identities only
// after the exact Supervisor cgroup-empty proof has been acknowledged.
type hostSocketCleanupRecord struct {
	Identity  supervisor.ProcessIdentity
	HostsPath string
	HostName  string
	Hosts     fsguard.Identity
	Directory fsguard.Identity
	Control   fsguard.Identity
	Invoke    fsguard.Identity
}

type hostSocketDirectoryPin struct {
	HostsPath string
	HostName  string
	Hosts     fsguard.Identity
	Directory fsguard.Identity
}

func pinHostSocketDirectory(hostsPath, hostDir string) (hostSocketDirectoryPin, error) {
	var pin hostSocketDirectoryPin
	if !filepath.IsAbs(hostsPath) || filepath.Clean(hostsPath) != hostsPath ||
		!filepath.IsAbs(hostDir) || filepath.Clean(hostDir) != hostDir ||
		filepath.Dir(hostDir) != hostsPath || !fsguard.ValidID(filepath.Base(hostDir)) {
		return pin, api.ErrInvalidConfig
	}
	if err := fsguard.ValidatePrivateDirectory(hostsPath); err != nil {
		return pin, fmt.Errorf("validate Host socket parent: %w", err)
	}
	if err := fsguard.ValidatePrivateDirectory(hostDir); err != nil {
		return pin, fmt.Errorf("validate Host socket directory: %w", err)
	}
	parent, err := privateDirectoryIdentity(hostsPath, filepath.Dir(hostsPath))
	if err != nil || !fsguard.IsPrivateDirectory(parent) {
		return pin, fmt.Errorf("pin Host socket parent identity: %w", firstHostSocketError(err))
	}
	directory, err := privateDirectoryIdentity(hostDir, filepath.Dir(hostsPath))
	if err != nil || !fsguard.IsPrivateDirectory(directory) {
		return pin, fmt.Errorf("pin Host socket directory identity: %w", firstHostSocketError(err))
	}
	return hostSocketDirectoryPin{
		HostsPath: hostsPath,
		HostName:  filepath.Base(hostDir),
		Hosts:     parent,
		Directory: directory,
	}, nil
}

func captureHostSocketCleanup(
	identity supervisor.ProcessIdentity,
	pin hostSocketDirectoryPin,
	controlPath, invokePath string,
) (hostSocketCleanupRecord, error) {
	var record hostSocketCleanupRecord
	hostDir := filepath.Join(pin.HostsPath, pin.HostName)
	if identity.Validate() != nil || identity.Role != supervisor.RoleHost ||
		!filepath.IsAbs(pin.HostsPath) || filepath.Clean(pin.HostsPath) != pin.HostsPath ||
		!fsguard.ValidID(pin.HostName) || filepath.Base(hostDir) != identity.SubjectID ||
		controlPath != filepath.Join(hostDir, "control.sock") ||
		invokePath != filepath.Join(hostDir, "invoke.sock") || controlPath == invokePath ||
		!fsguard.IsPrivateDirectory(pin.Hosts) || !fsguard.IsPrivateDirectory(pin.Directory) {
		return record, api.ErrInvalidConfig
	}
	if err := fsguard.ValidatePrivateDirectory(pin.HostsPath); err != nil {
		return record, fmt.Errorf("validate Host socket parent at readiness: %w", err)
	}
	if err := fsguard.ValidatePrivateDirectory(hostDir); err != nil {
		return record, fmt.Errorf("validate Host socket directory at readiness: %w", err)
	}
	parent, err := privateDirectoryIdentity(pin.HostsPath, filepath.Dir(pin.HostsPath))
	if err != nil || !fsguard.SameIdentity(parent, pin.Hosts) {
		return record, fmt.Errorf("recheck Host socket parent identity: %w", firstHostSocketError(err))
	}
	directory, err := privateDirectoryIdentity(hostDir, filepath.Dir(pin.HostsPath))
	if err != nil || !fsguard.SameIdentity(directory, pin.Directory) {
		return record, fmt.Errorf("recheck Host socket directory identity: %w", firstHostSocketError(err))
	}
	control, err := hostSocketPathIdentity(controlPath)
	if err != nil {
		return record, fmt.Errorf("capture control socket identity: %w", err)
	}
	invoke, err := hostSocketPathIdentity(invokePath)
	if err != nil {
		return record, fmt.Errorf("capture invoke socket identity: %w", err)
	}
	uid := uint32(os.Geteuid())
	if control.UID != uid || invoke.UID != uid {
		return record, api.ErrFailedPrecondition
	}
	return hostSocketCleanupRecord{
		Identity:  identity,
		HostsPath: pin.HostsPath,
		HostName:  pin.HostName,
		Hosts:     pin.Hosts,
		Directory: pin.Directory,
		Control:   control,
		Invoke:    invoke,
	}, nil
}

func cleanupHostSocketEndpointsWithFiles(record hostSocketCleanupRecord, identity supervisor.ProcessIdentity, proof supervisor.ProcessExitProof, files fsguard.Operations) error {
	files = fsguard.OrReal(files)
	if identity != record.Identity || identity.Role != supervisor.RoleHost || identity.Validate() != nil || !proof.Matches(identity) {
		return fsguard.Refusal(api.ErrFailedPrecondition, "owner_unproven")
	}
	if record.HostName != identity.SubjectID ||
		!filepath.IsAbs(record.HostsPath) || filepath.Clean(record.HostsPath) != record.HostsPath ||
		!fsguard.ValidID(record.HostName) || record.Control.Path != filepath.Join(record.HostsPath, record.HostName, "control.sock") ||
		record.Invoke.Path != filepath.Join(record.HostsPath, record.HostName, "invoke.sock") {
		return fsguard.Refusal(api.ErrFailedPrecondition, "not_reserved")
	}

	parentFD, err := privatedir.Open(record.HostsPath, filepath.Dir(record.HostsPath))
	if errors.Is(err, unix.ENOENT) {
		return nil // The manager-owned Host directory was already removed.
	}
	if err != nil {
		return fmt.Errorf("open Host socket parent for cleanup: %w", err)
	}
	defer unix.Close(parentFD)
	var parentStat unix.Stat_t
	if err := unix.Fstat(parentFD, &parentStat); err != nil {
		return fmt.Errorf("stat Host socket parent for cleanup: %w", err)
	}
	if err := fsguard.DirectoryRefusal(fsguard.IdentityFromStat(&parentStat), record.Hosts, api.ErrFailedPrecondition); err != nil {
		return err
	}

	var currentDir unix.Stat_t
	err = files.Fstatat(parentFD, record.HostName, &currentDir, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return nil // A prior exact cleanup already removed this Host directory.
	}
	if err != nil {
		return fmt.Errorf("inspect Host socket directory for cleanup: %w", err)
	}
	if err := fsguard.DirectoryRefusal(fsguard.IdentityFromStat(&currentDir), record.Directory, api.ErrFailedPrecondition); err != nil {
		return err
	}
	dirFD, err := unix.Openat(parentFD, record.HostName, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return fmt.Errorf("open exact Host socket directory for cleanup: %w", err)
	}
	defer unix.Close(dirFD)
	var openedDir unix.Stat_t
	if err := unix.Fstat(dirFD, &openedDir); err != nil {
		return fmt.Errorf("stat opened Host socket directory: %w", err)
	}
	if err := fsguard.DirectoryRefusal(fsguard.IdentityFromStat(&openedDir), record.Directory, api.ErrFailedPrecondition); err != nil {
		return err
	}

	// Validate both names before unlinking either. Missing names are allowed
	// because a prior cleanup attempt may already have removed that exact path.
	controlPresent, err := verifyHostSocketAt(dirFD, "control.sock", record.Control, files)
	if err != nil {
		return fmt.Errorf("verify control socket before cleanup: %w", err)
	}
	invokePresent, err := verifyHostSocketAt(dirFD, "invoke.sock", record.Invoke, files)
	if err != nil {
		return fmt.Errorf("verify invoke socket before cleanup: %w", err)
	}
	if controlPresent {
		if err := unlinkExactHostSocket(dirFD, "control.sock", record.Control, files); err != nil {
			return fmt.Errorf("unlink exact control socket: %w", err)
		}
	}
	if invokePresent {
		if err := unlinkExactHostSocket(dirFD, "invoke.sock", record.Invoke, files); err != nil {
			return fmt.Errorf("unlink exact invoke socket: %w", err)
		}
	}

	// Remove only this now-empty directory. Any foreign or unexpected entry
	// makes rmdir fail and is left untouched.
	var beforeRmdir unix.Stat_t
	err = files.Fstatat(parentFD, record.HostName, &beforeRmdir, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("recheck Host socket directory before rmdir: %w", err)
	}
	if err := fsguard.DirectoryRefusal(fsguard.IdentityFromStat(&beforeRmdir), record.Directory, api.ErrFailedPrecondition); err != nil {
		return err
	}
	if err := files.Unlinkat(parentFD, record.HostName, unix.AT_REMOVEDIR); err != nil {
		return fmt.Errorf("remove empty Host socket directory: %w", err)
	}
	return nil
}

// verifyAbsentUnpinnedHostEndpoints is for a Host with neither a socket pin nor
// a directory allocation note: it ended before its READY sockets were pinned,
// or an earlier cleanup removed them.
// Without a pin the Manager cannot prove which inodes are its own, so after the
// caller has checked the exact Supervisor exit proof and ACK, this helper may
// accept only absence at the deterministic identity-derived paths.
// It deliberately never unlinks an endpoint, removes a directory, or treats
// filesystem state as process-exit or task-ownership evidence.
func verifyAbsentUnpinnedHostEndpoints(runtimeDir string, identity supervisor.ProcessIdentity) error {
	if identity.Validate() != nil || identity.Role != supervisor.RoleHost ||
		!filepath.IsAbs(runtimeDir) || filepath.Clean(runtimeDir) != runtimeDir ||
		fsguard.ContainsNUL(runtimeDir) || len(runtimeDir) > fsguard.MaxPathBytes ||
		!fsguard.ValidID(identity.SubjectID) ||
		len(filepath.Join(runtimeDir, "hosts", identity.SubjectID, "control.sock")) >= 108 ||
		len(filepath.Join(runtimeDir, "hosts", identity.SubjectID, "invoke.sock")) >= 108 {
		return api.ErrFailedPrecondition
	}
	if err := fsguard.ValidatePrivateDirectory(runtimeDir); err != nil {
		return fmt.Errorf("validate trusted Host runtime path for unpinned cleanup: %w", err)
	}

	runtimeFD, err := privatedir.Open(runtimeDir, runtimeDir)
	if err != nil {
		return fmt.Errorf("open trusted Host runtime directory: %w", err)
	}
	defer unix.Close(runtimeFD)
	var runtimeStat unix.Stat_t
	if err := unix.Fstat(runtimeFD, &runtimeStat); err != nil || !fsguard.IsPrivateDirectory(fsguard.IdentityFromStat(&runtimeStat)) {
		return fmt.Errorf("verify trusted Host runtime directory: %w", firstHostSocketError(err))
	}

	hostsFD, err := unix.Openat(runtimeFD, "hosts", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil // No Host socket namespace exists beneath the trusted runtime.
	}
	if err != nil {
		return fmt.Errorf("open trusted Host socket namespace: %w", err)
	}
	defer unix.Close(hostsFD)
	var hostsStat unix.Stat_t
	if err := unix.Fstat(hostsFD, &hostsStat); err != nil || !fsguard.IsPrivateDirectory(fsguard.IdentityFromStat(&hostsStat)) {
		return fmt.Errorf("verify trusted Host socket namespace: %w", firstHostSocketError(err))
	}

	hostFD, err := unix.Openat(hostsFD, identity.SubjectID, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil // This exact Host directory and both endpoint names are absent.
	}
	if err != nil {
		return fmt.Errorf("open identity-derived Host socket directory: %w", err)
	}
	defer unix.Close(hostFD)
	var hostStat unix.Stat_t
	if err := unix.Fstat(hostFD, &hostStat); err != nil || !fsguard.IsPrivateDirectory(fsguard.IdentityFromStat(&hostStat)) {
		return fmt.Errorf("verify identity-derived Host socket directory: %w", firstHostSocketError(err))
	}

	for _, name := range []string{"control.sock", "invoke.sock"} {
		var endpoint unix.Stat_t
		err := unix.Fstatat(hostFD, name, &endpoint, unix.AT_SYMLINK_NOFOLLOW)
		if errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil {
			return fmt.Errorf("inspect unpinned Host endpoint %s: %w", name, err)
		}
		// Any extant entry is unowned from this Manager's point of view. Keep
		// it in place, even if it happens to be a socket with expected mode.
		return fmt.Errorf("unpinned Host endpoint %s still exists: %w", name, api.ErrFailedPrecondition)
	}
	return nil
}

func verifyHostSocketCleanupRecord(record hostSocketCleanupRecord) error {
	if record.Identity.Role != supervisor.RoleHost || record.Identity.Validate() != nil ||
		!fsguard.ValidID(record.HostName) || record.Identity.SubjectID != record.HostName ||
		record.Control.Path != filepath.Join(record.HostsPath, record.HostName, "control.sock") ||
		record.Invoke.Path != filepath.Join(record.HostsPath, record.HostName, "invoke.sock") {
		return api.ErrFailedPrecondition
	}
	parent, err := privateDirectoryIdentity(record.HostsPath, filepath.Dir(record.HostsPath))
	if err != nil || !fsguard.SameIdentity(parent, record.Hosts) || !fsguard.IsPrivateDirectory(parent) {
		return fmt.Errorf("Host socket parent changed after dial: %w", firstHostSocketError(err))
	}
	hostDir := filepath.Join(record.HostsPath, record.HostName)
	directory, err := privateDirectoryIdentity(hostDir, filepath.Dir(record.HostsPath))
	if err != nil || !fsguard.SameIdentity(directory, record.Directory) || !fsguard.IsPrivateDirectory(directory) {
		return fmt.Errorf("Host socket directory changed after dial: %w", firstHostSocketError(err))
	}
	for _, item := range []struct {
		path     string
		expected fsguard.Identity
	}{{filepath.Join(hostDir, "control.sock"), record.Control}, {filepath.Join(hostDir, "invoke.sock"), record.Invoke}} {
		actual, err := hostSocketPathIdentity(item.path)
		if err != nil || !fsguard.SameIdentity(actual, item.expected) {
			return fmt.Errorf("Host socket changed after dial: %w", firstHostSocketError(err))
		}
	}
	return nil
}

func verifyHostSocketAt(dirFD int, name string, expected fsguard.Identity, files fsguard.Operations) (bool, error) {
	if name != "control.sock" && name != "invoke.sock" {
		return false, fsguard.Refusal(api.ErrInvalidConfig, "not_reserved")
	}
	var current unix.Stat_t
	err := files.Fstatat(dirFD, name, &current, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	actual := fsguard.IdentityFromStat(&current)
	if err := fsguard.SocketRefusal(actual, expected, api.ErrFailedPrecondition); err != nil {
		return false, err
	}
	return true, nil
}

func unlinkExactHostSocket(dirFD int, name string, expected fsguard.Identity, files fsguard.Operations) error {
	present, err := verifyHostSocketAt(dirFD, name, expected, files)
	if err != nil || !present {
		return firstHostSocketError(err)
	}
	if err := files.Unlinkat(dirFD, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}
	return nil
}

func hostPathIdentity(path string) (fsguard.Identity, error) {
	var stat unix.Stat_t
	if err := unix.Lstat(path, &stat); err != nil {
		return fsguard.Identity{}, err
	}
	identity := fsguard.IdentityFromStat(&stat)
	identity.Path = path
	return identity, nil
}

func privateDirectoryIdentity(path, runtimeDir string) (fsguard.Identity, error) {
	fd, err := privatedir.Open(path, runtimeDir)
	if err != nil {
		return fsguard.Identity{}, err
	}
	var st unix.Stat_t
	if err := errors.Join(unix.Fstat(fd, &st), unix.Close(fd)); err != nil {
		return fsguard.Identity{}, err
	}
	identity := fsguard.IdentityFromStat(&st)
	identity.Path = path
	return identity, nil
}

func hostSocketPathIdentity(path string) (fsguard.Identity, error) {
	identity, err := hostPathIdentity(path)
	if err != nil {
		return fsguard.Identity{}, err
	}
	if err := fsguard.SocketRefusal(identity, identity, api.ErrFailedPrecondition); err != nil {
		return fsguard.Identity{}, err
	}
	return identity, nil
}

func firstHostSocketError(err error) error {
	if err != nil {
		return err
	}
	return api.ErrFailedPrecondition
}

// hostSocketRetiredLog records the unlink of a Host's control or invoke
// socket; nil (nothing to record) when writer is nil.
func hostSocketRetiredLog(writer *diaglog.Writer, identity supervisor.ProcessIdentity) func(name string) {
	if writer == nil {
		return nil
	}
	return func(name string) {
		r := diag.New(diag.LevelInfo, diag.EventSocketRetired)
		r.Component, r.Op, r.Result = diag.ComponentSupervisor, "retire", diag.ResultOK
		switch {
		case identity.Role == supervisor.RoleHost && name == "control.sock":
			r.Str(diag.FieldSource, "host_pool").Str(diag.FieldResource, "host_control_socket")
		case identity.Role == supervisor.RoleHost && name == "invoke.sock":
			r.Str(diag.FieldSource, "host_pool").Str(diag.FieldResource, "host_invoke_socket")
		default:
			return
		}
		r.Str(diag.FieldRole, string(identity.Role))
		if identity.PID > 0 {
			r.SetNum(diag.NumSubjectPID, int64(identity.PID)).SetNum(diag.NumSubjectStart, int64(identity.StartTimeTicks))
		}
		writer.Emit(r)
	}
}
