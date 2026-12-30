//go:build linux && amd64

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	managerSocketOwnerRecordKind = "manager-socket"
	managerSocketOwnerRecordID   = "owner"
	managerSocketOwnerSchema     = 1
	managerSocketPathMaxBytes    = 4096
	managerProcStatMaxBytes      = 4096
	linuxProcSuperMagic          = 0x9fa0
)

func procRootForManager() string { return "/proc" }

// managerProcFDDir is the procfs directory of this process's descriptors. The
// bound socket's mode is set through it (see chmodPinnedManagerSocket).
const managerProcFDDir = "/proc/self/fd"

type managerControlSocketRecord struct {
	SchemaVersion        uint32 `json:"schema_version"`
	ManagerBootID        string `json:"manager_boot_id"`
	DriverPID            int    `json:"driver_pid"`
	DriverStartTimeTicks uint64 `json:"driver_start_time_ticks"`
	SocketPath           string `json:"socket_path"`
	SocketDevice         uint64 `json:"socket_device"`
	SocketInode          uint64 `json:"socket_inode"`
}

func validateManagerControlSocketRecord(record managerControlSocketRecord, runtimeDir, configuredSocketPath string) error {
	if record.SchemaVersion != managerSocketOwnerSchema ||
		!validManagerBootID(record.ManagerBootID) ||
		record.DriverPID <= 0 ||
		record.DriverStartTimeTicks == 0 ||
		record.SocketDevice == 0 ||
		record.SocketInode == 0 {
		return errors.New("manager socket owner record has invalid identity fields")
	}
	if len(record.SocketPath) == 0 ||
		len(record.SocketPath) > managerSocketPathMaxBytes ||
		!cleanAbsolutePath(runtimeDir) ||
		!cleanAbsolutePath(record.SocketPath) ||
		!pathWithin(runtimeDir, record.SocketPath) ||
		record.SocketPath != configuredSocketPath {
		return errors.New("manager socket owner record path does not match configured socket")
	}
	return nil
}

func validManagerBootID(value string) bool {
	if len(value) != 32 {
		return false
	}
	for _, character := range value {
		if !(character >= '0' && character <= '9' || character >= 'a' && character <= 'f') {
			return false
		}
	}
	return true
}

func parseManagerProcStat(data []byte) (int, uint64, error) {
	if len(data) == 0 || len(data) > managerProcStatMaxBytes {
		return 0, 0, errors.New("process stat is empty or too large")
	}
	open := bytes.IndexByte(data, '(')
	close := bytes.LastIndexByte(data, ')')
	if open <= 0 || close <= open || close+1 >= len(data) || data[close+1] != ' ' {
		return 0, 0, errors.New("process stat command delimiters are malformed")
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data[:open])))
	if err != nil || pid <= 0 {
		return 0, 0, errors.New("process stat PID is invalid")
	}
	fields := strings.Fields(string(data[close+1:]))
	if len(fields) < 20 || len(fields[0]) != 1 {
		return 0, 0, errors.New("process stat is truncated before start-time ticks")
	}
	startTimeTicks, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil || startTimeTicks == 0 {
		return 0, 0, errors.New("process stat start-time ticks are invalid")
	}
	return pid, startTimeTicks, nil
}

type managerControlSocketIdentity struct {
	Path   string
	Device uint64
	Inode  uint64
}

type managerControlSocketOwner struct {
	socketFiles        managerSocketFileOperations
	mu                 sync.Mutex
	writerLock         *managerRuntimeWriterLock
	runtimeDir         string
	runtimeDirFD       int
	runtimeDevice      uint64
	runtimeInode       uint64
	socketPath         string
	socketParentFD     int
	socketParentDevice uint64
	socketParentInode  uint64
	socketName         string
	procFDDir          string
	managerBootID      string
	driverPID          int
	driverStart        uint64
	reconciled         bool
	placement          bool
	// socketLock is the writer lock of the socket's directory where that is below
	// the runtime directory, whose lock is writerLock. It is held until Close.
	socketLock *managerRuntimeWriterLock
	// boundRecord is the ownership of the socket this process bound, from
	// Listen until CleanupOwned removes it.
	boundRecord *managerControlSocketRecord
	closed      bool
}

func newPlacementControlSocketOwner(ctx context.Context, lock *managerRuntimeWriterLock, runtimeDir, socketPath, managerBootID string) (*managerControlSocketOwner, error) {
	name := filepath.Base(socketPath)
	if filepath.Dir(socketPath) != runtimeDir || reservedRuntimeName(name) {
		return nil, errors.New("placement socket must be in the locked runtime directory and use an unreserved name")
	}
	owner, err := newManagerControlSocketOwner(ctx, lock, runtimeDir, socketPath, managerBootID)
	if err != nil {
		return nil, err
	}
	owner.placement = true
	return owner, nil
}

// newManagerControlSocketOwner takes the writer lock of the socket's directory
// too, waiting for it until ctx ends, if that is below the runtime directory: a
// mount can make it the runtime directory of another Manager, or the directory
// of another's socket, and only one of them may bind or remove a socket there.
func newManagerControlSocketOwner(ctx context.Context, lock *managerRuntimeWriterLock, runtimeDir, socketPath, managerBootID string) (*managerControlSocketOwner, error) {
	if lock == nil || !validManagerBootID(managerBootID) {
		return nil, errors.New("manager socket owner configuration is incomplete")
	}
	runtimeFD, parentFD, socketName, err := openManagerControlSocketParent(lock, runtimeDir, socketPath)
	if err != nil {
		return nil, err
	}
	runtimeDevice, runtimeInode, err := managerDirectoryIdentity(runtimeFD)
	if err != nil {
		_ = unix.Close(parentFD)
		_ = unix.Close(runtimeFD)
		return nil, err
	}
	parentDevice, parentInode, err := managerDirectoryIdentity(parentFD)
	if err != nil {
		_ = unix.Close(parentFD)
		_ = unix.Close(runtimeFD)
		return nil, err
	}
	startTicks, err := readCurrentManagerStartTimeTicks()
	if err != nil {
		_ = unix.Close(parentFD)
		_ = unix.Close(runtimeFD)
		return nil, err
	}
	owner := &managerControlSocketOwner{
		writerLock: lock,
		runtimeDir: runtimeDir, runtimeDirFD: runtimeFD, runtimeDevice: runtimeDevice, runtimeInode: runtimeInode,
		socketPath: socketPath, socketParentFD: parentFD, socketParentDevice: parentDevice, socketParentInode: parentInode,
		socketName: socketName, procFDDir: managerProcFDDir, managerBootID: managerBootID,
		driverPID: os.Getpid(), driverStart: startTicks,
	}
	if filepath.Dir(socketPath) != runtimeDir {
		if err = owner.checkSocketDirectory(); err == nil {
			owner.socketLock, err = acquireManagerRuntimeWriterLock(ctx, filepath.Dir(socketPath), parentFD)
		}
		if err != nil {
			_ = owner.Close()
			return nil, fmt.Errorf("lock the directory of the manager socket: %w", err)
		}
	}
	return owner, nil
}

// checkSocketDirectory refuses a directory for the socket that is, by a mount,
// the runtime directory or in what runv8 keeps there or in a runtime directory
// that a unit gives. parseArgs refuses the names it uses, but sees only the
// configured path, and the lock of the runtime directory would not be granted
// twice.
func (owner *managerControlSocketOwner) checkSocketDirectory() error {
	table, err := readMountTable()
	if err != nil {
		return err
	}
	at, _, err := table.placeOf(owner.socketParentFD)
	if err != nil {
		return err
	}
	for _, root := range runtimeDirectories(owner.runtimeDir) {
		names, _, err := table.namesBelow(root, at)
		if err != nil {
			return err
		}
		for _, name := range names {
			if name == "." && root == owner.runtimeDir {
				return errors.New("it is another name for the runtime directory")
			}
			if top, _, _ := strings.Cut(name, string(filepath.Separator)); reservedRuntimeName(top) {
				return fmt.Errorf("it is, or is in, %s in %s, %w", top, root, errReservedName)
			}
		}
	}
	return nil
}

func openManagerControlSocketParent(lock *managerRuntimeWriterLock, runtimeDir, socketPath string) (int, int, string, error) {
	if !cleanAbsolutePath(runtimeDir) ||
		!cleanAbsolutePath(socketPath) ||
		!pathWithin(runtimeDir, socketPath) ||
		len(socketPath) >= 108 {
		return -1, -1, "", errors.New("manager socket path is not a supported path below the runtime directory")
	}
	relative, err := filepath.Rel(runtimeDir, socketPath)
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(os.PathSeparator)) {
		return -1, -1, "", errors.New("manager socket path escapes runtime directory")
	}
	lock.mu.Lock()
	if lock.closed || lock.runtimeDirFD < 0 {
		lock.mu.Unlock()
		return -1, -1, "", errors.New("manager runtime writer lock is closed")
	}
	if lock.runtimePath != runtimeDir {
		lock.mu.Unlock()
		return -1, -1, "", errors.New("manager socket runtime path differs from the locked runtime path")
	}
	runtimeDevice, runtimeInode := lock.runtimeDev, lock.runtimeIno
	runtimeFD, err := unix.FcntlInt(uintptr(lock.runtimeDirFD), unix.F_DUPFD_CLOEXEC, 3)
	lock.mu.Unlock()
	if err != nil {
		return -1, -1, "", fmt.Errorf("duplicate pinned manager runtime directory: %w", err)
	}
	if err := validatePrivateDirectoryFD(runtimeDir, runtimeFD); err != nil {
		_ = unix.Close(runtimeFD)
		return -1, -1, "", err
	}
	if err := verifyManagerDirectoryPath(runtimeDir, runtimeFD, runtimeDevice, runtimeInode); err != nil {
		_ = unix.Close(runtimeFD)
		return -1, -1, "", err
	}
	parentRelative := filepath.Dir(relative)
	parentBaseFD, err := unix.FcntlInt(uintptr(runtimeFD), unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		_ = unix.Close(runtimeFD)
		return -1, -1, "", fmt.Errorf("duplicate pinned socket-parent base: %w", err)
	}
	parentFD := parentBaseFD
	if parentRelative != "." {
		parentFD, err = openPrivateDirectoryHierarchy(parentBaseFD, runtimeDir, parentRelative)
		_ = unix.Close(parentBaseFD)
		if err != nil {
			_ = unix.Close(runtimeFD)
			return -1, -1, "", err
		}
	}
	parentDevice, parentInode, err := managerDirectoryIdentity(parentFD)
	if err != nil {
		_ = unix.Close(parentFD)
		_ = unix.Close(runtimeFD)
		return -1, -1, "", err
	}
	if err := verifyManagerDirectoryPath(filepath.Dir(socketPath), parentFD, parentDevice, parentInode); err != nil {
		_ = unix.Close(parentFD)
		_ = unix.Close(runtimeFD)
		return -1, -1, "", err
	}
	return runtimeFD, parentFD, filepath.Base(relative), nil
}

func (owner *managerControlSocketOwner) verifyConfiguredDirectoryPaths() error {
	if err := verifyManagerDirectoryPath(owner.runtimeDir, owner.runtimeDirFD, owner.runtimeDevice, owner.runtimeInode); err != nil {
		return fmt.Errorf("verify locked manager runtime pathname: %w", err)
	}
	if err := verifyManagerDirectoryPath(filepath.Dir(owner.socketPath), owner.socketParentFD, owner.socketParentDevice, owner.socketParentInode); err != nil {
		return fmt.Errorf("verify pinned manager socket parent pathname: %w", err)
	}
	return nil
}

// Keep the borrowed writer lock live for the complete operation. Checking
// only in the constructor would allow an old owner to unlink after Close
// released the lock to a different Manager. The owner never closes this lock.
func (owner *managerControlSocketOwner) lockWriter(ctx context.Context) error {
	lock := owner.writerLock
	if lock == nil {
		return errors.New("manager socket owner has no runtime writer lock")
	}
	lock.mu.Lock()
	err := checkManagerContext(ctx)
	if err == nil && (lock.closed || lock.fd < 0 || lock.runtimeDirFD < 0 ||
		lock.runtimePath != owner.runtimeDir || lock.runtimeDev != owner.runtimeDevice || lock.runtimeIno != owner.runtimeInode) {
		err = errors.New("manager socket owner no longer holds its runtime writer lock")
	}
	if err == nil {
		err = validateManagerWriterLockIdentity(lock.runtimeDirFD, lock.fd)
	}
	if err == nil && owner.socketLock != nil {
		err = validateManagerWriterLockIdentity(owner.socketLock.runtimeDirFD, owner.socketLock.fd)
	}
	if err == nil {
		err = owner.verifyConfiguredDirectoryPaths()
	}
	if err != nil {
		lock.mu.Unlock()
	}
	return err
}

func (owner *managerControlSocketOwner) Reconcile(ctx context.Context) error {
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	if owner.closed || owner.socketParentFD < 0 {
		return errors.New("manager socket owner is closed")
	}
	if err := owner.lockWriter(ctx); err != nil {
		return err
	}
	defer owner.writerLock.mu.Unlock()
	if owner.reconciled || owner.boundRecord != nil {
		return errors.New("manager socket owner was already reconciled or bound")
	}
	if owner.placement {
		if err := owner.reconcilePlacement(ctx); err != nil {
			return err
		}
		if err := checkManagerContext(ctx); err != nil {
			return err
		}
		owner.reconciled = true
		return nil
	}
	if owner.socketLock != nil {
		if err := owner.reconcileBelow(ctx); err != nil {
			return err
		}
	}
	// No earlier Manager's ownership survives a restart, so the socket path
	// must be absent.
	_, statErr := owner.statSocketPath()
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	if errors.Is(statErr, unix.ENOENT) {
		owner.reconciled = true
		if err := checkManagerContext(ctx); err != nil {
			owner.reconciled = false
			return err
		}
		return nil
	}
	if statErr != nil {
		return fmt.Errorf("inspect unowned manager socket path: %w", statErr)
	}
	return errors.New("manager socket exists without an ownership record: owner_unproven")
}

// reconcileBelow removes what is at the socket's name in a directory below the
// runtime directory, where start_empty does not look, if it is a socket that no
// one serves on. It refuses a directory with something at the name of a placement
// Manager's pin, and leaves what is there as it is.
func (owner *managerControlSocketOwner) reconcileBelow(ctx context.Context) error {
	var left unix.Stat_t
	err := owner.fileOperations().Fstatat(owner.socketParentFD, placementSocketPinName, &left, unix.AT_SYMLINK_NOFOLLOW)
	if err == nil {
		return fmt.Errorf("the directory of the manager socket has a %s, a name that a placement Manager uses", placementSocketPinName)
	}
	if errors.Is(err, unix.ENOENT) {
		left, err = owner.statSocketPath()
	}
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect the directory of the manager socket: %w", err)
	}
	if err := owner.removeLeftSocket(ctx, owner.socketName, left, false); err != nil {
		return fmt.Errorf("remove the manager socket that is there: %w", err)
	}
	return nil
}

// privateManagerSocketControl sets the sockfs inode mode before Linux bind
// derives the filesystem socket mode from it. Changing process umask or
// chmodding the pathname after bind would leave a visible unsafe interval.
func privateManagerSocketControl(_, _ string, raw syscall.RawConn) error {
	var chmodErr error
	controlErr := raw.Control(func(fd uintptr) {
		chmodErr = unix.Fchmod(int(fd), 0o600)
	})
	if err := errors.Join(controlErr, chmodErr); err != nil {
		return fmt.Errorf("set manager socket mode before bind: %w", err)
	}
	return nil
}

func (owner *managerControlSocketOwner) Listen(ctx context.Context, socketPath string) (*net.UnixListener, managerControlSocketIdentity, error) {
	if err := checkManagerContext(ctx); err != nil {
		return nil, managerControlSocketIdentity{}, err
	}
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if err := checkManagerContext(ctx); err != nil {
		return nil, managerControlSocketIdentity{}, err
	}
	if owner.closed || owner.socketParentFD < 0 || !owner.reconciled || owner.boundRecord != nil {
		return nil, managerControlSocketIdentity{}, errors.New("manager socket owner is not ready to bind")
	}
	if err := owner.lockWriter(ctx); err != nil {
		return nil, managerControlSocketIdentity{}, err
	}
	defer owner.writerLock.mu.Unlock()
	if socketPath != owner.socketPath {
		return nil, managerControlSocketIdentity{}, errors.New("manager socket bind path differs from the configured owner path: not_reserved")
	}
	if err := owner.verifyConfiguredDirectoryPaths(); err != nil {
		return nil, managerControlSocketIdentity{}, err
	}
	if _, err := owner.statSocketPath(); err == nil {
		return nil, managerControlSocketIdentity{}, errors.New("manager socket path appeared after ownership reconciliation")
	} else if !errors.Is(err, unix.ENOENT) {
		return nil, managerControlSocketIdentity{}, fmt.Errorf("inspect manager socket path before bind: %w", err)
	}
	if err := checkManagerContext(ctx); err != nil {
		return nil, managerControlSocketIdentity{}, err
	}
	bindName, bindPath := owner.socketName, owner.socketPath
	if owner.placement {
		bindName = placementSocketStageName
		bindPath = fmt.Sprintf("/proc/self/fd/%d/%s", owner.socketParentFD, bindName)
	}
	config := net.ListenConfig{Control: privateManagerSocketControl}
	bound, err := config.Listen(ctx, "unix", bindPath)
	if err != nil {
		return nil, managerControlSocketIdentity{}, fmt.Errorf("bind manager Unix socket: %w", err)
	}
	listener, ok := bound.(*net.UnixListener)
	if !ok {
		_ = bound.Close()
		return nil, managerControlSocketIdentity{}, errors.New("manager listener is not a Unix listener")
	}
	listener.SetUnlinkOnClose(false)
	closeListener := func(cause error) (*net.UnixListener, managerControlSocketIdentity, error) {
		_ = listener.Close()
		return nil, managerControlSocketIdentity{}, cause
	}
	if err := checkManagerContext(ctx); err != nil {
		return closeListener(err)
	}
	socketFD, pinned, err := pinManagerSocket(owner.socketParentFD, bindName)
	if err != nil {
		return closeListener(err)
	}
	defer unix.Close(socketFD)
	// pinManagerSocket already fstats and verifies socket type and euid. A
	// restrictive umask/default ACL must fail here, before the old chmod can
	// repair it. Keep the unrecorded inode under the existing failure policy.
	if pinned.Mode&0o7777 != 0o600 {
		return closeListener(errors.New("manager socket birth mode is not 0600"))
	}
	if err := checkManagerContext(ctx); err != nil {
		return closeListener(err)
	}
	if err := chmodPinnedManagerSocket(owner.procFDDir, socketFD, pinned); err != nil {
		return closeListener(fmt.Errorf("secure manager socket permissions through its pinned descriptor: %w", err))
	}
	if err := checkManagerContext(ctx); err != nil {
		return closeListener(err)
	}
	var actual unix.Stat_t
	err = owner.fileOperations().Fstatat(owner.socketParentFD, bindName, &actual, unix.AT_SYMLINK_NOFOLLOW)
	if err != nil {
		return closeListener(fmt.Errorf("capture bound manager socket identity: %w", err))
	}
	if actual.Mode&unix.S_IFMT != unix.S_IFSOCK || actual.Uid != uint32(os.Geteuid()) || actual.Mode&0o7777 != 0o600 {
		return closeListener(errors.New("bound manager socket did not have the expected private type and permissions"))
	}
	if actual.Dev != pinned.Dev || actual.Ino != pinned.Ino {
		return closeListener(errors.New("manager socket path no longer names the pinned socket"))
	}
	if err := owner.verifyConfiguredDirectoryPaths(); err != nil {
		return closeListener(err)
	}
	if err := checkManagerContext(ctx); err != nil {
		return closeListener(err)
	}
	record := managerControlSocketRecord{
		SchemaVersion: managerSocketOwnerSchema, ManagerBootID: owner.managerBootID,
		DriverPID: owner.driverPID, DriverStartTimeTicks: owner.driverStart,
		SocketPath: owner.socketPath, SocketDevice: uint64(actual.Dev), SocketInode: actual.Ino,
	}
	if err := validateManagerControlSocketRecord(record, owner.runtimeDir, owner.socketPath); err != nil {
		return closeListener(fmt.Errorf("validate current manager socket ownership record: %w", err))
	}
	if err := checkManagerContext(ctx); err != nil {
		return closeListener(err)
	}
	if owner.placement {
		if err := storePlacementSocketPin(owner, record); err != nil {
			return closeListener(fmt.Errorf("store placement socket ownership: %w", err))
		}
		if err := unix.Fsync(owner.socketParentFD); err != nil {
			return closeListener(fmt.Errorf("sync staged manager socket parent: %w", err))
		}
		if err := owner.verifyConfiguredDirectoryPaths(); err != nil {
			return closeListener(err)
		}
		var staged unix.Stat_t
		if err := owner.fileOperations().Fstatat(owner.socketParentFD, bindName, &staged, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return closeListener(fmt.Errorf("inspect staged placement socket: %w", err))
		}
		if err := managerSocketIdentityRefusal(staged, record); err != nil {
			return closeListener(fmt.Errorf("verify staged placement socket: %w", err))
		}
		if err := checkManagerContext(ctx); err != nil {
			return closeListener(err)
		}
		if err := unix.Renameat2(owner.socketParentFD, bindName, owner.socketParentFD, owner.socketName, unix.RENAME_NOREPLACE); err != nil {
			return closeListener(fmt.Errorf("publish placement socket: %w", err))
		}
		owner.boundRecord = &record
		return listener, managerControlSocketIdentity{Path: record.SocketPath, Device: record.SocketDevice, Inode: record.SocketInode}, nil
	}
	if err := unix.Fsync(owner.socketParentFD); err != nil {
		return closeListener(fmt.Errorf("sync bound manager socket parent: %w", err))
	}
	if err := checkManagerContext(ctx); err != nil {
		return closeListener(err)
	}
	owner.boundRecord = &record
	identity := managerControlSocketIdentity{Path: owner.socketPath, Device: uint64(actual.Dev), Inode: actual.Ino}
	if err := checkManagerContext(ctx); err != nil {
		// The socket is recorded as this process's: the identity goes back
		// with the error, and the caller removes the file through CleanupOwned.
		_ = listener.Close()
		return nil, identity, err
	}
	return listener, identity, nil
}

func (owner *managerControlSocketOwner) CleanupOwned(ctx context.Context, identity managerControlSocketIdentity) error {
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	if owner.closed || owner.socketParentFD < 0 || owner.boundRecord == nil {
		return errors.New("manager socket owner has no retained bound socket identity")
	}
	if err := owner.lockWriter(ctx); err != nil {
		return err
	}
	defer owner.writerLock.mu.Unlock()
	record := *owner.boundRecord
	if identity.Path != owner.socketPath || identity.Path != record.SocketPath ||
		identity.Device != record.SocketDevice || identity.Inode != record.SocketInode {
		return errors.New("cleanup identity does not match retained manager socket ownership")
	}
	if owner.placement {
		pin, err := loadPlacementSocketPin(owner)
		if err != nil || pin != record {
			return errors.New("placement socket pin does not match retained ownership")
		}
	}
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	actual, err := owner.statSocketPath()
	if contextErr := checkManagerContext(ctx); contextErr != nil {
		return contextErr
	}
	if errors.Is(err, unix.ENOENT) {
		if err := checkManagerContext(ctx); err != nil {
			return err
		}
		if err := unix.Fsync(owner.socketParentFD); err != nil {
			return fmt.Errorf("sync already-absent manager socket path: %w", err)
		}
		if err := checkManagerContext(ctx); err != nil {
			return err
		}
	} else if err != nil {
		return fmt.Errorf("inspect owned manager socket before cleanup: %w", err)
	} else {
		if err := managerSocketIdentityRefusal(actual, record); err != nil {
			return err
		}
		if err := checkManagerContext(ctx); err != nil {
			return err
		}
		actual, err = owner.statSocketPath()
		if err != nil {
			return fmt.Errorf("re-inspect owned manager socket before guarded unlink: %w", err)
		}
		if err := managerSocketIdentityRefusal(actual, record); err != nil {
			return err
		}
		if err := checkManagerContext(ctx); err != nil {
			return err
		}
		if err := owner.fileOperations().Unlinkat(owner.socketParentFD, owner.socketName, 0); err != nil {
			return fmt.Errorf("unlink owned manager socket inode: %w", err)
		}
		if err := checkManagerContext(ctx); err != nil {
			return err
		}
		if err := unix.Fsync(owner.socketParentFD); err != nil {
			return fmt.Errorf("sync owned manager socket removal: %w", err)
		}
		if err := checkManagerContext(ctx); err != nil {
			return err
		}
	}
	if err := checkManagerContext(ctx); err != nil {
		return err
	}
	if owner.placement {
		if err := owner.removePlacementPin(ctx, record); err != nil {
			return err
		}
	}
	owner.boundRecord = nil
	return nil
}

// dumpRecord gives the ownership of the bound socket, if any, after running
// inner, all under owner.mu, so that inner reads the rest of a dump at the same
// moment.
func (owner *managerControlSocketOwner) dumpRecord(inner func()) (managerControlSocketRecord, bool) {
	owner.mu.Lock()
	defer owner.mu.Unlock()
	inner()
	if owner.boundRecord == nil {
		return managerControlSocketRecord{}, false
	}
	return *owner.boundRecord, true
}

// pinManagerSocket opens the bound socket's inode relative to the pinned
// parent without following a final symlink. The result must be a socket owned
// by the effective UID.
func pinManagerSocket(parentFD int, name string) (int, unix.Stat_t, error) {
	fd, err := unix.Openat(parentFD, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, unix.Stat_t{}, fmt.Errorf("pin bound manager socket: %w", err)
	}
	var info unix.Stat_t
	if err := unix.Fstat(fd, &info); err != nil {
		_ = unix.Close(fd)
		return -1, unix.Stat_t{}, fmt.Errorf("inspect pinned manager socket: %w", err)
	}
	if info.Mode&unix.S_IFMT != unix.S_IFSOCK || info.Uid != uint32(os.Geteuid()) {
		_ = unix.Close(fd)
		return -1, unix.Stat_t{}, errors.New("pinned manager socket path is not a socket owned by this user")
	}
	return fd, info, nil
}

// chmodPinnedManagerSocket sets mode 0600 on the inode held by fd. fchmodat
// with AT_SYMLINK_NOFOLLOW needs fchmodat2 (Linux 6.6, or a backport), and a
// chmod of the path could follow a replaced name. The procfs descriptor link
// resolves to the pinned inode itself.
func chmodPinnedManagerSocket(procFDDir string, fd int, pinned unix.Stat_t) error {
	dirFD, err := unix.Open(procFDDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return fmt.Errorf("open process descriptor directory: %w", err)
	}
	defer unix.Close(dirFD)
	var fs unix.Statfs_t
	if err := unix.Fstatfs(dirFD, &fs); err != nil || uint64(fs.Type) != linuxProcSuperMagic {
		if err == nil {
			err = errors.New("process descriptor directory is not procfs")
		}
		return err
	}
	if err := unix.Fchmodat(dirFD, strconv.Itoa(fd), 0o600, 0); err != nil {
		return err
	}
	var after unix.Stat_t
	if err := unix.Fstat(fd, &after); err != nil {
		return fmt.Errorf("inspect pinned manager socket after chmod: %w", err)
	}
	if after.Dev != pinned.Dev || after.Ino != pinned.Ino || after.Mode&unix.S_IFMT != unix.S_IFSOCK ||
		after.Uid != uint32(os.Geteuid()) || after.Mode&0o7777 != 0o600 {
		return errors.New("pinned manager socket did not become a private socket")
	}
	return nil
}

func (owner *managerControlSocketOwner) statSocketPath() (unix.Stat_t, error) {
	var info unix.Stat_t
	if err := owner.fileOperations().Fstatat(owner.socketParentFD, owner.socketName, &info, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return unix.Stat_t{}, err
	}
	return info, nil
}

func (owner *managerControlSocketOwner) Close() error {
	if owner == nil {
		return nil
	}
	owner.mu.Lock()
	if owner.closed {
		owner.mu.Unlock()
		return nil
	}
	owner.closed = true
	fd, runtimeFD, socketLock := owner.socketParentFD, owner.runtimeDirFD, owner.socketLock
	owner.socketParentFD, owner.runtimeDirFD, owner.socketLock = -1, -1, nil
	owner.mu.Unlock()
	closeErr := socketLock.Close()
	if fd >= 0 {
		if err := unix.Close(fd); err != nil && closeErr == nil {
			closeErr = fmt.Errorf("close pinned manager socket directory: %w", err)
		}
	}
	if runtimeFD >= 0 {
		if err := unix.Close(runtimeFD); err != nil && closeErr == nil {
			closeErr = fmt.Errorf("close pinned manager runtime directory: %w", err)
		}
	}
	return closeErr
}

func readCurrentManagerStartTimeTicks() (uint64, error) {
	rootFD, err := unix.Open(procRootForManager(), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return 0, fmt.Errorf("open procfs for current manager identity: %w", err)
	}
	defer unix.Close(rootFD)
	var fs unix.Statfs_t
	if err := unix.Fstatfs(rootFD, &fs); err != nil || uint64(fs.Type) != linuxProcSuperMagic {
		if err == nil {
			err = errors.New("current process identity root is not procfs")
		}
		return 0, fmt.Errorf("validate procfs for current manager identity: %w", err)
	}
	pidName := strconv.Itoa(os.Getpid())
	pidFD, err := unix.Openat(rootFD, pidName, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return 0, fmt.Errorf("open current manager proc directory: %w", err)
	}
	defer unix.Close(pidFD)
	statFD, err := unix.Openat(pidFD, "stat", unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return 0, fmt.Errorf("open current manager proc stat: %w", err)
	}
	file := os.NewFile(uintptr(statFD), "current-manager-proc-stat")
	if file == nil {
		_ = unix.Close(statFD)
		return 0, errors.New("open current manager proc stat returned invalid descriptor")
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, managerProcStatMaxBytes+1))
	if err != nil || len(data) > managerProcStatMaxBytes {
		if err == nil {
			err = errors.New("current process stat exceeds bounded read")
		}
		return 0, fmt.Errorf("read current manager proc stat: %w", err)
	}
	pid, startTicks, err := parseManagerProcStat(data)
	if err != nil || pid != os.Getpid() {
		if err == nil {
			err = errors.New("current manager stat PID does not match this process")
		}
		return 0, fmt.Errorf("parse current manager process identity: %w", err)
	}
	return startTicks, nil
}

// checkManagerContext fails once ctx has ended or its deadline has passed. It is
// asked before a step that changes something is begun; a step that was begun in
// time is allowed to end.
func checkManagerContext(ctx context.Context) error {
	if ctx == nil {
		return errors.New("manager operation context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}
