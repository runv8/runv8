package manager

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/privatedir"
	"golang.org/x/sys/unix"
)

const managerTaskServiceDirectoryKind = "manager-task-service-directory"

type taskServiceDirectoryRow struct {
	SchemaVersion uint32      `json:"schema_version"`
	SandboxID     string      `json:"sandbox_id"`
	Phase         string      `json:"phase"`
	TaskServices  fsguard.Pin `json:"task_services"`
	Directory     fsguard.Pin `json:"directory"`
	Probe         fsguard.Pin `json:"probe"`
}

// taskServiceDirectoryLocked returns the directory note of sandbox, if any. Caller
// holds m.mu.
func (m *Manager) taskServiceDirectoryLocked(sandbox string) (taskServiceDirectoryRow, bool) {
	row, ok := m.taskServiceDirectories[sandbox]
	return row, ok
}

func (m *Manager) putTaskServiceDirectoryLocked(row taskServiceDirectoryRow) {
	if m.taskServiceDirectories == nil {
		m.taskServiceDirectories = make(map[string]taskServiceDirectoryRow)
	}
	m.taskServiceDirectories[row.SandboxID] = row
}

// taskServiceDirectory is taskServiceDirectoryLocked for a caller without m.mu.
func (m *Manager) taskServiceDirectory(sandbox string) (taskServiceDirectoryRow, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.taskServiceDirectoryLocked(sandbox)
}

func (m *Manager) taskServiceDirectoryPaths(sandbox string) (string, string, string, error) {
	if !fsguard.ValidID(sandbox) || !filepath.IsAbs(m.cfg.TaskServiceRuntimeDir) || filepath.Clean(m.cfg.TaskServiceRuntimeDir) != m.cfg.TaskServiceRuntimeDir {
		return "", "", "", ErrInvalidConfig
	}
	taskServices := filepath.Join(m.cfg.TaskServiceRuntimeDir, "task-services")
	directory := filepath.Join(taskServices, sandbox)
	return taskServices, directory, filepath.Join(directory, "rootfs-probe"), nil
}

// The caller holds m.mu and the sandbox publication lock.
func (m *Manager) publishGatewayTaskServiceDirectory(sandbox string) error {
	if m.poisoned || m.deps.GatewayAssignments == nil || m.deps.PublishGatewayTaskServiceDirectory == nil {
		return ErrManagerNotReady
	}
	parent, directory, probe, err := m.deps.PublishGatewayTaskServiceDirectory(sandbox)
	if err != nil {
		return err
	}
	row := taskServiceDirectoryRow{SchemaVersion: diag.RecordSchema, SandboxID: sandbox, Phase: "ready", TaskServices: parent, Directory: directory, Probe: probe}
	if noted, ok := m.taskServiceDirectoryLocked(sandbox); ok && noted != row {
		return ErrUncertainCleanup
	}
	if err := m.validateTaskServiceDirectory(row); err != nil {
		return err
	}
	m.putTaskServiceDirectoryLocked(row)
	return nil
}

// The allocation note precedes mkdir; no TaskService may start until the
// complete directory pins are noted. Interrupted allocations can adopt only
// empty directories, never an unpublished socket or scratch tree. Caller
// holds m.mu.
func (m *Manager) ensureTaskServiceDirectory(sandbox string) (taskServiceDirectoryRow, error) {
	row := taskServiceDirectoryRow{SchemaVersion: diag.RecordSchema, SandboxID: sandbox, Phase: "allocating"}
	if m.poisoned {
		return row, ErrManagerNotReady
	}
	_, directory, probe, err := m.taskServiceDirectoryPaths(sandbox)
	if err != nil {
		return row, err
	}
	runtimeFD, err := privatedir.Open(m.cfg.TaskServiceRuntimeDir, m.cfg.TaskServiceRuntimeDir)
	if err != nil {
		return row, err
	}
	defer unix.Close(runtimeFD)
	if noted, ok := m.taskServiceDirectoryLocked(sandbox); ok {
		row = noted
		if row.Phase == "ready" {
			return row, m.validateTaskServiceDirectory(row)
		}
	} else {
		m.putTaskServiceDirectoryLocked(row)
	}
	taskServicesFD, err := fsguard.MakePrivateDirectoryAt(runtimeFD, "task-services")
	if err != nil {
		return row, err
	}
	defer unix.Close(taskServicesFD)
	dirFD, err := fsguard.MakePrivateDirectoryAt(taskServicesFD, sandbox)
	if err != nil {
		return row, err
	}
	defer unix.Close(dirFD)
	entries, err := readPrivateDirectory(dirFD)
	if err != nil {
		return row, err
	}

	for _, entry := range entries {
		if entry.Name() == "task.sock" {
			address := filepath.Join(directory, "task.sock")
			if socket, ok := m.taskServiceSocketLocked(sandbox); !ok || socket.Address != address {
				return row, ErrUncertainCleanup
			} else if err := verifyTaskServiceSocketInode(address, socket.Device, socket.Inode); err != nil {
				return row, err
			}
			continue
		}
		if entry.Name() != "rootfs-probe" || !entry.IsDir() {
			return row, ErrUncertainCleanup
		}
		probeFD, err := privatedir.Open(probe, m.cfg.TaskServiceRuntimeDir)
		if err != nil {
			return row, err
		}
		scratch, readErr := readPrivateDirectory(probeFD)
		if err := errors.Join(readErr, unix.Close(probeFD)); err != nil {
			return row, err
		}
		if len(scratch) != 0 {
			return row, ErrUncertainCleanup
		}
	}
	probeFD, err := fsguard.MakePrivateDirectoryAt(dirFD, "rootfs-probe")
	if err != nil {
		return row, err
	}
	defer unix.Close(probeFD)
	for _, entry := range []struct {
		fd  int
		pin *fsguard.Pin
	}{{taskServicesFD, &row.TaskServices}, {dirFD, &row.Directory}, {probeFD, &row.Probe}} {
		var st unix.Stat_t
		if err := unix.Fstat(entry.fd, &st); err != nil {
			return row, err
		}
		identity := fsguard.IdentityFromStat(&st)
		if !fsguard.IsPrivateDirectory(identity) {
			return row, ErrUncertainCleanup
		}
		*entry.pin = fsguard.PinOf(identity)
	}
	for _, fd := range []int{probeFD, dirFD, taskServicesFD} {
		if err := unix.Fsync(fd); err != nil {
			return row, err
		}
	}
	row.Phase = "ready"
	m.putTaskServiceDirectoryLocked(row)
	return row, nil
}

func (m *Manager) validateTaskServiceDirectory(row taskServiceDirectoryRow) error {
	taskServices, directory, probe, err := m.taskServiceDirectoryPaths(row.SandboxID)
	if err != nil {
		return err
	}
	if row.SchemaVersion != diag.RecordSchema || row.Phase != "ready" {
		return ErrCorrupt
	}
	for path, pin := range map[string]fsguard.Pin{taskServices: row.TaskServices, directory: row.Directory, probe: row.Probe} {
		expected := pin.At(path)
		fd, err := privatedir.Open(path, m.cfg.TaskServiceRuntimeDir)
		if err != nil {
			return err
		}
		var st unix.Stat_t
		if err := errors.Join(unix.Fstat(fd, &st), unix.Close(fd)); err != nil {
			return err
		}
		actual := fsguard.IdentityFromStat(&st)
		if !fsguard.IsPrivateDirectory(expected) || !fsguard.SameIdentity(actual, expected) {
			return ErrUncertainCleanup
		}
	}
	return nil
}

// Filesystem-only operation. Its lifecycle caller must hold the sandbox's
// bootstrap barrier and already possess exact ended evidence for every
// TaskService run that could write here. A directory name or absence is never
// evidence of a run's end.
func (m *Manager) clearTaskServiceProbeScratch(row taskServiceDirectoryRow) error {
	if err := m.validateTaskServiceDirectory(row); err != nil {
		return err
	}
	_, _, probe, _ := m.taskServiceDirectoryPaths(row.SandboxID)
	fd, err := privatedir.Open(probe, m.cfg.TaskServiceRuntimeDir)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		return err
	}
	if !fsguard.SameIdentity(fsguard.IdentityFromStat(&stat), row.Probe.At(probe)) {
		return ErrUncertainCleanup
	}
	return removeTaskServiceProbeEntries(fd, true, 0)
}

func readPrivateDirectory(fd int) ([]os.DirEntry, error) {
	duplicate, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(duplicate), "owned runtime directory")
	entries, readErr := dir.ReadDir(-1)
	return entries, errors.Join(readErr, dir.Close())
}

func removeTaskServiceProbeEntries(parent int, top bool, depth int) error {
	if depth > 256 {
		return ErrUncertainCleanup
	}
	duplicate, err := unix.FcntlInt(uintptr(parent), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return err
	}
	dir := os.NewFile(uintptr(duplicate), "owned task service probe scratch")
	entries, readErr := dir.ReadDir(-1)
	closeErr := dir.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if top && !strings.HasPrefix(name, ".rootfs-probe-") {
			return ErrUncertainCleanup
		}
		var stat unix.Stat_t
		if err := unix.Fstatat(parent, name, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if stat.Uid != uint32(os.Geteuid()) {
			return ErrUncertainCleanup
		}
		switch stat.Mode & unix.S_IFMT {
		case unix.S_IFDIR:
			child, err := unix.Openat2(parent, name, &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV})
			if err != nil {
				return err
			}
			var opened unix.Stat_t
			if err := unix.Fstat(child, &opened); err != nil || opened.Dev != stat.Dev || opened.Ino != stat.Ino || opened.Uid != stat.Uid {
				_ = unix.Close(child)
				return ErrUncertainCleanup
			}
			err = removeTaskServiceProbeEntries(child, false, depth+1)
			closeErr := unix.Close(child)
			if err := errors.Join(err, closeErr); err != nil {
				return err
			}
			if err := unix.Unlinkat(parent, name, unix.AT_REMOVEDIR); err != nil {
				return err
			}
		case unix.S_IFREG:
			if stat.Nlink != 1 {
				return ErrUncertainCleanup
			}
			if err := unix.Unlinkat(parent, name, 0); err != nil {
				return err
			}
		case unix.S_IFCHR:
			if stat.Rdev != 0 || stat.Nlink != 1 {
				return ErrUncertainCleanup
			}
			if err := unix.Unlinkat(parent, name, 0); err != nil {
				return err
			}
		default:
			return ErrUncertainCleanup
		}
	}
	return unix.Fsync(parent)
}
