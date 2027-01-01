package manager

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"golang.org/x/sys/unix"
)

// The caller holds the sandbox's retirement barrier: its entry in the Manager's
// live retirement table (bootstrap closed). Every TaskService run and every
// filesystem pin is checked before cleanup starts.
// This helper does not forget runs or the Manager's task outcomes.
// The caller must not hold m.mu; retiring contacts acquires that lock.
func (m *Manager) retireTaskServiceResources(ctx context.Context, sandbox string, directory taskServiceDirectoryRow, runs []rolerun.Identity) error {
	if ctx == nil || directory.SandboxID != sandbox || directory.SchemaVersion != diag.RecordSchema || (directory.Phase != "ready" && directory.Phase != "allocating") {
		return ErrFailedPrecondition
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	taskServices, dir, probe, err := m.taskServiceDirectoryPaths(sandbox)
	if err != nil {
		return err
	}
	expected := make(map[string]rolerun.Identity, len(runs))
	for _, identity := range runs {
		_, duplicate := expected[identity.RunID]
		if identity.Role != rolerun.RoleTaskService || identity.SubjectID != sandbox || identity.Validate() != nil || duplicate {
			return ErrFailedPrecondition
		}
		expected[identity.RunID] = identity
	}
	// The caller's census is every run the runner holds for the sandbox.
	for _, run := range m.deps.Runs.Runs(rolerun.RoleTaskService, sandbox) {
		if expected[run.Identity.RunID] != run.Identity {
			return ErrUncertainCleanup
		}
	}
	m.mu.Lock()
	noted, directoryRecorded := m.taskServiceDirectoryLocked(sandbox)
	socket, socketPublished := m.taskServiceSocketLocked(sandbox)
	m.mu.Unlock()
	if directoryRecorded && noted != directory {
		return ErrUncertainCleanup
	}
	identity, ownedSocket := expected[socket.Identity.RunID]
	ownedSocket = ownedSocket && identity == socket.Identity
	if socketPublished && (!ownedSocket || socket.Address != filepath.Join(dir, "task.sock") || socket.Device == 0 || socket.Inode == 0) {
		return ErrUncertainCleanup
	}
	if directory.Phase == "allocating" {
		if m.deps.GatewayAssignments != nil {
			return ErrUncertainCleanup
		}
		if !directoryRecorded || directory.TaskServices != (fsguard.Pin{}) || directory.Directory != (fsguard.Pin{}) || directory.Probe != (fsguard.Pin{}) {
			return ErrUncertainCleanup
		}
		if err := m.retireTaskServiceResourceWriters(ctx, runs); err != nil {
			return err
		}
		// Finish the existing allocation intent under its usual serialization.
		// It accepts only empty directories or an exactly recorded legacy socket;
		// it never adopts an unrecorded socket or a nonempty scratch tree.
		m.mu.Lock()
		ready, allocationErr := m.ensureTaskServiceDirectory(sandbox)
		m.mu.Unlock()
		if allocationErr != nil {
			return allocationErr
		}
		return m.retireTaskServiceResources(ctx, sandbox, ready, runs)
	}
	dirPresent, err := checkTaskServiceDirectoryPin(m.cfg.TaskServiceRuntimeDir, dir, directory.Directory)
	if err != nil {
		return err
	}
	probePresent, err := checkTaskServiceDirectoryPin(m.cfg.TaskServiceRuntimeDir, probe, directory.Probe)
	if err != nil {
		return err
	}
	// A missing note permits only a completed cleanup. Caller-supplied pins
	// cannot authorize mutation of resources whose pins were never noted.
	if !directoryRecorded && (dirPresent || probePresent || socketPublished) {
		return ErrUncertainCleanup
	}
	if dirPresent {
		if _, err := checkTaskServiceDirectoryPin(m.cfg.TaskServiceRuntimeDir, taskServices, directory.TaskServices); err != nil {
			return err
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if entry.Name() != "task.sock" && entry.Name() != "rootfs-probe" {
				return ErrUncertainCleanup
			}
		}
	}
	if socketPublished {
		if _, _, err := taskServiceSocketInode(socket.Address); err == nil {
			if err := verifyTaskServiceSocketInode(socket.Address, socket.Device, socket.Inode); err != nil {
				return err
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if !socketPublished && dirPresent {
		if info, err := os.Lstat(filepath.Join(dir, "task.sock")); err == nil {
			if m.deps.GatewayAssignments != nil || info.Mode()&os.ModeSocket == 0 || len(runs) == 0 {
				return ErrUncertainCleanup
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := m.retireTaskServiceResourceWriters(ctx, runs); err != nil {
		return err
	}
	publication, err := m.acquireGatewayPublication(ctx, sandbox)
	if err != nil {
		return err
	}
	defer publication.Release()
	if m.deps.GatewayAssignments != nil {
		if m.deps.LockGatewayTaskDirectoryAuthority == nil {
			return ErrFailedPrecondition
		}
		authority, err := m.deps.LockGatewayTaskDirectoryAuthority(sandbox)
		if err != nil {
			return err
		}
		defer authority.Release()
	}
	m.mu.Lock()
	snapshotErr := m.checkTaskServiceSocketRetirementSnapshot(sandbox, socket, socketPublished)
	m.mu.Unlock()
	if snapshotErr != nil {
		return snapshotErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if probePresent {
		if err := m.clearTaskServiceProbeScratch(directory); err != nil {
			return err
		}
	}
	if dirPresent {
		fd, err := privatedir.Open(dir, m.cfg.TaskServiceRuntimeDir)
		if err != nil {
			return err
		}
		defer unix.Close(fd)
		var actual unix.Stat_t
		if err := unix.Fstat(fd, &actual); err != nil {
			return err
		}
		if !fsguard.SameIdentity(fsguard.IdentityFromStat(&actual), directory.Directory.At(dir)) {
			return ErrUncertainCleanup
		}
		if socketPublished {
			pin := fsguard.Identity{Path: socket.Address, Device: socket.Device, Inode: socket.Inode, UID: uint32(os.Geteuid()), Mode: unix.S_IFSOCK | 0o600}
			if err := unlinkExactTaskServiceTaskSocket(fd, pin, fsguard.Observed(m.socketFiles, taskServiceSocketRetiredLog(m.cfg.Diag, socket.Identity))); err != nil {
				return err
			}
		} else if m.deps.GatewayAssignments == nil {
			if err := unlinkUnpinnedTaskServiceTaskSocket(fd, fsguard.OrReal(m.socketFiles)); err != nil {
				return err
			}
		} else if _, err := os.Lstat(filepath.Join(dir, "task.sock")); !errors.Is(err, os.ErrNotExist) {
			return ErrUncertainCleanup
		}
		if probePresent {
			if _, err := checkTaskServiceDirectoryPin(m.cfg.TaskServiceRuntimeDir, probe, directory.Probe); err != nil {
				return err
			}
			if err := unix.Unlinkat(fd, "rootfs-probe", unix.AT_REMOVEDIR); err != nil && !errors.Is(err, unix.ENOENT) {
				return err
			}
		}
		if err := unix.Fsync(fd); err != nil {
			return err
		}
		parent, err := privatedir.Open(taskServices, m.cfg.TaskServiceRuntimeDir)
		if err != nil {
			return err
		}
		defer unix.Close(parent)
		var parentStat, childStat unix.Stat_t
		if err := unix.Fstat(parent, &parentStat); err != nil {
			return err
		}
		if !fsguard.SameIdentity(fsguard.IdentityFromStat(&parentStat), directory.TaskServices.At(taskServices)) {
			return ErrUncertainCleanup
		}
		if err := unix.Fstatat(parent, sandbox, &childStat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if !fsguard.SameIdentity(fsguard.IdentityFromStat(&childStat), directory.Directory.At(dir)) {
			return ErrUncertainCleanup
		}
		if err := unix.Unlinkat(parent, sandbox, unix.AT_REMOVEDIR); err != nil && !errors.Is(err, unix.ENOENT) {
			return err
		}
		if err := unix.Fsync(parent); err != nil {
			return err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkTaskServiceSocketRetirementSnapshot(sandbox, socket, socketPublished); err != nil {
		return err
	}
	delete(m.taskServiceSockets, sandbox)
	delete(m.taskServiceDirectories, sandbox)
	return nil
}

func (m *Manager) acquireGatewayPublication(ctx context.Context, sandbox string) (Hold, error) {
	if m.deps.GatewayAssignments == nil {
		return noHold{}, nil
	}
	if m.deps.AcquireGatewayPublicationLock == nil {
		return nil, ErrFailedPrecondition
	}
	return m.deps.AcquireGatewayPublicationLock(ctx, sandbox)
}

// Caller holds m.mu, excluding a socket publication during compare/delete.
func (m *Manager) checkTaskServiceSocketRetirementSnapshot(sandbox string, expected TaskServiceSocketRecord, existed bool) error {
	if current, ok := m.taskServiceSocketLocked(sandbox); ok != existed || ok && current != expected {
		return ErrUncertainCleanup
	}
	return nil
}

// retireTaskServiceResourceWriters ends every TaskService run of the census (a run
// that failed to start may still be running, and is stopped here) and retires
// its contacts.
func (m *Manager) retireTaskServiceResourceWriters(ctx context.Context, runs []rolerun.Identity) error {
	for _, identity := range runs {
		proof, err := m.deps.Runs.Stop(ctx, identity)
		if err != nil {
			return err
		}
		if !proof.Matches(identity) {
			return ErrUncertainCleanup
		}
		if err := m.retireTaskServiceContacts(identity, proof); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func checkTaskServiceDirectoryPin(runtimeDir, path string, pin fsguard.Pin) (bool, error) {
	expected := pin.At(path)
	if !fsguard.IsPrivateDirectory(expected) {
		return false, ErrCorrupt
	}
	root, err := privatedir.Open(runtimeDir, runtimeDir)
	if err != nil {
		return false, err
	}
	defer unix.Close(root)
	fd, err := privatedir.Open(path, runtimeDir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var st unix.Stat_t
	if err := errors.Join(unix.Fstat(fd, &st), unix.Close(fd)); err != nil {
		return false, err
	}
	actual := fsguard.IdentityFromStat(&st)
	if !fsguard.SameIdentity(actual, expected) {
		return false, ErrUncertainCleanup
	}
	return true, nil
}

func unlinkExactTaskServiceTaskSocket(parent int, expected fsguard.Identity, files fsguard.Operations) error {
	var current unix.Stat_t
	err := files.Fstatat(parent, "task.sock", &current, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	actual := fsguard.IdentityFromStat(&current)
	if err := fsguard.SocketRefusal(actual, expected, ErrUncertainCleanup); err != nil {
		return err
	}
	if err := files.Unlinkat(parent, "task.sock", 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}
	return nil
}

// taskServiceSocketRetiredLog records the unlink of a sandbox's TaskService socket;
// nil (nothing to record) when writer is nil. A run has no PID.
func taskServiceSocketRetiredLog(writer *diaglog.Writer, identity rolerun.Identity) func(name string) {
	if writer == nil {
		return nil
	}
	return func(name string) {
		r := diag.New(diag.LevelInfo, diag.EventSocketRetired)
		r.Component, r.Op, r.Result = diag.ComponentSupervisor, "retire", diag.ResultOK
		switch {
		case identity.Role == rolerun.RoleTaskService && name == "task.sock":
			r.Set(diag.IDSandbox, identity.SubjectID).Str(diag.FieldSource, "manager").Str(diag.FieldResource, "task_service_socket")
		default:
			return
		}
		r.Str(diag.FieldRole, string(identity.Role))
		writer.Emit(r)
	}
}
