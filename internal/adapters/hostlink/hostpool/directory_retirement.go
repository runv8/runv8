package hostpool

import (
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/files/privatedir"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

type hostDirectoryWriter struct {
	record supervisor.ProcessRecord
	failed supervisor.FailedStartRetiredEvidence
}

// Only the unpublished starter may use this path, after Spawn returned no
// identity and no uncertain result. It is the sole producer of this HostID.
// The expired startup context cannot cancel the independent cleanup budget.
func (p *Pool) cleanupHostStartupFailure(hostID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), supervisor.MaxCleanupTimeout)
	defer cancel()
	row, ok := p.hostDirectory(hostID)
	if !ok {
		return supervisor.ErrNotFound
	}
	writers, err := p.confirmHostDirectoryWriters(ctx, row)
	if err != nil {
		return err
	}
	for _, writer := range writers {
		if writer.record.State != supervisor.StateFailedRetired || !writer.failed.Matches(writer.record) {
			return api.ErrUncertainCleanup
		}
	}
	if err := p.cleanupUnreadyHostDirectory(ctx, row); err != nil {
		return err
	}
	for _, writer := range writers {
		if err := p.spawn.ForgetFailedRetired(ctx, writer.record); err != nil {
			return err
		}
	}
	return nil
}

// cleanupDedicatedStartupFailure is cleanupHostStartupFailure for a dedicated
// Host that was never started or was ended and proved gone: the Manager bound
// the Host's two sockets itself, so they are in the directory with no process
// record that accounts for them. No Host holds them any more.
func (p *Pool) cleanupDedicatedStartupFailure(hostID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), supervisor.MaxCleanupTimeout)
	defer cancel()
	row, ok := p.hostDirectory(hostID)
	if !ok {
		return supervisor.ErrNotFound
	}
	return p.cleanupHostDirectory(ctx, row, true)
}

// How long after a failed cleanup of a dedicated Host's directory the next
// attempt is made: the wait doubles from the first to the longest.
const (
	leftDirectoryRetryFirst = time.Second
	leftDirectoryRetryMax   = 30 * time.Second
)

// CleanupLeftDirectories removes the directories of dedicated Hosts that failed
// to start and for which cleanupDedicatedStartupFailure failed too. It tries
// again until none is left or ctx, the Manager's life, ends. The worker of a
// start calls it once the start's result is published: the Pod's next start
// does not wait for it, and the Manager's Close does. It returns at once when
// nothing is left, or another worker is at it.
func (p *Pool) CleanupLeftDirectories(ctx context.Context) {
	p.mu.Lock()
	begin := len(p.leftDirectories) > 0 && !p.cleaningLeft
	if begin {
		p.cleaningLeft = true // for good when ctx ends: no start comes after that
	}
	p.mu.Unlock()
	if !begin {
		return
	}
	for delay := leftDirectoryRetryFirst; ; delay = min(2*delay, leftDirectoryRetryMax) {
		select {
		case <-ctx.Done():
			return // the next start of the Manager removes what is left
		case <-time.After(delay):
		}
		p.mu.RLock()
		left := p.leftDirectories
		p.mu.RUnlock()
		var kept []string
		for _, hostID := range left {
			if ctx.Err() != nil {
				return
			}
			if err := p.cleanupDedicatedStartupFailure(hostID); err != nil && !errors.Is(err, supervisor.ErrNotFound) {
				kept = append(kept, hostID)
			}
		}
		// Those behind the ones tried were added meanwhile. That none is left is
		// decided in one hold with the end of this call's turn, so that whoever
		// adds one after it takes the next.
		p.mu.Lock()
		p.leftDirectories = append(kept, p.leftDirectories[len(left):]...)
		more := len(p.leftDirectories) > 0
		p.cleaningLeft = more
		p.mu.Unlock()
		if !more {
			return
		}
	}
}

func validHostDirectoryRecord(row hostDirectoryRow) bool {
	return row.SchemaVersion == diag.RecordSchema && fsguard.ValidID(row.HostID) && fsguard.ValidID(row.ManagerBootID) && fsguard.ValidID(row.Group) &&
		fsguard.IsPrivateDirectory(row.Hosts.At("")) && row.Hosts.Inode != 0 &&
		(row.Phase == "allocating" && row.Directory == (fsguard.Pin{}) ||
			row.Phase == "ready" && fsguard.IsPrivateDirectory(row.Directory.At("")) && row.Directory.Inode != 0)
}

func (p *Pool) validateHostDirectoryForPin(pin hostSocketPinRow) error {
	row, ok := p.hostDirectory(pin.Identity.SubjectID)
	if !ok {
		return nil // No note to compare: it is removed together with the pin.
	}
	if !validHostDirectoryRecord(row) || row.Phase != "ready" || row.HostID != pin.Identity.SubjectID ||
		row.ManagerBootID != pin.Identity.ManagerBootID || row.Hosts != pin.Hosts || row.Directory != pin.Directory {
		return supervisor.ErrCorrupt
	}
	return nil
}

func (p *Pool) cleanupAllocatedHostDirectory(identity supervisor.ProcessIdentity) (bool, error) {
	row, ok := p.hostDirectory(identity.SubjectID)
	if !ok {
		return false, nil
	}
	if row.HostID != identity.SubjectID || row.ManagerBootID != identity.ManagerBootID {
		return true, supervisor.ErrCorrupt
	}
	ctx, cancel := context.WithTimeout(context.Background(), supervisor.MaxCleanupTimeout)
	defer cancel()
	return true, p.cleanupUnreadyHostDirectory(ctx, row)
}

func (p *Pool) hostDirectoryFullPin(row hostDirectoryRow) (bool, error) {
	p.socketPinMu.RLock()
	defer p.socketPinMu.RUnlock()
	// In SpawnID order, so that of several inconsistencies the same one is
	// always reported.
	for _, spawnID := range slices.Sorted(maps.Keys(p.socketPins)) {
		pin := p.socketPins[spawnID]
		if pin.Identity.SubjectID != row.HostID {
			continue
		}
		if row.Phase != "ready" || pin.Identity.ManagerBootID != row.ManagerBootID || pin.Hosts != row.Hosts || pin.Directory != row.Directory {
			return false, supervisor.ErrCorrupt
		}
		if _, err := hostSocketCleanupFromPin(p.config.RuntimeDir, pin.Identity, pin); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (p *Pool) confirmHostDirectoryWriters(ctx context.Context, row hostDirectoryRow) ([]hostDirectoryWriter, error) {
	processes, err := p.spawn.Processes(supervisor.RoleHost, row.HostID)
	if err != nil {
		return nil, err
	}
	var writers []hostDirectoryWriter
	for _, process := range processes {
		if row.Phase != "ready" || process.ManagerBootID != row.ManagerBootID {
			return nil, supervisor.ErrCorrupt
		}
		writer := hostDirectoryWriter{record: process}
		switch process.State {
		case supervisor.StateFailedRetired:
			writer.failed, err = p.spawn.ConfirmFailedRetired(ctx, process)
			if err != nil {
				return nil, err
			}
			if !writer.failed.Matches(process) {
				return nil, api.ErrUncertainCleanup
			}
		case supervisor.StateFenced, supervisor.StateRetired:
			evidence, err := p.spawn.Fence(ctx, process.Identity())
			if err != nil {
				return nil, err
			}
			proof, ok := evidence.(supervisor.ProcessExitedEvidence)
			if !ok || proof.Identity() != process.Identity() || !proof.Proof().Matches(process.Identity()) {
				return nil, api.ErrUncertainCleanup
			}
			if process.State == supervisor.StateFenced {
				if err := p.spawn.AcknowledgeExit(ctx, process.Identity(), proof); err != nil {
					return nil, err
				}
			}
			if writer.record, err = p.spawn.Process(process.SpawnID); err != nil {
				return nil, err
			}
		default:
			return nil, api.ErrUncertainCleanup // A live/unresolved writer is never fenced by directory recovery.
		}
		writers = append(writers, writer)
	}
	return writers, nil
}

func (p *Pool) cleanupUnreadyHostDirectory(ctx context.Context, row hostDirectoryRow) error {
	return p.cleanupHostDirectory(ctx, row, false)
}

// cleanupHostDirectory removes a Host directory that no Host serves. The two
// socket names it may hold are removed only when a process record accounts for
// them, or, with managerBound, when the Manager itself made them (a dedicated
// Host's sockets are bound by the Supervisor before any process exists).
func (p *Pool) cleanupHostDirectory(ctx context.Context, row hostDirectoryRow, managerBound bool) error {
	if ctx == nil || !validHostDirectoryRecord(row) {
		return supervisor.ErrCorrupt
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if current, ok := p.hostDirectory(row.HostID); !ok {
		return supervisor.ErrNotFound
	} else if current != row {
		return api.ErrUncertainCleanup
	}
	full, err := p.hostDirectoryFullPin(row)
	if err != nil {
		return err
	}
	if full {
		return api.ErrFailedPrecondition // Never bypass a READY endpoint pin's exact inode checks.
	}
	writers, err := p.confirmHostDirectoryWriters(ctx, row)
	if err != nil {
		return err
	}
	files := fsguard.OrReal(p.socketFiles)
	runtimeFD, err := privatedir.Open(p.config.RuntimeDir, p.config.RuntimeDir)
	if err != nil {
		return err
	}
	defer unix.Close(runtimeFD)
	parent, err := unix.Openat(runtimeFD, "hosts", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if errors.Is(err, unix.ENOENT) {
		p.deleteHostDirectory(row.HostID)
		return nil
	}
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	var parentStat unix.Stat_t
	if err := unix.Fstat(parent, &parentStat); err != nil {
		return err
	}
	if !fsguard.IsPrivateDirectory(fsguard.IdentityFromStat(&parentStat)) || fsguard.PinOf(fsguard.IdentityFromStat(&parentStat)) != row.Hosts {
		return api.ErrUncertainCleanup
	}
	var dirStat unix.Stat_t
	if err := files.Fstatat(parent, row.HostID, &dirStat, unix.AT_SYMLINK_NOFOLLOW); errors.Is(err, unix.ENOENT) {
		if err := unix.Fsync(parent); err != nil {
			return err
		}
		p.deleteHostDirectory(row.HostID)
		return nil
	} else if err != nil {
		return err
	}
	actual := fsguard.PinOf(fsguard.IdentityFromStat(&dirStat))
	if !fsguard.IsPrivateDirectory(actual.At("")) || row.Phase == "ready" && actual != row.Directory {
		return api.ErrUncertainCleanup
	}
	dir, err := unix.Openat(parent, row.HostID, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	var opened unix.Stat_t
	if err := unix.Fstat(dir, &opened); err != nil {
		return err
	}
	if fsguard.PinOf(fsguard.IdentityFromStat(&opened)) != actual {
		return api.ErrUncertainCleanup
	}
	duplicate, err := unix.FcntlInt(uintptr(dir), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(duplicate), "owned Host directory")
	names, readErr := file.Readdirnames(-1)
	closeErr := file.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return err
	}
	pins := make(map[string]fsguard.Pin)
	for _, name := range names {
		if len(writers) == 0 && !managerBound || row.Phase != "ready" || name != "control.sock" && name != "invoke.sock" {
			return api.ErrUncertainCleanup
		}
		var st unix.Stat_t
		if err := files.Fstatat(dir, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if st.Mode&unix.S_IFMT != unix.S_IFSOCK || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
			return api.ErrUncertainCleanup
		}
		pins[name] = fsguard.PinOf(fsguard.IdentityFromStat(&st))
	}
	if row.Phase == "allocating" {
		row.Phase, row.Directory = "ready", actual
		if err := errors.Join(unix.Fsync(dir), unix.Fsync(parent)); err != nil {
			return err
		}
		p.putHostDirectory(row)
	}
	for name, pin := range pins {
		var st unix.Stat_t
		if err := files.Fstatat(dir, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if fsguard.PinOf(fsguard.IdentityFromStat(&st)) != pin {
			return api.ErrUncertainCleanup
		}
		if err := files.Unlinkat(dir, name, 0); err != nil {
			return err
		}
	}
	if err := unix.Fsync(dir); err != nil {
		return err
	}
	var beforeUnlink unix.Stat_t
	if err := files.Fstatat(parent, row.HostID, &beforeUnlink, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if fsguard.PinOf(fsguard.IdentityFromStat(&beforeUnlink)) != row.Directory {
		return api.ErrUncertainCleanup
	}
	if err := files.Unlinkat(parent, row.HostID, unix.AT_REMOVEDIR); err != nil {
		return err
	}
	if err := unix.Fsync(parent); err != nil {
		return err
	}
	if current, ok := p.hostDirectory(row.HostID); !ok {
		return supervisor.ErrNotFound
	} else if current != row {
		return api.ErrUncertainCleanup
	}
	p.deleteHostDirectory(row.HostID)
	return nil
}

func (p *Pool) failedHostDirectoryAbsent(hostID string) error {
	if !fsguard.ValidID(hostID) {
		return supervisor.ErrCorrupt
	}
	if _, ok := p.hostDirectory(hostID); ok {
		return api.ErrFailedPrecondition
	}
	runtimeFD, err := privatedir.Open(p.config.RuntimeDir, p.config.RuntimeDir)
	if err != nil {
		return err
	}
	defer unix.Close(runtimeFD)
	parent, err := unix.Openat(runtimeFD, "hosts", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	var st unix.Stat_t
	if err := unix.Fstat(parent, &st); err != nil {
		return err
	}
	if !fsguard.IsPrivateDirectory(fsguard.IdentityFromStat(&st)) {
		return api.ErrUncertainCleanup
	}
	if err := unix.Fstatat(parent, hostID, &st, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(err, unix.ENOENT) {
		return errors.Join(api.ErrUncertainCleanup, err)
	}
	return unix.Fsync(parent)
}
