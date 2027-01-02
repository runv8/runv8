package manager

import (
	"context"
	"errors"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

const managerTaskServiceSocketKind = "manager-task-service-socket"

// taskServiceSocketLocked returns the published TaskService socket of sandboxID, if
// any. Caller holds m.mu.
func (m *Manager) taskServiceSocketLocked(sandboxID string) (TaskServiceSocketRecord, bool) {
	value, ok := m.taskServiceSockets[sandboxID]
	return value, ok
}

func (m *Manager) putTaskServiceSocketLocked(sandboxID string, value TaskServiceSocketRecord) {
	if m.taskServiceSockets == nil {
		m.taskServiceSockets = make(map[string]TaskServiceSocketRecord)
	}
	m.taskServiceSockets[sandboxID] = value
}

// taskServiceSocket is taskServiceSocketLocked for a caller without m.mu.
func (m *Manager) taskServiceSocket(sandboxID string) (TaskServiceSocketRecord, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.taskServiceSocketLocked(sandboxID)
}

func taskServiceTaskSocketAddress(runtimeDir, sandboxID string) (string, error) {
	if !fsguard.ValidID(sandboxID) || !filepath.IsAbs(runtimeDir) || filepath.Clean(runtimeDir) != runtimeDir ||
		fsguard.ContainsNUL(runtimeDir) || len(runtimeDir) > fsguard.MaxPathBytes {
		return "", ErrInvalidConfig
	}
	address := api.TaskServiceSocketPath(runtimeDir, sandboxID)
	if len(address) > api.TaskServiceSocketPathMaxBytes {
		return "", ErrInvalidConfig
	}
	return address, nil
}

func taskServiceSocketInode(path string) (uint64, uint64, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return 0, 0, err
	}
	if info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != 0o600 {
		return 0, 0, ErrFailedPrecondition
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || uint32(stat.Uid) != uint32(os.Geteuid()) || stat.Ino == 0 {
		return 0, 0, ErrFailedPrecondition
	}
	return uint64(stat.Dev), stat.Ino, nil
}

// managerRetirementDeadline is the caller's wait bound of a Begin. It is never
// the retirement deadline, which the Manager decides when it commits. A bound
// beyond the cleanup limit (for example after a wall-clock step) is clamped,
// not refused: a refusal would be a definitive answer for a call that only
// failed to be timed.
func managerRetirementDeadline(unixNanos int64) (time.Time, error) {
	if unixNanos <= 0 {
		return time.Time{}, ErrFailedPrecondition
	}
	now := time.Now()
	remaining := time.Unix(0, unixNanos).Sub(now)
	if remaining <= 0 {
		return time.Time{}, context.DeadlineExceeded
	}
	return now.Add(min(remaining, supervisor.MaxCleanupTimeout)), nil
}

func verifyTaskServiceSocketInode(path string, device, inode uint64) error {
	if device == 0 || inode == 0 {
		return ErrFailedPrecondition
	}
	actualDevice, actualInode, err := taskServiceSocketInode(path)
	if err != nil {
		return err
	}
	if actualDevice != device || actualInode != inode {
		return ErrFailedPrecondition
	}
	return nil
}

func (s *IPCServer) publishTaskServiceSocket(ctx context.Context, request PublishTaskServiceSocketRequest) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	owner, err := s.manager.authorize(ctx)
	if err != nil {
		return err
	}
	sandbox, identity := capabilitySandbox(owner), capabilityProcess(owner)
	if identity.Validate() != nil || identity.Role != rolerun.RoleTaskService || identity.SubjectID != sandbox || identity.ManagerBootID != s.manager.bootID {
		return ErrInvalidOwner
	}
	expectedAddress, err := taskServiceTaskSocketAddress(s.manager.cfg.TaskServiceRuntimeDir, sandbox)
	if err != nil || request.Address != expectedAddress || request.Device == 0 || request.Inode == 0 {
		return ErrFailedPrecondition
	}
	if err := verifyTaskServiceSocketInode(expectedAddress, request.Device, request.Inode); err != nil {
		return err
	}
	state := s.bootstrapState(sandbox)
	if state != nil {
		state.mu.Lock()
		registeredIdentity := state.registeredIdentity
		state.mu.Unlock()
		if registeredIdentity != identity {
			return ErrInvalidOwner
		}
	}

	s.manager.mu.Lock()
	if !s.manager.ready || s.manager.poisoned {
		s.manager.mu.Unlock()
		return ErrManagerNotReady
	}
	if lifetime := s.manager.sandboxLifetimes[sandbox]; s.manager.sandboxRetirements[sandbox].SandboxID != "" || lifetime != nil && lifetime.row.Retiring {
		s.manager.mu.Unlock()
		return ErrUnknownTask
	}
	if s.manager.taskServices[sandbox] != identity {
		s.manager.mu.Unlock()
		return ErrInvalidOwner
	}
	if existing, ok := s.manager.taskServiceSocketLocked(sandbox); ok {
		if existing.Identity == identity && existing.Address == expectedAddress && existing.Device == request.Device && existing.Inode == request.Inode && !existing.Retiring {
			s.manager.mu.Unlock()
			markBootstrapSocketPublished(state, existing)
			return nil
		}
		s.manager.mu.Unlock()
		return ErrAlreadyExists
	}
	currentDevice, currentInode, err := taskServiceSocketInode(expectedAddress)
	if err != nil || currentDevice != request.Device || currentInode != request.Inode {
		s.manager.mu.Unlock()
		return ErrFailedPrecondition
	}
	value := TaskServiceSocketRecord{Identity: identity, Address: expectedAddress, Device: request.Device, Inode: request.Inode}
	s.manager.putTaskServiceSocketLocked(sandbox, value)
	s.manager.mu.Unlock()
	markBootstrapSocketPublished(state, value)
	return nil
}

func markBootstrapSocketPublished(state *taskServiceBootstrapState, value TaskServiceSocketRecord) {
	if state == nil {
		return
	}
	state.mu.Lock()
	state.record = value
	state.published = true
	state.mu.Unlock()
}

// A refusal which finds the caller's wait for its first Create over names the
// sandbox in createWaitOver: it may get no further contact reply to begin its
// orphan retirement, so the caller asks for that once this has returned.
func (s *IPCServer) beginTaskServiceSocketRetirement(ctx context.Context, sandboxEnding bool, createWaitOver *string) (_ TaskServiceSocketRecord, resultErr error) {
	if ctx == nil {
		return TaskServiceSocketRecord{}, ErrInvalidOwner
	}
	if err := ctx.Err(); err != nil {
		return TaskServiceSocketRecord{}, err
	}
	m := s.manager
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := callerEnded(ctx); err != nil {
		return TaskServiceSocketRecord{}, err
	}
	sandbox, identity, managerRetires, err := m.taskServiceRetirementCallerLocked(ctx)
	if err != nil {
		if ended := callerEnded(ctx); ended != nil {
			return TaskServiceSocketRecord{}, ended
		}
		return TaskServiceSocketRecord{}, err
	}
	defer func() {
		if resultErr != nil {
			if err := callerEnded(ctx); err != nil {
				resultErr = err
			}
		}
	}()
	// The context's deadline is only the caller's bound; the retirement
	// deadline is decided below, once this Begin commits.
	bound, ok := ctx.Deadline()
	if !ok {
		return TaskServiceSocketRecord{}, ErrFailedPrecondition
	}
	if !time.Now().Before(bound) {
		return TaskServiceSocketRecord{}, context.DeadlineExceeded
	}
	value, ok := s.manager.taskServiceSocketLocked(sandbox)
	if !ok {
		return TaskServiceSocketRecord{}, ErrUncertainCleanup
	}
	if value.Identity != identity || value.Address != expectedTaskServiceAddress(s.manager.cfg.TaskServiceRuntimeDir, sandbox) || value.Device == 0 || value.Inode == 0 {
		return TaskServiceSocketRecord{}, ErrInvalidOwner
	}
	if !managerRetires {
		pending := s.manager.taskServiceRetirements[sandbox]
		if value.Retiring && pending == nil || pending != nil && (pending.identity != identity || !pending.deadline.After(time.Now())) {
			return TaskServiceSocketRecord{}, ErrUncertainCleanup
		}
	}
	if !managerRetires {
		for _, task := range m.tasks {
			if task.SandboxID != sandbox || terminalCreateAbort(task) {
				continue
			}
			if task.Exit == nil || !task.Exit.Confirmed || !task.Finalized || task.Reservation ||
				task.Kind == TaskInfra && !task.FrontReleased {
				return TaskServiceSocketRecord{}, ErrFailedPrecondition
			}
		}
		if !m.hasFinalizedInfraEvidenceLocked(sandbox) {
			if sandboxEnding {
				// A sandbox which ends without any history gets no first Create:
				// the wait for it ends now, and the orphan retirement takes over.
				if owner, err := m.authorizeLocked(ctx); err == nil {
					if !owner.createDeadline.IsZero() && !owner.createWaitOverLocked() &&
						m.orphanSandboxHistoryAbsentLocked(sandbox) && callerEnded(ctx) == nil {
						owner.createDeadline = time.Now()
					}
					if owner.createWaitOverLocked() {
						*createWaitOver = sandbox
					}
				}
			}
			return TaskServiceSocketRecord{}, ErrFailedPrecondition
		}
	}
	if managerRetires {
		if err := callerEnded(ctx); err != nil {
			return TaskServiceSocketRecord{}, err
		}
		deadline := time.Now().Add(supervisor.MaxCleanupTimeout)
		value.ManagerRetires = true
		value.DeadlineUnixNanos = deadline.UnixNano()
		value.Deadline = deadline
		return value, nil
	}
	if value.Retiring {
		pending := s.manager.taskServiceRetirements[sandbox]
		if pending == nil || pending.identity != identity || !pending.deadline.After(time.Now()) {
			return TaskServiceSocketRecord{}, ErrUncertainCleanup
		}
		if err := callerEnded(ctx); err != nil {
			return TaskServiceSocketRecord{}, err
		}
		value.DeadlineUnixNanos = pending.deadline.UnixNano()
		value.Deadline = pending.deadline
		return value, nil
	}
	var deadline time.Time
	if pending := s.manager.taskServiceRetirements[sandbox]; pending != nil {
		if pending.identity != identity || !pending.deadline.After(time.Now()) {
			return TaskServiceSocketRecord{}, ErrUncertainCleanup
		}
		// A retry after a refused first attempt inherits that attempt's
		// deadline rather than a later one.
		deadline = pending.deadline
	}
	updates, err := s.manager.resolvedCreateHighWaterUpdatesLocked(sandbox)
	if err != nil {
		return TaskServiceSocketRecord{}, err
	}
	if err := callerEnded(ctx); err != nil {
		return TaskServiceSocketRecord{}, err
	}
	if deadline.IsZero() {
		// The one retirement deadline: decided here, under m.mu, when the
		// Begin commits, and returned to the caller in the record.
		deadline = time.Now().Add(supervisor.MaxCleanupTimeout)
	} else if !time.Now().Before(deadline) {
		return TaskServiceSocketRecord{}, context.DeadlineExceeded
	}
	if s.manager.taskServiceRetirements == nil {
		s.manager.taskServiceRetirements = make(map[string]*taskServiceRetirementState)
	}
	if s.manager.taskServiceRetirements[sandbox] == nil {
		s.manager.taskServiceRetirements[sandbox] = &taskServiceRetirementState{identity: identity, deadline: deadline}
	}
	for owner, resolved := range updates {
		owner.FinalizedHighWater = resolved
	}
	value.Retiring = true
	s.manager.putTaskServiceSocketLocked(sandbox, value)
	value.DeadlineUnixNanos = deadline.UnixNano()
	value.Deadline = deadline
	return value, nil
}

// An expired capability may learn that Manager took over this exact Task service's
// retirement. It cannot authorize any task operation or Task-service-owned unlink.
func (m *Manager) taskServiceRetirementCallerLocked(ctx context.Context) (string, rolerun.Identity, bool, error) {
	owner, err := m.authorizeLocked(ctx)
	if errors.Is(err, ErrOwnerLeaseExpired) {
		// authorizeLocked checked capability membership before checking expiry.
		owner, _ = ctx.Value(ownerContextKey{}).(*ownerCapability)
	} else if err != nil {
		return "", rolerun.Identity{}, false, err
	}
	sandbox, identity := capabilitySandbox(owner), capabilityProcess(owner)
	if identity.Role != rolerun.RoleTaskService || identity.SubjectID != sandbox || m.taskServices[sandbox] != identity {
		return "", rolerun.Identity{}, false, ErrInvalidOwner
	}
	managerRetires := m.managerOwnsTaskServiceRetirementLocked(sandbox)
	if err != nil && !managerRetires {
		return "", rolerun.Identity{}, false, err
	}
	return sandbox, identity, managerRetires, nil
}

func (m *Manager) managerOwnsTaskServiceRetirementLocked(sandbox string) bool {
	row := m.sandboxRetirements[sandbox]
	if row.SandboxID != sandbox || row.Phase != sandboxRetirementCleanup || !m.retirementQuiescenceReadyLocked(sandbox) {
		return false
	}
	lifetime := m.sandboxLifetimes[sandbox]
	return lifetime == nil || !row.Orphan && row.Incarnation == lifetime.row.Incarnation
}

// hasFinalizedInfraEvidenceLocked makes socket retirement depend on the
// sandbox's history even though a finalized task leaves no row. The
// high-water and tombstone set must cover every Create sequence for each owner,
// and at least one finalized infra task must attest that Front release and
// child finalization completed before its tombstone was written.
func (m *Manager) hasFinalizedInfraEvidenceLocked(sandbox string) bool {
	infraSeen := false
	owners := 0
	sequences := make(map[string]map[uint64]struct{})
	resolvedBySession := make(map[string]uint64)
	for _, owner := range m.ownerRows {
		if owner.SandboxID != sandbox {
			continue
		}
		owners++
		// LastCreateSequence is the highest sequence a recorded Create took,
		// not a count of task records. Sequences skipped by a caller, or of a
		// Create refused before its task was recorded, are permanent gaps;
		// they must not require synthesized tombstones. The manager's actual
		// task index determines whether any issued task remains unresolved.
		resolved, err := m.finalizedHighWaterLocked(owner)
		if err != nil || owner.FinalizedHighWater > resolved || resolved != owner.LastCreateSequence {
			return false
		}
		resolvedBySession[owner.Session] = resolved
	}
	if owners == 0 {
		return false
	}
	for key, tombstone := range m.tombstones {
		if tombstone.SandboxID != sandbox {
			continue
		}
		if tombstone.SchemaVersion != diag.RecordSchema || !tombstone.Finalized || key != tombstone.Key ||
			tombstone.TaskID != key.TaskID {
			return false
		}
		if (tombstone.FrontAbortDisposition != "" && tombstone.FrontAbortDisposition != frontAbortShared && tombstone.FrontAbortDisposition != frontAbortReleased) ||
			(tombstone.FrontAbortDisposition != "" && tombstone.TaskKind != TaskInfra) {
			return false
		}
		owner := m.ownerRows[key.Generation.OwnerSession]
		if owner == nil || owner.SandboxID != sandbox || owner.BootID != key.Generation.BootID ||
			key.Generation.CreateSequence == 0 || key.Generation.CreateSequence > resolvedBySession[owner.Session] ||
			(tombstone.TaskKind != TaskInfra && tombstone.TaskKind != TaskApp) {
			return false
		}
		if sequences[owner.Session] == nil {
			sequences[owner.Session] = make(map[uint64]struct{})
		}
		if _, duplicate := sequences[owner.Session][key.Generation.CreateSequence]; duplicate {
			return false
		}
		sequences[owner.Session][key.Generation.CreateSequence] = struct{}{}
		if tombstone.TaskKind == TaskInfra && tombstone.FrontAbortDisposition != frontAbortShared {
			infraSeen = true
		}
	}
	for sequence, task := range m.byOwnerSequence {
		if task.SandboxID != sandbox {
			continue
		}
		owner := m.ownerRows[sequence.session]
		if owner == nil || owner.SandboxID != sandbox || sequence.sequence > resolvedBySession[owner.Session] || !task.Finalized {
			return false
		}
		tombstone, exists := m.tombstones[task.Key]
		if !exists || !tombstone.Finalized || tombstone.TaskKind != task.Kind || tombstone.SandboxID != sandbox ||
			tombstone.FrontAbortDisposition != task.FrontAbortDisposition {
			return false
		}
		if terminalCreateAbort(task) {
			continue
		}
		if task.Exit == nil || !task.Exit.Confirmed || task.Reservation || task.Kind == TaskInfra && !task.FrontReleased {
			return false
		}
	}
	return infraSeen
}

// resolvedCreateHighWaterUpdatesLocked answers the recomputed high water of
// each owner of the sandbox, for a caller that has validated all actual
// task/tombstone evidence for it. Missing tasks below LastCreateSequence are
// gaps: a Create takes its sequence in the hold that records its task, and one
// refused before that took none. It never manufactures a tombstone for a gap.
func (m *Manager) resolvedCreateHighWaterUpdatesLocked(sandbox string) (map[*ownerRow]uint64, error) {
	if m.poisoned {
		return nil, ErrManagerNotReady
	}
	updates := make(map[*ownerRow]uint64)
	for _, owner := range m.ownerRows {
		if owner.SandboxID != sandbox {
			continue
		}
		resolved, err := m.finalizedHighWaterLocked(owner)
		if err != nil {
			return nil, err
		}
		if resolved != owner.LastCreateSequence || owner.FinalizedHighWater > resolved {
			return nil, ErrFailedPrecondition
		}
		if resolved == owner.FinalizedHighWater {
			continue
		}
		updates[owner] = resolved
	}
	return updates, nil
}

func (s *IPCServer) clearTaskServiceSocket(ctx context.Context, request ClearTaskServiceSocketRequest) error {
	if ctx == nil || request.ExpectedIdentity.Validate() != nil || request.Device == 0 || request.Inode == 0 {
		return ErrFailedPrecondition
	}
	owner, err := s.manager.authorize(ctx)
	if errors.Is(err, ErrOwnerLeaseExpired) {
		s.manager.mu.Lock()
		_, identity, managerRetires, callerErr := s.manager.taskServiceRetirementCallerLocked(ctx)
		s.manager.mu.Unlock()
		if callerErr == nil && managerRetires && identity == request.ExpectedIdentity {
			pin := TaskServiceSocketRecord{Identity: identity, Address: expectedTaskServiceAddress(s.manager.cfg.TaskServiceRuntimeDir, identity.SubjectID),
				Device: request.Device, Inode: request.Inode, Retiring: true}
			return s.startTaskServiceRetirementWorker(identity.SubjectID, pin, true)
		}
	}
	if err != nil {
		return err
	}
	sandbox := capabilitySandbox(owner)
	if request.ExpectedIdentity.SubjectID != sandbox || request.ExpectedIdentity.Role != rolerun.RoleTaskService {
		return ErrInvalidOwner
	}
	address, err := taskServiceTaskSocketAddress(s.manager.cfg.TaskServiceRuntimeDir, sandbox)
	if err != nil {
		return err
	}
	s.manager.mu.Lock()
	value, ok := s.manager.taskServiceSocketLocked(sandbox)
	if !ok {
		s.manager.mu.Unlock()
		return ErrNotFound
	}
	if value.Identity != request.ExpectedIdentity || value.Address != address || value.Device != request.Device || value.Inode != request.Inode {
		s.manager.mu.Unlock()
		return ErrFailedPrecondition
	}
	if value.Identity != capabilityProcess(owner) {
		s.manager.mu.Unlock()
		return ErrInvalidOwner
	}
	if !value.Retiring {
		s.manager.mu.Unlock()
		return ErrFailedPrecondition
	}
	s.manager.mu.Unlock()

	if _, _, statErr := taskServiceSocketInode(address); statErr == nil {
		return ErrFailedPrecondition
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	return s.startTaskServiceRetirementWorker(sandbox, value, false)
}

func (s *IPCServer) startTaskServiceRetirementWorker(sandbox string, value TaskServiceSocketRecord, managerOnly bool) error {
	m := s.manager
	state := s.bootstrapState(sandbox)
	if state != nil {
		state.mu.Lock()
		registered := state.registeredIdentity
		state.mu.Unlock()
		if registered != value.Identity {
			return ErrFailedPrecondition
		}
	}
	if _, _, err := taskServiceSocketInode(value.Address); err == nil {
		return ErrFailedPrecondition
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	m.mu.Lock()
	if current, ok := m.taskServiceSocketLocked(sandbox); !ok || current != value || !current.Retiring {
		m.mu.Unlock()
		return ErrFailedPrecondition
	}
	if m.managerOwnsTaskServiceRetirementLocked(sandbox) && m.taskServices[sandbox] == value.Identity {
		m.mu.Unlock()
		return nil
	}
	if managerOnly {
		m.mu.Unlock()
		return ErrOwnerLeaseExpired
	}
	if lifetime := m.sandboxLifetimes[sandbox]; m.sandboxRetirements[sandbox].SandboxID != "" || lifetime != nil && lifetime.row.Retiring {
		m.mu.Unlock()
		return ErrFailedPrecondition
	}
	pending := m.taskServiceRetirements[sandbox]
	if pending == nil || pending.identity != value.Identity || !pending.deadline.After(time.Now()) {
		m.mu.Unlock()
		return ErrFailedPrecondition
	}
	if pending.workerStarted {
		m.mu.Unlock()
		return nil
	}
	ticket, ok := m.reserveManagerWorker()
	if !ok {
		m.mu.Unlock()
		return ErrManagerNotReady
	}
	pending.workerStarted = true
	deadline := pending.deadline
	workerCtx, cancel := context.WithDeadline(m.lifecycleContext(), deadline)
	done := make(chan struct{})
	pending.cancel, pending.done = cancel, done
	m.mu.Unlock()
	if !ticket.start(func() {
		defer close(done)
		defer cancel()
		m.finishTaskServiceSocketRetirement(workerCtx, s, sandbox, value, state, deadline)
	}) {
		cancel()
		close(done)
		m.mu.Lock()
		if current := m.taskServiceRetirements[sandbox]; current == pending {
			current.workerStarted = false
		}
		m.mu.Unlock()
		ticket.release()
		return ErrManagerNotReady
	}
	return nil
}

func (s *IPCServer) bootstrapState(sandboxID string) *taskServiceBootstrapState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bootstrap[sandboxID]
}

func (s *IPCServer) forgetBootstrap(sandbox string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if state := s.bootstrap[sandbox]; state != nil {
		state.closeNamespace()
	}
	delete(s.bootstrap, sandbox)
}

// whileBootstrapCurrent holds the server lock across the check and fn, so the
// caller's own locked work and the forget happen in one critical section.
func (s *IPCServer) whileBootstrapCurrent(sandbox string, bootstrap *taskServiceBootstrapState, fn func(forget func())) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bootstrap[sandbox] != bootstrap {
		return
	}
	forgotten := false
	fn(func() {
		delete(s.bootstrap, sandbox)
		forgotten = true
	})
	if forgotten {
		bootstrap.closeNamespace()
	}
}

func (s *IPCServer) belongsTo(m *Manager) bool { return s.manager == m }

func capabilitySandbox(owner *ownerCapability) string {
	if owner != nil {
		return owner.sandbox
	}
	return ""
}

func capabilityProcess(owner *ownerCapability) rolerun.Identity {
	if owner != nil {
		return owner.process
	}
	return rolerun.Identity{}
}

func expectedTaskServiceAddress(runtimeDir, sandboxID string) string {
	address, _ := taskServiceTaskSocketAddress(runtimeDir, sandboxID)
	return address
}
