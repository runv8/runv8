package manager

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

const managerDeleteRequestKind = "manager-delete-request"
const maxDeadDeleteTimeout = 4 * time.Second

// ErrAnswerUnrecordable is of a Delete whose answer a delete launcher may still
// ask for and which cannot be made a record (Dependencies.ConfirmGatewayDelete).
var ErrAnswerUnrecordable = errors.New("delete answer cannot be recorded")

type deleteSource string

const (
	deleteSourceCLI         deleteSource = "cli"
	deleteSourceTaskService deleteSource = "task_service"
	deleteSourceAbandoned   deleteSource = "abandoned"
	// deleteSourceBundleGone: nobody asked; the bundle is gone
	// (sweepGoneBundleTasks).
	deleteSourceBundleGone deleteSource = "bundle_gone"
)

type deleteRequestRow struct {
	SchemaVersion      uint32             `json:"schema_version"`
	SandboxID          string             `json:"sandbox_id"`
	SandboxIncarnation uint64             `json:"sandbox_incarnation"`
	Key                hostproto.TaskKey  `json:"key"`
	BundleIdentity     api.BundleIdentity `json:"bundle_identity"`
	Source             deleteSource       `json:"source"`
	RequestedAt        time.Time          `json:"requested_at"`
	TaskServiceLoss    bool               `json:"task_service_loss"`
}

type deleteTarget struct {
	key         hostproto.TaskKey
	sandbox     string
	incarnation uint64
	directory   string
	identity    *api.BundleIdentity
	family      string
	exit        *Exit
	notCreated  bool
}

func deleteTargetForTask(task *taskRecord) deleteTarget {
	return deleteTarget{key: task.Key, sandbox: task.SandboxID, incarnation: task.SandboxIncarnation, directory: task.BundleDir, identity: cloneBundleIdentity(task.BundleIdentity), family: task.AnnotationFamily, exit: copyTaskExit(task.Exit), notCreated: task.Finalized && task.Aborted && task.Exit == nil}
}
func deleteTargetForTombstone(row tombstoneRow) deleteTarget {
	return deleteTarget{key: row.Key, sandbox: row.SandboxID, incarnation: row.SandboxIncarnation, directory: row.BundleDir, identity: cloneBundleIdentity(row.BundleIdentity), family: row.AnnotationFamily, exit: copyTaskExit(row.Exit), notCreated: row.Exit == nil && (row.FrontAbortDisposition == frontAbortShared || row.FrontAbortDisposition == frontAbortReleased)}
}
func (m *Manager) deleteTargetByKeyLocked(key hostproto.TaskKey) (deleteTarget, bool) {
	if task := m.tasks[key]; task != nil {
		return deleteTargetForTask(task), true
	}
	if row, ok := m.tombstones[key]; ok {
		return deleteTargetForTombstone(row), true
	}
	return deleteTarget{}, false
}

// Select the latest transaction first, including an abort without metadata.
// It must not be possible to match an older generation behind that abort.
func (m *Manager) currentDeleteTargetLocked(sandbox, taskID string, lifetime *sandboxLifetime) (deleteTarget, error) {
	var latest deleteTarget
	found := false
	// A target holds copies of its record's identity and exit: it is made only
	// of a record that matches.
	matches := func(recordSandbox string, key hostproto.TaskKey) bool {
		return recordSandbox == sandbox && key.TaskID == taskID && key.Generation.OwnerSession == lifetime.row.OwnerSession
	}
	consider := func(target deleteTarget) {
		if !found || target.key.Generation.CreateSequence > latest.key.Generation.CreateSequence {
			latest = target
			found = true
		}
	}
	for _, task := range m.tasks {
		if matches(task.SandboxID, task.Key) {
			consider(deleteTargetForTask(task))
		}
	}
	for _, row := range m.tombstones {
		if matches(row.SandboxID, row.Key) {
			consider(deleteTargetForTombstone(row))
		}
	}
	if !found || latest.notCreated {
		return deleteTarget{}, ErrUnknownTask
	}
	if latest.identity == nil || latest.directory == "" || latest.incarnation != lifetime.row.Incarnation || !validBundleMetadata(latest.identity, latest.family) {
		return deleteTarget{}, ErrFailedPrecondition
	}
	return latest, nil
}

func (m *Manager) recordDeleteRequestLocked(target deleteTarget, source deleteSource, taskServiceLoss bool) (deleteRequestRow, error) {
	prior, exists := m.deleteRequests[target.key]
	if exists {
		if prior.SandboxID != target.sandbox || prior.SandboxIncarnation != target.incarnation || target.identity == nil || prior.BundleIdentity != *target.identity {
			m.poisonLocked("record_corrupt", "intent_recorded", ErrCorrupt)
			return prior, ErrCorrupt
		}
		if (source != deleteSourceCLI || prior.Source == deleteSourceCLI) && (!taskServiceLoss || prior.TaskServiceLoss) {
			return prior, nil
		}
	}
	if target.identity == nil {
		return deleteRequestRow{}, ErrFailedPrecondition
	}
	row := deleteRequestRow{SchemaVersion: diag.RecordSchema, SandboxID: target.sandbox, SandboxIncarnation: target.incarnation, Key: target.key, BundleIdentity: *target.identity, Source: source, RequestedAt: time.Now().UTC(), TaskServiceLoss: taskServiceLoss}
	if exists {
		row.TaskServiceLoss = row.TaskServiceLoss || prior.TaskServiceLoss
		if prior.Source == deleteSourceCLI {
			row.Source = prior.Source
			row.RequestedAt = prior.RequestedAt
		}
	}
	m.deleteRequests[target.key] = row
	// The infra task's ID is the sandbox's (checkRequest).
	if target.key.TaskID == target.sandbox {
		m.noteInfraGoneLocked(target.sandbox, target.incarnation)
	} else if assignments := m.deps.GatewayAssignments; assignments != nil {
		assignments.NoteTaskDelete(target.sandbox, target.key.TaskID, target.directory, bundleIdentityOf(*target.identity))
	}
	return row, nil
}

// A deleteCall holds the accepted request until its RPC answer has been written.
// Final retirement may not remove its result while this lease remains held.
type deleteCall struct {
	manager  *Manager
	lifetime *sandboxLifetime
	key      hostproto.TaskKey
	once     sync.Once
}

// Cleanup has closed mutation admission, but a CRI-deleted outcome is retained
// until the final prune. Reading it holds the same reply lease as any Delete;
// it must not restart reclamation or change the already recorded intent.
func (m *Manager) retiringDeleteAnswerLocked(lifetime *sandboxLifetime, target deleteTarget) bool {
	row := m.sandboxRetirements[target.sandbox]
	if lifetime.row.Abandoned || row.SandboxID != target.sandbox || row.Phase != sandboxRetirementCleanup || row.Orphan || row.Incarnation != lifetime.row.Incarnation {
		return false
	}
	tombstone, ok := m.tombstones[target.key]
	if !ok || m.tasks[target.key] != nil || !tombstone.Finalized || !m.validDeletedBundleTombstone(tombstone) {
		return false
	}
	intent, ok := m.deleteRequests[target.key]
	return ok && (intent.Source == deleteSourceCLI || intent.Source == deleteSourceTaskService) &&
		intent.SandboxID == target.sandbox && intent.SandboxIncarnation == target.incarnation &&
		intent.Key == target.key && target.identity != nil && intent.BundleIdentity == *target.identity
}

// deadDeleteLock takes Manager.mu with IPCServer.mu before it (acquire, which
// reports whether this run knows a task service start of the sandbox) and
// releases both (release).
type deadDeleteLock struct {
	server  *IPCServer
	sandbox string
}

func (l deadDeleteLock) acquire() (started bool) {
	l.server.mu.Lock()
	started = l.server.bootstrap[l.sandbox] != nil
	l.server.manager.mu.Lock()
	return started
}

func (l deadDeleteLock) release() {
	l.server.manager.mu.Unlock()
	l.server.mu.Unlock()
}

// beginDeleteDead decides the Delete of a delete launcher. Both holds verify the current
// Gateway assignment before deciding anything about the sandbox.
// A non-nil answer is final and takes no reply lease.
func (m *Manager) beginDeleteDead(ctx context.Context, request api.DeleteDeadRequest, lock deadDeleteLock) (*deleteCall, *api.DeleteDeadResponse, error) {
	if ctx == nil || lock.server == nil || !fsguard.ValidID(request.SandboxID) || !fsguard.ValidID(request.TaskID) {
		return nil, nil, ErrFailedPrecondition
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	started := lock.acquire()
	if !m.ready || m.poisoned || !m.deleteDeadAssignmentMatches(request) {
		lock.release()
		return nil, nil, ErrManagerNotReady
	}
	// Checked before the lifetime is looked up: the answer for a sandbox with
	// no lifetime says its task exited, which a malformed request must not get.
	if !validBundleIdentity(&request.BundleIdentity) {
		lock.release()
		return nil, nil, ErrFailedPrecondition
	}
	lifetime := m.sandboxLifetimes[request.SandboxID]
	if lifetime == nil {
		if m.deps.GatewayAssignments != nil {
			lock.release()
			return nil, nil, ErrManagerNotReady
		}
		answer, err := m.deadDeleteWithoutLifetimeLocked(ctx, request, started)
		lock.release()
		return nil, answer, err
	}
	if lifetime.row.Abandoned {
		m.logDeleteRefusedLocked(ctx, request, "abandoned")
		lock.release()
		return nil, nil, ErrUnknownTask
	}
	target, err := m.currentDeleteTargetLocked(request.SandboxID, request.TaskID, lifetime)
	if err != nil {
		if err == ErrUnknownTask {
			m.logDeleteRefusedLocked(ctx, request, "target_absent")
		}
		lock.release()
		return nil, nil, err
	}
	if !madeFrom(target, request) {
		lock.release()
		return nil, nil, ErrFailedPrecondition
	}
	if lifetime.row.Retiring && !m.retiringDeleteAnswerLocked(lifetime, target) {
		m.logDeleteRefusedLocked(ctx, request, "retiring_unanswerable")
		lock.release()
		return nil, nil, ErrUnknownTask
	}
	owner := m.owners[target.key.Generation.OwnerSession]
	if owner == nil || owner.session != target.key.Generation.OwnerSession || owner.sandbox != request.SandboxID || owner.bootID != target.key.Generation.BootID {
		lock.release()
		return nil, nil, ErrFailedPrecondition
	}
	dedicated := owner.dedicated
	roots := m.bundleRoots()
	lock.release()
	// The Manager owns the configured roots and the original recorded pathname.
	// The bundle is read again there, never at a pathname of the request's.
	loaded, err := validateStartupBundlePolicy(ctx, request.SandboxID, roots, target.directory, dedicated)
	if err != nil {
		return nil, nil, err
	}
	actual := api.BundleIdentity{Directory: api.BundleFileIdentity(loaded.Identity.Directory), Config: api.BundleFileIdentity(loaded.Identity.Config), ConfigSHA256: loaded.Identity.ConfigSHA256}
	if actual != request.BundleIdentity {
		return nil, nil, ErrFailedPrecondition
	}
	started = lock.acquire()
	defer lock.release()
	if !m.ready || m.poisoned || !m.deleteDeadAssignmentMatches(request) {
		return nil, nil, ErrManagerNotReady
	}
	if now := m.sandboxLifetimes[request.SandboxID]; now == nil {
		if m.deps.GatewayAssignments != nil {
			return nil, nil, ErrManagerNotReady
		}
		answer, err := m.deadDeleteWithoutLifetimeLocked(ctx, request, started)
		return nil, answer, err
	} else if now != lifetime || lifetime.row.Abandoned {
		reason := "lifetime_replaced"
		if now.row.Abandoned {
			reason = "abandoned"
		}
		m.logDeleteRefusedLocked(ctx, request, reason)
		return nil, nil, ErrUnknownTask
	}
	current, err := m.currentDeleteTargetLocked(request.SandboxID, request.TaskID, lifetime)
	if err != nil {
		if err == ErrUnknownTask {
			m.logDeleteRefusedLocked(ctx, request, "target_absent")
		}
		return nil, nil, err
	}
	if current.key != target.key || !madeFrom(current, request) {
		return nil, nil, ErrFailedPrecondition
	}
	if m.owners[target.key.Generation.OwnerSession] != owner {
		return nil, nil, ErrFailedPrecondition
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if lifetime.row.Retiring {
		if !m.retiringDeleteAnswerLocked(lifetime, current) {
			m.logDeleteRefusedLocked(ctx, request, "retiring_unanswerable")
			return nil, nil, ErrUnknownTask
		}
		lifetime.accepted++
		return &deleteCall{manager: m, lifetime: lifetime, key: current.key}, nil, nil
	}
	// The intent is recorded before right retirement and every reclamation
	// action. A successful Delete and its intent can precede autonomous Finalize.
	// Their later CLI cleanup does not grant a new task-service-loss right.
	// Of a live task, the Delete is the loss of the whole Task service unless
	// it ends an app alone (appEndsAloneLocked). It ends one alone too that the
	// Task service was asked to delete while it was stopping: that Delete waits
	// for the exit and raises no term to a kill.
	task := m.tasks[current.key]
	prior, alreadyRequested := m.deleteRequests[current.key]
	unfinished := task != nil && !task.Finalized && task.State != StateDeleted
	live := unfinished && !alreadyRequested
	waiting := unfinished && prior.Source == deleteSourceTaskService && !taskExitConfirmed(task)
	alone := (live || waiting) && m.appEndsAloneLocked(task, lifetime, owner, live)
	lost := live && !alone
	if alone {
		// Its kill is asked below, and the Delete is told of before that.
		m.revokeFrontLocked(task)
	}
	intent, err := m.recordDeleteRequestLocked(current, deleteSourceCLI, lost)
	if err != nil {
		return nil, nil, err
	}
	m.logDeleteRequested(ctx, current, intent)
	lifetime.row.LastCRIContact = time.Now().UTC()
	if alone {
		lifetime.keepID(current.key.TaskID)
		// containerd has given the container up and can have another made in its
		// place at once: a kill is asked now, also of an app whose term is under
		// way. One whose receipt came has nothing left to kill.
		if task.end.want != endKill && task.end.receipt == nil {
			m.askAppKillLocked(task, endCauseDeleted)
		}
	}
	if lost && lifetime.row.TaskServiceLostAt.IsZero() {
		lifetime.row.TaskServiceLostAt = intent.RequestedAt
	}
	if lost {
		for _, owner := range m.owners {
			if owner.sandbox != request.SandboxID || owner.expired {
				continue
			}
			owner.expired = true
			row := m.ownerRows[owner.session]
			if row == nil {
				m.poisonLocked("record_corrupt", "received", ErrCorrupt)
				return nil, nil, ErrCorrupt
			}
			row.Expired = true
		}
		// Raise the fence only while a task lacks terminal evidence: once the
		// loss settled the sandbox, a later delete, even one an earlier
		// delete's worker still runs for, has no pass left to clear it.
		if !m.sandboxSettledLocked(request.SandboxID) {
			m.fenceSandboxLocked(request.SandboxID)
		}
	}
	lifetime.accepted++
	m.signalSandboxLocked(lifetime)
	m.scheduleSandboxDeletionLocked(request.SandboxID, lifetime)
	return &deleteCall{manager: m, lifetime: lifetime, key: target.key}, nil, nil
}

// appEndsAloneLocked reports whether a delete launcher's Delete of task ends
// that task alone: an app, of a Task service which is not marked as lost and
// whose lease holds, while a client still waits for the sandbox's own task and,
// of a live task, for every other app of the sandbox whose Delete is not
// recorded and whose Create was not aborted. Waited for means that a Wait of a
// client of the Task service is under way for it, on a connection that has not
// been hung up. Any other Delete of a live task is the loss of the Task service;
// of one that is not live (live is false: the Task service's own Delete came
// first) only the sandbox's own task is looked at.
func (m *Manager) appEndsAloneLocked(task *taskRecord, lifetime *sandboxLifetime, owner *ownerCapability, live bool) bool {
	if task.Kind != TaskApp || owner.heldAll == nil || owner.expired || !lifetime.row.TaskServiceLostAt.IsZero() {
		return false
	}
	infra := m.latestBySandboxTask[sandboxTaskKey(task.SandboxID, task.SandboxID)]
	if infra == nil || infra.SandboxIncarnation != task.SandboxIncarnation ||
		infra.Key.Generation.OwnerSession != owner.session || taskExitConfirmed(infra) {
		return false
	}
	waited := []api.TaskKey{apiTaskKey(infra.Key)}
	if live {
		for key, other := range m.sandboxTasks[task.SandboxID] {
			if other == task || other.Kind != TaskApp || other.SandboxIncarnation != task.SandboxIncarnation ||
				other.Finalized || other.State == StateDeleted || other.Aborted {
				continue
			}
			if _, requested := m.deleteRequests[key]; requested {
				continue
			}
			// An exit that is confirmed ends the Waits, whoever holds the task.
			if taskExitConfirmed(other) {
				return false
			}
			waited = append(waited, apiTaskKey(key))
		}
	}
	// The lease is closed before its watcher marks the owner expired, and is
	// looked at after the Waits.
	return owner.heldAll(waited) && !leaseDone(owner.lease)
}

// madeFrom reports whether target was made from the bundle that request names.
// The same directory and config under another name are another bundle: its
// records are under another key. Launchers of 0.1.1 send a Gateway no name.
func madeFrom(target deleteTarget, request api.DeleteDeadRequest) bool {
	return *target.identity == request.BundleIdentity && (request.BundleDir == "" || request.BundleDir == target.directory)
}

func (m *Manager) deleteDeadAssignmentMatches(request api.DeleteDeadRequest) bool {
	assignments := m.deps.GatewayAssignments
	if assignments == nil {
		return request.GatewayAssignmentID == "" && request.GatewayGeneration == ""
	}
	return request.GatewayAssignmentID != "" && request.GatewayGeneration != "" &&
		assignments.Matches(request.SandboxID, request.GatewayAssignmentID, request.GatewayGeneration)
}

// deadDeleteWithoutLifetimeLocked answers for a sandbox with no lifetime.
// Once the final retirement pruned its records (the forgetting phase) nothing
// of it is left to protect, and a sandbox this run knows nothing of (it
// belonged to an earlier Manager, whose task services and Fronts died with
// it) never had a result here: both get the exited-now answer, code 255. Two
// keep the refusal: a sandbox whose task service start this run knows, with
// no retirement row (the task service may still serve; its orphan retirement
// cleans it up), and an orphan retirement still cleaning up.
func (m *Manager) deadDeleteWithoutLifetimeLocked(ctx context.Context, request api.DeleteDeadRequest, started bool) (*api.DeleteDeadResponse, error) {
	row := m.sandboxRetirements[request.SandboxID]
	if row.SandboxID != "" && row.Phase == sandboxRetirementForgetting || row.SandboxID == "" && !started {
		return &api.DeleteDeadResponse{Exit: api.Exit{Code: 255, ExitedAt: time.Now(), Confirmed: true}}, nil
	}
	m.logDeleteRefusedLocked(ctx, request, "no_lifetime")
	return nil, ErrUnknownTask
}

func (m *Manager) signalSandboxLocked(lifetime *sandboxLifetime) {
	if lifetime.changed != nil {
		close(lifetime.changed)
	}
	lifetime.changed = make(chan struct{})
}

// Releasing the reply lease may make the sandbox eligible for final
// retirement, as the deletion worker's own completion does; schedule it in the
// same transition rather than leaving it to the retention sweep.
func (call *deleteCall) release() {
	call.once.Do(func() {
		m := call.manager
		m.mu.Lock()
		defer m.mu.Unlock()
		if call.lifetime.accepted > 0 {
			call.lifetime.accepted--
		}
		m.signalSandboxLocked(call.lifetime)
		m.scheduleFinalSandboxRetirementLocked(call.lifetime.row.SandboxID)
	})
}

func (call *deleteCall) await(ctx context.Context) (api.DeleteDeadResponse, error) {
	m := call.manager
	timeout := m.cfg.DeadDeleteTimeout
	if timeout <= 0 {
		timeout = maxDeadDeleteTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		m.mu.Lock()
		if !m.ready || m.poisoned {
			m.mu.Unlock()
			return api.DeleteDeadResponse{}, ErrManagerNotReady
		}
		target, ok := m.deleteTargetByKeyLocked(call.key)
		if !ok || target.notCreated || target.incarnation != call.lifetime.row.Incarnation {
			m.logDeleteRefusedLocked(ctx, api.DeleteDeadRequest{SandboxID: call.lifetime.row.SandboxID, TaskID: call.key.TaskID}, "await_target_absent")
			m.mu.Unlock()
			return api.DeleteDeadResponse{}, ErrUnknownTask
		}
		if target.exit != nil && target.exit.Confirmed && !unsettledDeleteCreate(m.tasks[call.key]) {
			row, err := m.ensureDeleteTombstoneLocked(call.key)
			if err != nil {
				m.mu.Unlock()
				return api.DeleteDeadResponse{}, err
			}
			result := api.DeleteDeadResponse{Exit: apiExit(*row.Exit), SandboxPID: row.SandboxPID}
			m.mu.Unlock()
			answer, _, err := m.confirmDeleteAnswer(target, result)
			return answer, err
		}
		changed := call.lifetime.changed
		if task := m.tasks[call.key]; task != nil && task.changed != nil {
			changed = task.changed
		}
		lifecycle := m.lifecycleContext()
		m.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return api.DeleteDeadResponse{}, ctx.Err()
		case <-lifecycle.Done():
			return api.DeleteDeadResponse{}, ErrManagerNotReady
		}
	}
}

// confirmDeleteAnswer is the one place a Gateway's answer to a task's Delete is
// fixed, for a delete launcher, for the task service's Delete and for the sweep
// that drops the task's records alike. It stores answer unless one stands
// already, and returns the one that stands; there is nothing to store without a
// Gateway or a confirmed exit. unrecorded reports an answer a delete launcher
// may still ask for and which could not be made a record. Any other failure
// leaves the Delete unanswered, to be retried. It is called without m.mu.
func (m *Manager) confirmDeleteAnswer(target deleteTarget, answer api.DeleteDeadResponse) (_ api.DeleteDeadResponse, unrecorded bool, _ error) {
	confirm := m.deps.ConfirmGatewayDelete
	if confirm == nil || target.identity == nil || !answer.Exit.Confirmed || answer.Exit.Code < 0 || answer.SandboxPID < 0 {
		return answer, false, nil
	}
	confirmed, err := confirm(target.sandbox, target.key.TaskID, target.directory, *target.identity, target.key.Generation.OwnerSession, target.key.Generation.CreateSequence, answer)
	if err != nil {
		m.warnAnswerUnstored(target, err)
		if errors.Is(err, ErrAnswerUnrecordable) {
			return confirmed, true, nil
		}
		return api.DeleteDeadResponse{}, false, ErrManagerNotReady
	}
	return confirmed, false, nil
}

// deleteAnswerLocked reads the confirmed answer of a task without recording
// anything.
func (m *Manager) deleteAnswerLocked(key hostproto.TaskKey) (api.DeleteDeadResponse, bool) {
	if task := m.tasks[key]; task != nil {
		if task.Exit == nil || !task.Exit.Confirmed {
			return api.DeleteDeadResponse{}, false
		}
		return api.DeleteDeadResponse{Exit: apiExit(*task.Exit), SandboxPID: taskPID(task.Front)}, true
	}
	if row, ok := m.tombstones[key]; ok && row.Exit != nil && row.Exit.Confirmed {
		return api.DeleteDeadResponse{Exit: apiExit(*row.Exit), SandboxPID: row.SandboxPID}, true
	}
	return api.DeleteDeadResponse{}, false
}

// recordTaskServiceDeleteLocked records the task service's Delete
// (recordDeleteAndWakeLocked).
func (m *Manager) recordTaskServiceDeleteLocked(target deleteTarget) error {
	_, err := m.recordDeleteAndWakeLocked(target, deleteSourceTaskService)
	return err
}

// Once a Delete which ends no Task service is recorded, the sandbox's deletion
// worker completes it whether or not a request is still there; no Shutdown or
// Finalize RPC is needed afterward.
// The target is already authorized and remains bound to its original generation.
// With neither task nor tombstone left of it (the task was finalized and the
// retention sweep took its records while m.mu was released) nothing is recorded
// and the task is unknown: a record alone would be of a task no pass can finish.
func (m *Manager) recordDeleteAndWakeLocked(target deleteTarget, source deleteSource) (deleteRequestRow, error) {
	if m.poisoned || !m.ready {
		return deleteRequestRow{}, ErrManagerNotReady
	}
	lifetime := m.sandboxLifetimes[target.sandbox]
	if lifetime == nil || lifetime.row.Incarnation != target.incarnation || lifetime.row.Retiring {
		return deleteRequestRow{}, ErrUnknownTask
	}
	if _, ok := m.tombstones[target.key]; !ok && m.tasks[target.key] == nil {
		return deleteRequestRow{}, ErrUnknownTask
	}
	row, err := m.recordDeleteRequestLocked(target, source, false)
	if err != nil {
		return deleteRequestRow{}, err
	}
	m.signalSandboxLocked(lifetime)
	m.scheduleSandboxDeletionLocked(target.sandbox, lifetime)
	return row, nil
}
