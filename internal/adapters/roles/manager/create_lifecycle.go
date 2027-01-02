package manager

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/adapters/task/criruntime"
)

type frontAbortDisposition string

const (
	frontAbortPending  frontAbortDisposition = "pending"
	frontAbortShared   frontAbortDisposition = "shared"
	frontAbortReleased frontAbortDisposition = "released"
)

// Create creates a task. A created task has its sandbox's Front, so its PID is
// this process's, as State shows it (taskPID).
func (m *Manager) Create(ctx context.Context, request CreateRequest) (api.Created, error) {
	generation, err := m.createTask(ctx, request)
	if err != nil {
		return api.Created{}, err
	}
	return api.Created{Generation: apiGeneration(generation), TaskPID: os.Getpid()}, nil
}

func (m *Manager) AbortCreate(ctx context.Context, ownerSession string, sequence uint64, taskID string) error {
	if ctx == nil || ownerSession == "" || sequence == 0 || !fsguard.ValidID(taskID) {
		return ErrFailedPrecondition
	}
	owner, err := m.authorize(ctx)
	if err != nil {
		return err
	}
	if owner.session != ownerSession {
		return ErrInvalidOwner
	}
	// What the abort is for is decided here, once: a recorded task, or a
	// finalized one. A caller sends an abort only once its Create returned or
	// ended its context, and a Create records its task in the hold that checks
	// that context: with neither found, no task is recorded from now on.
	m.lockRPC(ctx)
	task := m.byOwnerSequence[ownerSequence{session: ownerSession, sequence: sequence}]
	if task != nil && task.Key.TaskID != taskID {
		task = nil
	}
	if task == nil {
		if !m.finalizedTombstoneLocked(owner, sequence, taskID) {
			m.unlockRPC()
			return ErrUnknownTask
		}
	} else {
		task.untold = true
	}
	m.unlockRPC()
	// A Create its caller did not accept is told of nothing. That is done
	// before its end is asked; a marker that could not be removed leaves the
	// answer unknown, and does not keep the end from being asked.
	forgetErr := m.forgetExit(criruntime.Container{ID: taskID, Owner: ownerSession, Sequence: sequence})
	if task != nil {
		err = m.abortCreate(ctx, owner, task)
	}
	if forgetErr != nil && (err == nil || errors.Is(err, ErrUnknownTask)) {
		err = fmt.Errorf("%w: forget the exit of the aborted Create: %w", ErrUncertainCleanup, forgetErr)
	}
	return err
}

// abortCreate is AbortCreate's end of the task.
func (m *Manager) abortCreate(ctx context.Context, owner *ownerCapability, task *taskRecord) error {
	m.lockRPC(ctx)
	if m.tasks[task.Key] != task {
		// Finalized meanwhile (its Host's exit batch finalized an aborted
		// Create) or gone with its sandbox: the abort is done.
		m.unlockRPC()
		return nil
	}
	if task.Kind == TaskApp {
		cancelCreate := m.abortAppCreateLocked(task)
		m.unlockRPC()
		if cancelCreate != nil {
			cancelCreate()
		}
		if m.lifecycleContext().Err() != nil {
			// The Manager's lifetime had ended by the release: its list may
			// neither end nor finalize the task, so the abort is not
			// acknowledged.
			return ErrManagerNotReady
		}
		return nil
	}
	if task.frontEnsurePending {
		m.unlockRPC()
		return ErrUncertainCleanup
	}
	// An infra task's AbortCreate answers from the task's state, and OK says
	// that nothing of the task is left for its caller. A committed Create its
	// caller did not accept (it left after the commit, or failed to publish the
	// task's address) is retired here. A Create that failed (closed with an
	// error) answers OK only after its known Front is released or a shared
	// Front is settled.
	if createPublished(task) {
		key, finalized := task.Key, task.Finalized
		m.unlockRPC()
		if finalized {
			return nil
		}
		return m.retireInfra(ctx, key)
	}
	if task.createClosed {
		var err error
		switch {
		case !task.Finalized && (task.FrontAbortDisposition == frontAbortPending ||
			task.Front.Validate() == nil && !task.FrontReleased && task.FrontAbortDisposition != frontAbortShared):
			if task.Aborted && task.Front.Validate() == nil && task.Front.Role == rolerun.RoleFront &&
				task.Front.SubjectID == owner.sandbox && task.Front.ManagerBootID == owner.bootID {
				key, stopped := task.Key, taskExitConfirmed(task)
				m.unlockRPC()
				if !stopped {
					if stopErr := m.Stop(ctx, key, StopRequest{Signal: uint32(syscall.SIGKILL)}); stopErr != nil {
						return stopErr
					}
				}
				return m.FinalizeTask(ctx, key)
			}
			err = ErrUncertainCleanup
		case !task.Finalized && !task.Aborted:
			err = ErrUncertainCleanup
		}
		m.unlockRPC()
		return err
	}
	if task.State == StateRunning || task.Finalized {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	// The Create still runs: it is marked aborted and cancelled, and its
	// Create settles it.
	if task.Aborted {
		m.unlockRPC()
		return ErrUncertainCleanup
	}
	task.Aborted = true
	if !taskExitConfirmed(task) {
		m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
	}
	task.UpdatedAt = time.Now().UTC()
	m.taskChangedLocked(task)
	cancelCreate := task.createCancel
	m.unlockRPC()
	if cancelCreate != nil {
		cancelCreate()
	}
	return ErrUncertainCleanup
}

// abortAppCreateLocked is AbortCreate of an app task, in every state, a
// published Create's too (its caller sends it only for a Create it did not
// accept): the record is asked its end (Create aborted, kill) and its
// finalization, both before the list is read once. An open record, or a
// preparing one with nothing out, is settled and finalized in this hold
// (row 2); a Prepare out is ended after its answer; a prepared or live one
// is ended by End (row 4). An end already wanted keeps its cause. It answers
// OK; the record settles and finalizes the task. A Create still undecided
// is marked aborted, and the cancel of its context returned for after the
// hold: it fails as an aborted one, unless its record was settled before,
// whose stored failure it returns.
func (m *Manager) abortAppCreateLocked(task *taskRecord) func() {
	var cancelCreate func()
	if !task.createClosed && !task.Aborted && !task.Finalized {
		task.Aborted = true
		if !taskExitConfirmed(task) {
			m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
		}
		task.UpdatedAt = time.Now().UTC()
		m.taskChangedLocked(task)
		cancelCreate = task.createCancel
	}
	m.wantTaskFinalizeLocked(task, finalizeByAbort)
	m.wantTaskEndLocked(task, endCauseAborted, endKill)
	m.runTaskListLocked(task)
	return cancelCreate
}

// finalizedTombstoneLocked reports whether the task of an owner's Create
// sequence has a finalized tombstone.
func (m *Manager) finalizedTombstoneLocked(owner *ownerCapability, sequence uint64, taskID string) bool {
	return m.tombstones[hostproto.TaskKey{TaskID: taskID, Generation: hostproto.Generation{BootID: owner.bootID, OwnerSession: owner.session, CreateSequence: sequence}}].Finalized
}

// A task's Create has one of three outcomes on its record: undecided (not
// closed), published (closed with no error: CREATED was published), or
// failed (closed with an error). createPublished is the one test of the
// second; signal 0, stoppable and Start read it.
func createPublished(task *taskRecord) bool {
	return task.createClosed && task.createErr == nil
}

func (m *Manager) closeCreateLocked(task *taskRecord, err error) {
	if task.createClosed {
		return
	}
	task.createErr = err
	task.createClosed = true
	task.createCancel = nil
	task.createCtx, task.createLease = nil, nil
	close(task.createDone)
	m.signalTaskLocked(task)
	m.tellExitLocked(task)
}

func (m *Manager) finishCreateLocked(task *taskRecord, err error) {
	m.closeCreateLocked(task, err)
	m.signalTaskLocked(task)
}

// watchCreateCancellation marks an infra task's Create whose caller left (or
// whose owner's lease ended) while it is still open as aborted. An app
// task's Create decides its own outcome (createCall.decideLocked).
func (m *Manager) watchCreateCancellation(task *taskRecord, ctx context.Context) {
	<-ctx.Done()
	m.mu.Lock()
	defer m.mu.Unlock()
	if task.createClosed || task.Finalized || task.Aborted {
		return
	}
	task.Aborted = true
	if task.State != StateCreated && task.State != StateRunning && task.State != StateStopped && task.State != StateDeleted {
		m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
	}
	m.taskChangedLocked(task)
}

// holdPendingInfraFrontLocked keeps app admission closed for this sandbox
// until the failed infra Create's Front has been settled and finalized.
func (m *Manager) holdPendingInfraFrontLocked(task *taskRecord) {
	if m.pendingInfraFront == nil {
		m.pendingInfraFront = make(map[string]*taskRecord)
	}
	m.pendingInfraFront[task.SandboxID] = task
}

func (m *Manager) abortLateInfraCreate(ctx context.Context, task *taskRecord, identity FrontIdentity, cause error) error {
	if cause == nil {
		cause = context.Canceled
	}
	m.lockRPC(ctx)
	if m.tasks[task.Key] != task {
		m.unlockRPC()
		return ErrUnknownTask
	}
	if task.createClosed && task.createErr != nil && !task.frontEnsurePending {
		err := task.createErr
		m.unlockRPC()
		return err
	}
	if task.Finalized {
		m.unlockRPC()
		return ErrTaskFinalized
	}
	m.holdPendingInfraFrontLocked(task)
	if taskExitConfirmed(task) {
		if task.Front != identity {
			err := errors.Join(cause, ErrUncertainCleanup)
			m.finishCreateLocked(task, err)
			m.unlockRPC()
			return err
		}
		task.frontEnsurePending = false
		m.taskChangedLocked(task)
		m.finishCreateLocked(task, cause)
		m.unlockRPC()
		return cause
	}
	task.frontEnsurePending = true
	task.Aborted = true
	m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
	task.Front = identity
	task.FrontAbortDisposition = frontAbortPending
	m.taskChangedLocked(task)
	m.unlockRPC()

	cleanupCtx, cancel := context.WithTimeout(context.Background(), supervisor.MaxCleanupTimeout)
	defer cancel()
	resolved, err := m.deps.Sandboxes.Resolve(cleanupCtx, task.SandboxID)
	if err != nil || identity.Validate() != nil || resolved != identity {
		if err == nil {
			err = ErrUncertainCleanup
		}
		m.lockRPC(ctx)
		if m.tasks[task.Key] == task && task.Front == identity && !task.Finalized {
			task.frontEnsurePending = false
		}
		m.finishCreateLocked(task, errors.Join(cause, err))
		m.unlockRPC()
		return errors.Join(cause, err)
	}

	m.lockRPC(ctx)
	shared := false
	for _, candidate := range m.tasks {
		if candidate == task || candidate.SandboxID != task.SandboxID || candidate.Finalized || candidate.Aborted ||
			candidate.Front != identity || !candidate.createClosed || candidate.createErr != nil {
			continue
		}
		shared = true
		break
	}
	if shared {
		task.FrontAbortDisposition = frontAbortShared
		m.setTaskLifecycleLocked(task, StateDeleted, true)
		task.FrontReleased = false
		task.Exit = nil
		if err := m.finalizeTaskLocked(task); err != nil {
			m.finishCreateLocked(task, err)
			m.unlockRPC()
			return err
		}
		task.frontEnsurePending = false
		m.finishCreateLocked(task, cause)
		m.unlockRPC()
		return cause
	}
	m.unlockRPC()

	if err := m.deps.Sandboxes.Release(cleanupCtx, task.SandboxID); err != nil {
		m.lockRPC(ctx)
		if m.tasks[task.Key] == task && task.Front == identity && !task.Finalized {
			task.frontEnsurePending = false
		}
		m.finishCreateLocked(task, errors.Join(cause, err))
		m.unlockRPC()
		return errors.Join(cause, err)
	}

	var proof rolerun.Ended
	var ended bool
	var exactRetirement bool
	if m.deps.Runs != nil {
		retired, ok := m.deps.Sandboxes.RetiredIdentity(task.SandboxID)
		if ok && retired == identity {
			exactRetirement = true
			proof, ended = m.deps.Runs.Ended(identity)
		}
	}
	m.lockRPC(ctx)
	if m.tasks[task.Key] != task || task.Front != identity {
		err := errors.Join(cause, ErrUncertainCleanup)
		m.finishCreateLocked(task, err)
		m.unlockRPC()
		return err
	}
	if taskExitConfirmed(task) {
		task.frontEnsurePending = false
		m.taskChangedLocked(task)
		m.finishCreateLocked(task, cause)
		m.unlockRPC()
		return cause
	}
	if intent, ok := m.deleteRequests[task.Key]; ok {
		if !ended || !proof.Matches(identity) || intent.Key != task.Key ||
			intent.SandboxID != task.SandboxID || intent.SandboxIncarnation != task.SandboxIncarnation ||
			task.BundleIdentity == nil || intent.BundleIdentity != *task.BundleIdentity ||
			!childrenTerminalLocked(m, task.SandboxID, task.Key) {
			err := errors.Join(cause, ErrUncertainCleanup)
			if exactRetirement {
				task.frontEnsurePending = false
			}
			m.finishCreateLocked(task, err)
			m.unlockRPC()
			return err
		}
		if err := m.confirmInfraExitLocked(task, proof); err != nil {
			err = errors.Join(cause, err)
			if exactRetirement {
				task.frontEnsurePending = false
			}
			m.finishCreateLocked(task, err)
			m.unlockRPC()
			return err
		}
	}
	task.FrontAbortDisposition = frontAbortReleased
	m.setTaskLifecycleLocked(task, StateDeleted, true)
	task.FrontReleased = true
	if err := m.finalizeTaskLocked(task); err != nil {
		m.finishCreateLocked(task, err)
		m.unlockRPC()
		return err
	}
	task.frontEnsurePending = false
	m.finishCreateLocked(task, cause)
	m.unlockRPC()
	return cause
}

func (m *Manager) failCreate(ctx context.Context, task *taskRecord, err error, uncertain bool) error {
	m.lockRPC(ctx)
	// A known refusal must keep a concurrent producer's settlement.
	if task.createClosed && (!uncertain || task.Kind == TaskApp) {
		settled := task.createErr
		if settled == nil {
			settled = ErrFailedPrecondition
		}
		m.unlockRPC()
		return settled
	}
	if task.Kind == TaskApp {
		// An app's Create fails here only before its record is bound to a
		// Host: no Host holds anything of it, and no isolate can exist for
		// it, whatever the error. A Host doubt met on the way (an uncertain
		// Host start) closed the group where it was seen (placeApp). The
		// Create fails in its own hold with err, a refusal unless its context
		// ended meanwhile (failAppCreateLocked chooses the end's cause), and
		// row 2 settles it and finalizes it.
		err = m.failAppCreateLocked(task, err, true)
		m.unlockRPC()
		return err
	}
	if uncertain {
		if !task.Aborted {
			task.Aborted = true
			if task.State != StateCreated && task.State != StateRunning && task.State != StateStopped && task.State != StateDeleted {
				m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
			}
			m.taskChangedLocked(task)
		}
		m.closeGroupForHostCallLocked(task, "create_failed", err, task.backend)
		if task.createClosed {
			settled := task.createErr
			if settled == nil {
				settled = err
			}
			m.unlockRPC()
			return settled
		}
		m.closeCreateLocked(task, err)
		m.unlockRPC()
		return err
	}
	// This refusal owns the settlement, through the one finalization
	// (finalizeTaskLocked): the tombstone, the owner's finalized high-water
	// and the release of the reservation, as for every finalized task. The
	// Create's deferred record reports it once.
	if finalizeErr := m.finalizeRefusedTaskLocked(task, Exit{Code: 1, Message: err.Error()}); finalizeErr != nil {
		// finalizeTaskLocked closed the group for the task. The caller sees
		// that the outcome could not be recorded.
		settlementErr := fmt.Errorf("record Create refusal (%v): %w", err, finalizeErr)
		m.closeCreateLocked(task, settlementErr)
		m.unlockRPC()
		return settlementErr
	}
	m.closeCreateLocked(task, err)
	m.unlockRPC()
	return err
}

// canceledBeforeAssignment reports whether an error of Sandboxes.Resolve or
// Hosts.ReadyForGroup is certain to be only the cancellation of this Create:
// the Create's context is done, the error is exactly that context's error
// (neither joined with nor wrapping another cause, such as an uncertain
// start) and no part of an identity came back (assigned is false). A startup
// timeout while the caller is alive is not one. Every other error keeps the
// uncertain path.
func canceledBeforeAssignment(createCtx context.Context, assigned bool, err error) bool {
	cause := createContextError(createCtx)
	return cause != nil && err == cause && !assigned
}

// abortUnpreparedCreateLocked ends a Create stopped before its record was
// bound to a Host, in the Create's own hold (failAppCreateLocked: its end
// and its finalization, which settle the open record in this hold, row 2).
// seen is what stopped it. It is entered with lockRPC held and releases it.
func (m *Manager) abortUnpreparedCreateLocked(task *taskRecord, seen error) error {
	err := m.failAppCreateLocked(task, seen, false)
	m.unlockRPC()
	return err
}

// moduleDigest returns the module SHA-256 as bare lowercase hex, the single
// module digest representation shared with bundle.LoadRoot and the host wire.
func moduleDigest(code string) string {
	sum := sha256.Sum256([]byte(code))
	return hex.EncodeToString(sum[:])
}

func requestFingerprint(request CreateRequest) (string, string) {
	codeHash := moduleDigest(request.CodeUTF8)
	stable := struct {
		Owner            string              `json:"owner"`
		Sequence         uint64              `json:"sequence"`
		Task             string              `json:"task"`
		Sandbox          string              `json:"sandbox"`
		BundleDir        string              `json:"bundle_dir"`
		Kind             TaskKind            `json:"kind"`
		Digest           string              `json:"digest"`
		CodeHash         string              `json:"code_hash"`
		Env              map[string]string   `json:"env,omitempty"`
		Bindings         *bundle.Bindings    `json:"bindings,omitempty"`
		Heap             uint64              `json:"heap"`
		Group            string              `json:"group"`
		Stdout           string              `json:"stdout"`
		Stderr           string              `json:"stderr"`
		Terminal         bool                `json:"terminal"`
		BundleIdentity   *api.BundleIdentity `json:"bundle_identity,omitempty"`
		AnnotationFamily string              `json:"annotation_family,omitempty"`
	}{
		Owner: request.OwnerSession, Sequence: request.CreateSequence, Task: request.TaskID, Sandbox: request.SandboxID,
		BundleDir: request.BundleDir, Kind: request.TaskKind, Digest: request.BundleDigest, CodeHash: codeHash,
		Env: request.Env, Bindings: request.Bindings,
		Heap: request.HeapBytes, Group: request.SharingGroup, Stdout: request.Stdout, Stderr: request.Stderr, Terminal: request.Terminal,
		BundleIdentity: request.BundleIdentity, AnnotationFamily: request.AnnotationFamily,
	}
	encoded, _ := json.Marshal(stable)
	fingerprint := sha256.Sum256(encoded)
	return hex.EncodeToString(fingerprint[:]), codeHash
}

func validateOutputPath(value string) error {
	if value == "" {
		return nil
	}
	if !filepath.IsAbs(value) || filepath.Clean(value) != value || strings.IndexByte(value, 0) >= 0 ||
		len(value) > fsguard.MaxPathBytes || !utf8.ValidString(value) {
		return ErrFailedPrecondition
	}
	return nil
}
