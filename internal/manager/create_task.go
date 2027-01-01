package manager

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/rolerun"
	"github.com/runv8/runv8/internal/supervisor"
)

// createCall is one Create's state that its phases share: the checked
// request and its owner, the task once recorded, the Host it was placed on,
// and what its one exit reads (conclude): the stage it reached, whether it
// hands over a retained outcome.
type createCall struct {
	m       *Manager
	ctx     context.Context
	request CreateRequest
	owner   *ownerCapability
	group   string

	stage string
	// retained: this call returns the outcome of an earlier Create of the
	// same sequence, which that Create decided and recorded.
	retained bool

	fingerprint string
	codeHash    string
	seqKey      ownerSequence
	generation  hostproto.Generation
	key         hostproto.TaskKey

	createCtx    context.Context
	cancelCreate context.CancelFunc
	rowOwner     *ownerRow
	task         *taskRecord
	hostIdentity supervisor.ProcessIdentity
	backend      hostpool.Backend
	// life is the Host incarnation this Create received from the pool; its
	// end asks whether anything still uses it (host_end.go).
	life *hostLife
}

// createCallerContextKey retains the direct caller for the initial record check.
type createCallerContextKey struct{}

// createTask runs Create's phases in order. It holds every deferred step, in
// the order they are registered; a phase that ends the call says so.
func (m *Manager) createTask(ctx context.Context, request CreateRequest) (_ hostproto.Generation, resultErr error) {
	started := time.Now()
	request.Env = maps.Clone(request.Env)
	request.Bindings = request.Bindings.Clone()
	c := &createCall{m: m, ctx: ctx, request: request, stage: api.StageAdmission}
	// The one exit is registered first, before the request is checked: every
	// outcome, a refusal of the first check too, is concluded once.
	defer func() {
		resultErr = c.conclude(resultErr)
		m.logOperationDeadline(ctx, api.MethodCreate, c.stage, resultErr)
	}()
	if err := c.checkRequest(); err != nil {
		return hostproto.Generation{}, err
	}
	c.stage = api.StageReserve
	if err := c.checkLimits(); err != nil {
		return hostproto.Generation{}, err
	}
	if err := c.admitApp(); err != nil {
		return hostproto.Generation{}, err
	}
	createCtx, cancelCreate, ownerLeaseWorker, err := m.contextWithOwnerLease(ctx, c.owner)
	if err != nil {
		return hostproto.Generation{}, err
	}
	defer cancelCreate()
	releaseOwnerLeaseWorker := func() {
		if ownerLeaseWorker != nil {
			ownerLeaseWorker.release()
		}
	}
	defer releaseOwnerLeaseWorker()
	releaseTransition, err := m.acquireSandboxTransition(createCtx, c.owner.sandbox)
	if err != nil {
		return hostproto.Generation{}, err
	}
	// The two steps that take m.mu again at the end of the Create (the sandbox
	// transition's release, and the cleanup of the group's Create fence) run when
	// the rest of the Create has returned, and are not deferred: the rest holds
	// m.mu by hand in many places, and a panic there reaches a deferred step
	// while m.mu is held, which would wait for it for ever instead of ending the
	// process. A panic skips them.
	generation, createErr := func() (hostproto.Generation, error) {
		c.createCtx, c.cancelCreate = createCtx, cancelCreate
		if generation, done, err := c.admitLocked(); done {
			return generation, err
		}
		// An infra task's Create is marked aborted by a watcher when its caller
		// leaves; an app task's Create decides its outcome in its own hold.
		var cancellationWorker *managerWorkerTicket
		if c.request.TaskKind == TaskInfra {
			ticket, ok := m.reserveManagerWorker()
			if !ok {
				m.unlockRPC()
				return hostproto.Generation{}, ErrManagerNotReady
			}
			defer ticket.release()
			cancellationWorker = ticket
		}
		if err := c.recordTaskLocked(); err != nil {
			return hostproto.Generation{}, err
		}
		group, task := c.group, c.task
		returnWithRPCLock := false
		generation, err := func() (hostproto.Generation, error) {
			c.reserveLocked()

			c.stage = "placement"
			if c.request.TaskKind == TaskInfra {
				cancellationWorker.start(func() { m.watchCreateCancellation(task, createCtx) })
				return c.placeInfra()
			}
			if done, err := c.placeApp(); done {
				return hostproto.Generation{}, err
			}
			if err := c.awaitRecord(); err != nil {
				return hostproto.Generation{}, err
			}
			// The Create's own hold published CREATED.
			c.stage = "commit"
			m.logTaskCreated(ctx, task, started)
			returnWithRPCLock = true
			return c.generation, nil
		}()
		if returnWithRPCLock {
			defer m.unlockRPC()
		} else {
			m.mu.Lock()
			defer m.mu.Unlock()
		}
		m.endGroupCreateLocked(group, c.life, c.request.TaskKind == TaskApp)
		return generation, err
	}()
	releaseTransition()
	// A Create that published nothing is told of by its answer alone. One that
	// recorded a task made its marker with it.
	if createErr != nil && c.task != nil {
		if err := m.exits.Forget(container(c.key)); err != nil {
			// This Create does not try again, though an AbortCreate of it may.
			// What is left is seen to once this run has ended.
			record := ExitNoticeFailed(err, 1)
			record.Next = diag.NextNone
			m.emit(context.Background(), record)
		}
	}
	return generation, createErr
}

// checkRequest checks the request against its owner and settles its sharing
// group.
func (c *createCall) checkRequest() error {
	m, ctx, request := c.m, c.ctx, &c.request
	if ctx == nil {
		return ErrInvalidOwner
	}
	owner, err := m.authorize(ctx)
	if err != nil {
		return err
	}
	if request.OwnerSession != owner.session || request.SandboxID != owner.sandbox || !fsguard.ValidID(request.TaskID) || request.CreateSequence == 0 ||
		len(request.BundleDigest) > 256 || !utf8.ValidString(request.CodeUTF8) || len(request.CodeUTF8) > hostproto.MaxCodeBytes {
		return ErrFailedPrecondition
	}
	if request.TaskKind != TaskApp && request.TaskKind != TaskInfra {
		return ErrInvalidTaskKind
	}
	// The infra task's ID is the sandbox's, and no other task has it.
	if (request.TaskKind == TaskInfra) != (request.TaskID == request.SandboxID) {
		return ErrFailedPrecondition
	}
	request.BundleIdentity = cloneBundleIdentity(request.BundleIdentity)
	if request.BundleDir == "" && (request.BundleIdentity != nil || request.AnnotationFamily != "") ||
		request.BundleDir != "" && !validBundleMetadata(request.BundleIdentity, request.AnnotationFamily) {
		return ErrFailedPrecondition
	}
	// An app task executes pinned module code, so its bundle digest must be
	// exactly the module SHA-256 as bare lowercase hex (bundle.LoadRoot's Digest),
	// which is also what Prepare.module_digest carries on the host wire. No
	// other spelling (for example the "sha256:"-prefixed image-digest form) is
	// accepted. A sandbox (infra) bundle carries no module: bundle.LoadRoot returns
	// neither code nor digest for it, and the infra task is represented by the
	// Front.
	if !hostproto.ValidEnvironment(request.Env) ||
		request.TaskKind == TaskApp && request.BundleDigest != moduleDigest(request.CodeUTF8) ||
		request.TaskKind == TaskInfra && (request.CodeUTF8 != "" || request.BundleDigest != "" || len(request.Env) != 0) ||
		request.Bindings != nil && (request.TaskKind != TaskApp || !request.Bindings.Valid(m.cfg.BindingLimits)) {
		return ErrFailedPrecondition
	}
	// env has one property for each name, and the Host closes on a Prepare that
	// has one twice.
	for _, name := range request.Bindings.Names() {
		if _, also := request.Env[name]; also {
			return ErrFailedPrecondition
		}
	}
	group, ok := m.sandboxGroup(owner.sandbox)
	if !ok || request.SharingGroup != "" && request.SharingGroup != group {
		return ErrFailedPrecondition
	}
	// A dedicated Pod is its own group whatever the policy groups by.
	if request.TaskKind == TaskApp && m.byImage(owner.sandbox) && !owner.dedicated {
		group = imageGroup(group, request.BundleDigest)
	}
	request.SharingGroup = group
	c.owner, c.group = owner, group
	return nil
}

// checkLimits settles the task's heap and checks it, the bundle directory and
// the output paths. It runs before the request's fingerprint is taken: an app
// that names no heap and one that names the Manager's make the same request.
func (c *createCall) checkLimits() error {
	m, request := c.m, &c.request
	if request.TaskKind == TaskApp {
		if request.HeapBytes == 0 {
			request.HeapBytes = m.cfg.Limits.TaskHeapLimitBytes
		}
		if request.HeapBytes != m.cfg.Limits.TaskHeapLimitBytes {
			return ErrResourceExhausted
		}
	} else if request.HeapBytes != 0 {
		return ErrFailedPrecondition
	}
	if request.BundleDir != "" {
		clean := filepath.Clean(request.BundleDir)
		if !filepath.IsAbs(request.BundleDir) || clean != request.BundleDir || strings.IndexByte(request.BundleDir, 0) >= 0 ||
			len(request.BundleDir) > fsguard.MaxPathBytes || !utf8.ValidString(request.BundleDir) {
			return ErrFailedPrecondition
		}
	}
	if err := validateOutputPath(request.Stdout); err != nil {
		return fmt.Errorf("stdout path: %w", err)
	}
	if err := validateOutputPath(request.Stderr); err != nil {
		return fmt.Errorf("stderr path: %w", err)
	}
	return nil
}

// checkAdmissionLocked refuses a Create while the Manager is not ready or the
// group is closed or fencing.
func (c *createCall) checkAdmissionLocked() error {
	if !c.m.ready || c.m.poisoned {
		return ErrManagerNotReady
	}
	return c.groupClosedErrLocked(api.StageAdmission)
}

// groupClosedErrLocked is the refusal of a group that is closed, or one of
// whose sandboxes is being fenced, at stage; nil when it is open. The
// blocker it names is copied in this hold. A Create refused here has issued
// nothing, so nothing is in doubt and nothing is closed: it is settled as a
// known refusal (groupClosedRefusal).
func (c *createCall) groupClosedErrLocked(stage string) error {
	m, group := c.m, c.group
	if !m.groupClosed[group] && !m.groupFencingLocked(group) {
		return nil
	}
	b := m.admissionBlockerLocked(group, m.deps.Hosts)
	m.logGroupBlockedLocked(b)
	return groupClosedRefusal{stage: stage, blocker: b.blocker}
}

// errFrontLost refuses a Create whose resolved Front ended before the task
// was bound to it.
var errFrontLost = fmt.Errorf("%w: the sandbox's Front ended before the task was bound", ErrFailedPrecondition)

// heldTaskIDErrLocked is the refusal of a Create whose task ID current, not yet
// finalized, still holds. For current's own owner, when current's Create failed,
// it is a matter of time: the Manager finalizes that task without another
// request, and the refusal for holding the ID goes away then.
func heldTaskIDErrLocked(current *taskRecord, session string) error {
	if current.Key.Generation.OwnerSession == session && finalizingFailedCreate(current) {
		return api.NewRefusal(api.ReasonTaskIDReclaiming, "", nil)
	}
	return ErrAlreadyExists
}

// bundleClosedLocked reports that a Gateway takes no further Create of the
// bundle request names: the answer of a Delete of an earlier task made from it
// is, or can still be, stored for the bundle (confirmDeleteAnswer), and a delete
// launcher of a task made from the bundle now would be given it, without
// reaching the task. Of an earlier assignment's tasks only the records' names
// are known, so a claim alone refuses the bundle too, though no Delete of it may
// ever have been asked.
func (m *Manager) bundleClosedLocked(sandbox string, request *CreateRequest) bool {
	assignments := m.deps.GatewayAssignments
	return assignments != nil && request.BundleIdentity != nil &&
		assignments.TaskBundleClosed(sandbox, request.TaskID, request.BundleDir, bundleIdentityOf(*request.BundleIdentity))
}

// admitApp derives the task's key and, for an app task, checks admission
// before the owner lease and the sandbox transition are taken.
func (c *createCall) admitApp() error {
	m, ctx, request, owner, group := c.m, c.ctx, &c.request, c.owner, c.group
	fingerprint, codeHash := requestFingerprint(*request)
	seqKey := ownerSequence{session: owner.session, sequence: request.CreateSequence}
	// A live owner can only create in its own boot and session. Use that
	// full key for replay checks under m.mu, even with many retained exits.
	generation := hostproto.Generation{BootID: owner.bootID, OwnerSession: owner.session, CreateSequence: request.CreateSequence}
	key := hostproto.TaskKey{TaskID: request.TaskID, Generation: generation}
	c.fingerprint, c.codeHash, c.seqKey, c.generation, c.key = fingerprint, codeHash, seqKey, generation, key
	if request.TaskKind == TaskApp {
		m.lockRPC(ctx)
		if err := c.checkAdmissionLocked(); err != nil {
			m.unlockRPC()
			return err
		}
		exactRetry := false
		if existing := m.byOwnerSequence[seqKey]; existing != nil {
			if existing.Finalized {
				m.unlockRPC()
				return ErrTaskFinalized
			}
			if existing.Fingerprint != fingerprint || existing.Key.TaskID != request.TaskID {
				m.unlockRPC()
				return ErrAlreadyExists
			}
			exactRetry = true
		} else if m.tombstones[key].Finalized {
			m.unlockRPC()
			return ErrTaskFinalized
		} else if rowOwner := m.ownerRows[owner.session]; rowOwner == nil || request.CreateSequence <= rowOwner.LastCreateSequence {
			m.unlockRPC()
			return ErrStaleGeneration
		} else if m.infraGoneLocked(owner.sandbox) || m.idKeptLocked(owner.sandbox, request.TaskID) {
			// Before the task ID and the room are looked at: neither changes it.
			m.unlockRPC()
			return ErrFailedPrecondition
		} else if current := m.latestBySandboxTask[sandboxTaskKey(owner.sandbox, request.TaskID)]; current != nil && !current.Finalized {
			err := heldTaskIDErrLocked(current, owner.session)
			m.unlockRPC()
			return err
		} else if m.bundleClosedLocked(owner.sandbox, request) {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		if !exactRetry {
			usage := m.groupUsage[group]
			if usage.count >= m.cfg.Limits.MaxTasksPerHost {
				admissionErr := errMaxTasksPerHost()
				m.unlockRPC()
				return admissionErr
			}
			if !c.hostHeapFits(usage.bytes, request.HeapBytes) {
				m.unlockRPC()
				return errMemoryBudget()
			}
		}
		m.unlockRPC()
	}
	return nil
}

// admitLocked takes the RPC lock and checks admission again under the owner
// lease. An exact retry is answered here, once the first Create is done.
// It returns with the lock held unless done.
func (c *createCall) admitLocked() (hostproto.Generation, bool, error) {
	m, ctx, request, owner, group := c.m, c.ctx, &c.request, c.owner, c.group
	createCtx, seqKey, fingerprint, key := c.createCtx, c.seqKey, c.fingerprint, c.key
	m.lockRPC(ctx)
	if err := m.validateRetainedOwnerLocked(createCtx, owner); err != nil {
		m.unlockRPC()
		return hostproto.Generation{}, true, err
	}
	if err := c.checkAdmissionLocked(); err != nil {
		m.unlockRPC()
		return hostproto.Generation{}, true, err
	}
	if existing := m.byOwnerSequence[seqKey]; existing != nil {
		if existing.Finalized {
			m.unlockRPC()
			return hostproto.Generation{}, true, ErrTaskFinalized
		}
		if existing.Fingerprint != fingerprint || existing.Key.TaskID != request.TaskID {
			m.unlockRPC()
			return hostproto.Generation{}, true, ErrAlreadyExists
		}
		generation := existing.Key.Generation
		done := existing.createDone
		m.unlockRPC()
		if done != nil {
			select {
			case <-done:
			case <-createCtx.Done():
				return hostproto.Generation{}, true, createCtx.Err()
			}
		}
		m.lockRPC(ctx)
		state, settle, aborted := existing.State, existing.settle, existing.Aborted
		createErr := existing.createErr
		m.unlockRPC()
		if createErr != nil {
			c.retained = true // This call is returning a retained outcome.
			return hostproto.Generation{}, true, createErr
		}
		if existing.Kind == TaskApp {
			// An app's Create succeeded while its record is prepared or live.
			if settle == settlePrepared || settle == settleLive {
				return generation, true, nil
			}
			return hostproto.Generation{}, true, ErrFailedPrecondition
		}
		if aborted {
			return hostproto.Generation{}, true, ErrFailedPrecondition
		}
		if state == StateCreated || state == StateRunning || state == StateStopped || state == StateDeleted {
			return generation, true, nil
		}
		return hostproto.Generation{}, true, ErrFailedPrecondition
	}
	if m.tombstones[key].Finalized {
		m.unlockRPC()
		return hostproto.Generation{}, true, ErrTaskFinalized
	}
	rowOwner := m.ownerRows[owner.session]
	if rowOwner == nil || request.CreateSequence <= rowOwner.LastCreateSequence {
		m.unlockRPC()
		return hostproto.Generation{}, true, ErrStaleGeneration
	}
	if m.infraGoneLocked(owner.sandbox) || m.idKeptLocked(owner.sandbox, request.TaskID) {
		m.unlockRPC()
		return hostproto.Generation{}, true, ErrFailedPrecondition
	}
	if current := m.latestBySandboxTask[sandboxTaskKey(owner.sandbox, request.TaskID)]; current != nil && !current.Finalized {
		err := heldTaskIDErrLocked(current, owner.session)
		m.unlockRPC()
		return hostproto.Generation{}, true, err
	}
	if request.TaskKind == TaskApp {
		if m.bundleClosedLocked(owner.sandbox, request) {
			m.unlockRPC()
			return hostproto.Generation{}, true, ErrFailedPrecondition
		}
		if m.pendingInfraFront[owner.sandbox] != nil {
			m.unlockRPC()
			return hostproto.Generation{}, true, ErrUncertainCleanup
		}
		usage := m.groupUsage[group]
		if usage.count >= m.cfg.Limits.MaxTasksPerHost {
			admissionErr := errMaxTasksPerHost()
			m.unlockRPC()
			return hostproto.Generation{}, true, admissionErr
		}
		if !c.hostHeapFits(usage.bytes, request.HeapBytes) {
			m.unlockRPC()
			return hostproto.Generation{}, true, errMemoryBudget()
		}
	}
	c.rowOwner = rowOwner
	return hostproto.Generation{}, false, nil
}

// recordTaskLocked records the starting task and opens the group's Create
// fence. On error it has released the RPC lock.
func (c *createCall) recordTaskLocked() error {
	m, request, owner, group := c.m, &c.request, c.owner, c.group
	key, codeHash, fingerprint, cancelCreate, seqKey := c.key, c.codeHash, c.fingerprint, c.cancelCreate, c.seqKey
	if err := stopContextError(c.ctx); err != nil {
		m.unlockRPC()
		return err
	}
	if err := createContextError(c.createCtx); err != nil {
		m.unlockRPC()
		return err
	}
	if !owner.createDeadline.IsZero() {
		if !time.Now().Before(owner.createDeadline) {
			m.unlockRPC()
			return context.DeadlineExceeded
		}
		if request.TaskKind != TaskInfra {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
	}
	if request.TaskKind == TaskApp && owner.process.Role == rolerun.RoleTaskService && m.orphanSandboxHistoryAbsentLocked(owner.sandbox) {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	var lifetime *sandboxLifetime
	var incarnation uint64
	if request.BundleIdentity != nil {
		var err error
		lifetime, err = m.sandboxForCreateLocked(owner.sandbox, request.AnnotationFamily)
		if err != nil {
			if err == ErrResourceExhausted {
				// The sandbox incarnation counter is spent: an operator's to fix.
				err = incarnationExhausted{err}
			}
			m.unlockRPC()
			return err
		}
		if lifetime.row.OwnerSession != "" && lifetime.row.OwnerSession != owner.session {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		incarnation = lifetime.row.Incarnation
	}
	now := time.Now().UTC()
	task := &taskRecord{
		Key: key, SandboxID: owner.sandbox, BundleDir: request.BundleDir, Kind: request.TaskKind,
		SandboxIncarnation: incarnation,
		BundleIdentity:     request.BundleIdentity, AnnotationFamily: request.AnnotationFamily,
		BundleDigest: request.BundleDigest, CodeHash: codeHash, Fingerprint: fingerprint, Group: group,
		HeapBytes: request.HeapBytes, Stdout: request.Stdout, Stderr: request.Stderr, Terminal: request.Terminal,
		State: StateStarting, Reservation: request.TaskKind == TaskApp, CreatedAt: now, UpdatedAt: now,
		changed: make(chan struct{}), createDone: make(chan struct{}), createCancel: cancelCreate,
		createCtx: c.createCtx, createLease: owner.lease,
		bindings: request.Bindings,
	}
	// The marker of the container's exit is made in the hold that records the
	// task: whatever else sees the task finds its marker made. A container
	// whose end could not be told is not created.
	if err := m.exits.Prepare(container(key)); err != nil {
		m.unlockRPC()
		m.warnExitNotice(err, 1)
		return fmt.Errorf("make the marker of the container's exit: %w", err)
	}
	// Recorded only now: a sandbox whose infra task was never recorded has to
	// stay unknown, for its first Create's deadline to reclaim it.
	if lifetime != nil {
		m.recordSandboxLocked(lifetime, owner.session)
	}
	m.retainTaskLocked(task)
	m.byOwnerSequence[seqKey] = task
	m.latestBySandboxTask[sandboxTaskKey(owner.sandbox, request.TaskID)] = task
	if request.TaskKind == TaskApp {
		m.noteSandboxGroupLocked(owner.sandbox, group)
	}
	// Of every task: an answer to a Delete is stored for no other one.
	if assignments := m.deps.GatewayAssignments; assignments != nil && request.BundleIdentity != nil {
		assignments.NoteTaskCreate(owner.sandbox, request.TaskID, request.BundleDir, bundleIdentityOf(*request.BundleIdentity), owner.session, request.CreateSequence)
	}
	// An abort can finalize the task before this body finishes using the Host.
	// Drop the retirement fence at return, reusing the final RPC lock when
	// the app Create commits.
	m.beginGroupCreateLocked(group)
	c.task = task
	if request.TaskKind == TaskInfra {
		owner.createDeadline = time.Time{}
	}
	return nil
}

// reserveLocked counts the task's reservation and the owner's sequence, then
// releases the RPC lock. The lock is released by a deferred call, so a panic
// in the counting leaves it free on the way out.
func (c *createCall) reserveLocked() {
	m, request, owner, group, task, rowOwner := c.m, &c.request, c.owner, c.group, c.task, c.rowOwner
	defer m.unlockRPC()
	if task.Reservation {
		usage := m.groupUsage[group]
		usage.count++
		usage.bytes += request.HeapBytes
		m.setGroupUsageLocked(group, usage)
	}
	rowOwner.LastCreateSequence = request.CreateSequence
	m.ownerRows[owner.session] = rowOwner
	m.observeSandboxLocked(owner.sandbox, group)
	m.taskChangedLocked(task)
}

// settleCreateFailure is the one exit of a Create that failed before its
// task was bound: it settles the recorded task (failCreate), as a known
// refusal or, for an infra task when uncertain, as a doubt about it. The
// refusal is recorded once, by the Create's deferred record.
func (c *createCall) settleCreateFailure(err error, uncertain bool) error {
	return c.m.failCreate(c.ctx, c.task, err, uncertain)
}

// resumeLocked runs first wherever the placement takes m.mu again after a
// Host call: a task settled meanwhile ends the Create with that outcome
// (resumeCreateLocked). It returns with m.mu released when settled, held
// otherwise.
func (c *createCall) resumeLocked() (bool, error) {
	settled, outcome := c.m.resumeCreateLocked(c.task)
	if settled {
		c.m.unlockRPC()
	}
	return settled, outcome
}

// placeInfra places an infra task: its sandbox's Front.
func (c *createCall) placeInfra() (hostproto.Generation, error) {
	m, ctx, owner, task, createCtx, generation := c.m, c.ctx, c.owner, c.task, c.createCtx, c.generation
	identity, ensureErr := m.deps.Sandboxes.Ensure(createCtx, owner.sandbox, owner.pod)
	if ensureErr != nil {
		var pending interface {
			OnFrontCompletion(func(FrontIdentity, error))
		}
		if errors.As(ensureErr, &pending) {
			m.lockRPC(ctx)
			task.frontEnsurePending = true
			m.holdPendingInfraFrontLocked(task)
			task.Aborted = true
			m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
			m.taskChangedLocked(task)
			m.closeCreateLocked(task, ensureErr)
			m.unlockRPC()
			pending.OnFrontCompletion(func(identity FrontIdentity, startErr error) {
				m.completeLateInfraStart(task, identity, startErr, ensureErr)
			})
			return hostproto.Generation{}, ensureErr
		}
		m.lockRPC(ctx)
		ownerErr := m.validateRetainedOwnerLocked(createCtx, owner)
		m.unlockRPC()
		cause := ownerErr
		if err := createContextError(createCtx); err != nil {
			cause = err
		}
		if identity.Validate() == nil && cause != nil {
			return hostproto.Generation{}, m.abortLateInfraCreate(ctx, task, identity, cause)
		}
		var ended interface{ FrontStartEnded() }
		return hostproto.Generation{}, c.settleCreateFailure(ensureErr, !errors.As(ensureErr, &ended))
	}
	m.lockRPC(ctx)
	ownerErr := m.validateRetainedOwnerLocked(createCtx, owner)
	if ended := createContextError(createCtx); task.Aborted || ended != nil || ownerErr != nil {
		cause := ownerErr
		if ended != nil {
			cause = ended
		}
		m.unlockRPC()
		return hostproto.Generation{}, m.abortLateInfraCreate(ctx, task, identity, cause)
	}
	c.stage = "commit"
	task.Front = identity
	m.setTaskLifecycleLocked(task, StateCreated, task.Finalized)
	task.UpdatedAt = time.Now().UTC()
	m.taskChangedLocked(task)
	m.finishCreateLocked(task, nil)
	// The Front may have ended after Ensure returned it and before this commit:
	// its end was recorded with no task bound to it.
	m.settleEndedFrontInfraLocked(task.SandboxID)
	m.unlockRPC()
	return generation, nil
}

// completeLateInfraStart runs on the existing Front startup worker when the
// Create caller has already left. Unknown outcomes remain fenced.
func (m *Manager) completeLateInfraStart(task *taskRecord, identity FrontIdentity, startErr, cause error) {
	if identity.Validate() == nil {
		_ = m.abortLateInfraCreate(context.Background(), task, identity, cause)
		return
	}
	var ended interface{ FrontStartEnded() }
	if !errors.As(startErr, &ended) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !task.frontEnsurePending || task.Finalized || m.tasks[task.Key] != task {
		return
	}
	if err := m.finalizeRefusedTaskLocked(task, Exit{Code: 1, Message: cause.Error()}); err != nil {
		m.closeGroupForTaskLocked(task, "cleanup_uncertain")
		return
	}
	task.frontEnsurePending = false
	m.signalTaskLocked(task)
}

// hostMemoryMax is what one Host of this Create's owner may hold in all: the
// configured Host memory for a shared Host, the Pod's own memory limit in whole
// pages for a dedicated one (its Host runs inside the Pod's cgroup, so that is
// where it is killed). Every memory admission of a Create reads it: the heaps
// through hostHeapFits, the Host's RSS through hostRSSThreshold.
func (c *createCall) hostMemoryMax() uint64 {
	if c.owner.dedicated {
		return uint64(c.owner.limits.MemoryBytes)
	}
	return c.m.cfg.HostMemoryMaxBytes
}

// hostHeapFits is the one admission formula of a Host's memory: the heaps
// already reserved on it, one more heap of the given size and the Host's own
// cost must fit in what the Host may hold.
func (c *createCall) hostHeapFits(reservedHeaps, heap uint64) bool {
	max := c.hostMemoryMax()
	return reservedHeaps <= max && max-reservedHeaps >= c.m.cfg.Limits.CommonHostCostBytes+heap
}

// hostRSSThreshold is the Host RSS at and above which no task is admitted: the
// configured threshold, but never so high that one more heap would not fit in
// what the Host may hold (hostMemoryMax). Where the Host may hold less than the
// threshold and a heap, it is what the Host may hold less the heap.
func (c *createCall) hostRSSThreshold(heap uint64) uint64 {
	threshold, max := c.m.cfg.Limits.RSSAdmissionThresholdBytes, c.hostMemoryMax()
	if max < heap {
		return 0
	}
	return min(threshold, max-heap)
}

// dedicatedPod is what the start of this Create's dedicated Host needs of its
// Pod: the cgroup and network namespace the owner resolved at bootstrap and the
// limits its sandbox declared. (Whether the Pod's memory limit can hold the
// Host and a task is the bootstrap's refusal and the memory admission's.)
func (c *createCall) dedicatedPod() (supervisor.DedicatedPod, error) {
	owner := c.owner
	limits := owner.limits
	if owner.pod == nil || limits.MemoryBytes <= 0 || limits.CPUQuota <= 0 || limits.CPUPeriod <= 0 {
		return supervisor.DedicatedPod{}, fmt.Errorf("%w: the Pod's limits are unknown", ErrFailedPrecondition)
	}
	target := *owner.pod
	target.Identity.Handle = append([]byte(nil), owner.pod.Identity.Handle...)
	return supervisor.DedicatedPod{
		Sandbox: owner.sandbox, Task: c.key, Target: target,
		CPUQuotaMicros: uint64(limits.CPUQuota), CPUPeriodMicros: uint64(limits.CPUPeriod), MemoryBytes: uint64(limits.MemoryBytes),
	}, nil
}

// placeApp places an app task: its sandbox's Front and the group's READY
// Host, admitted against the Host's measured RSS and the group's limits. It
// returns with the RPC lock released either way.
func (c *createCall) placeApp() (bool, error) {
	m, ctx, request, owner, group, task, createCtx := c.m, c.ctx, &c.request, c.owner, c.group, c.task, c.createCtx
	// A dedicated Pod's Host is a unit in the Pod's own cgroup, with the Pod's
	// limits; everything after its start is the shared path.
	var dedicatedPod *supervisor.DedicatedPod
	if owner.dedicated {
		pod, err := c.dedicatedPod()
		if err != nil {
			return true, c.settleCreateFailure(err, false)
		}
		dedicatedPod = &pod
	}
	front, resolveErr := m.deps.Sandboxes.Resolve(createCtx, owner.sandbox)
	if resolveErr != nil && canceledBeforeAssignment(createCtx, front != (FrontIdentity{}), resolveErr) {
		// As for ReadyForGroup below: the cancellation alone, no Front.
		m.lockRPC(ctx)
		return true, m.abortUnpreparedCreateLocked(task, createContextError(createCtx))
	}
	if resolveErr != nil {
		return true, c.settleCreateFailure(resolveErr, true)
	}
	// The last point before a Host may be started for the group: a group
	// closed since admission refuses here, with nothing issued.
	m.lockRPC(ctx)
	if closed := c.groupClosedErrLocked(api.StageBeforeHost); closed != nil {
		m.unlockRPC()
		return true, c.settleCreateFailure(closed, false)
	}
	// The heap of this task is all that is known of as the Host starts.
	groupHost := hostpool.GroupHost{
		SingleSandbox: group == task.SandboxID,
		Pod:           dedicatedPod,
		RoomBytes:     hostRooms(dedicatedPod, request.HeapBytes, m.cfg.Limits.CommonHostCostBytes, m.cfg.Fetch.ResponseBodyBytes),
		Fetch:         m.cfg.Fetch,
		Bindings:      m.cfg.HostBindings,
	}
	startup, hostIdentity, backend, hostErr := m.joinHostStartupLocked(createCtx, group, groupHost)
	m.unlockRPC()
	if startup != nil {
		hostIdentity, backend, hostErr = m.awaitHostStartup(createCtx, group, startup)
	}
	if errors.Is(hostErr, errHostStartupAbandoned) {
		return true, c.settleCreateFailure(abandonedStartRefusal(hostErr), false)
	}
	if hostErr != nil && canceledBeforeAssignment(createCtx, hostpool.HasProcessIdentity(hostIdentity), hostErr) {
		// Only this Create's cancellation stopped it: no Host identity came
		// back and no Prepare was issued, so the task is released like any
		// abort before Prepare. A start the pool retained (an uncertain spawn
		// or socket directory) is still a Host doubt; this Create's end looks
		// at the group's entry.
		m.lockRPC(ctx)
		return true, m.abortUnpreparedCreateLocked(task, createContextError(createCtx))
	}
	if hostErr != nil {
		m.lockRPC(ctx)
		// A Host start that left a process or an uncertain spawn is a Host
		// doubt about that incarnation (its spawn, or the note of its socket
		// directory): its end's worker settles it and the pool's retained
		// entry, also when an AbortCreate released this task meanwhile. A
		// certain start failure leaves nothing behind. A record is made only
		// while the group's entry is still this failed start; a result that
		// arrives after its incarnation was released finds the record or
		// nothing, and a record is never made again.
		if hostpool.HasProcessIdentity(hostIdentity) || errors.Is(hostErr, supervisor.ErrUncertainSpawn) {
			entry, hostID, readyBackend, held := m.deps.Hosts.GroupIncarnation(group)
			if held && readyBackend == nil && entry == hostIdentity {
				c.life = m.receiveHostLocked(group, entry, hostID, nil)
			} else {
				c.life = m.hostLifeOfLocked(hostIdentity)
			}
			m.requestHostEndLocked(c.life, hostEndDoubt, "create_failed", group)
		}
		// A failed start is the group's refusal whatever its error says.
		hostErr = hostStartFailed{hostErr}
		if m.taskGoneLocked(task) {
			// An AbortCreate released the unprepared task while the Host
			// started: it gets no Host, and Create ends as an aborted one.
			return true, m.abortUnpreparedCreateLocked(task, nil)
		}
		// The task is not bound to the failed start: no Prepare was issued,
		// so nothing of the task can exist on it, and the Host's end settles
		// the Host alone. The Create ends as a known refusal.
		m.unlockRPC()
		return true, c.settleCreateFailure(hostErr, true)
	}
	m.lockRPC(ctx)
	if received := m.hostLifeOfLocked(hostIdentity); received == nil && !m.hostHeldLocked(hostIdentity) ||
		received != nil && received.state == hostGone {
		// The incarnation ended, and its record is gone or was dropped, while
		// this Create's result was on its way: a record is never made again.
		m.unlockRPC()
		return true, c.settleCreateFailure(errCreateHostExited, false)
	}
	c.life = m.receiveHostLocked(group, hostIdentity, "", backend)
	if done, err := c.resumeLocked(); done {
		// The task was settled meanwhile, but the record is live: it gets
		// its reporter all the same, and this Create's end asks the idle
		// question.
		m.startHostEventPump(c.life)
		return true, err
	}
	m.unlockRPC()
	m.startHostEventPump(c.life)
	if backend == nil || hostIdentity.Role != supervisor.RoleHost {
		return true, c.settleCreateFailure(ErrFailedPrecondition, true)
	}
	workerCount := backend.WorkerCount()
	if workerCount == 0 {
		return true, c.settleCreateFailure(ErrFailedPrecondition, false)
	}
	// The Prepare is built and checked once, out of m.mu. One that cannot be
	// built is never sent, and the Create is refused before binding. It is
	// built before the Host's checks below, so the NoSwap check stays the one
	// just before the RSS sample.
	prepare, err := hostproto.BuildPrepare(task.Key,
		hostproto.PreparePayload{CodeUTF8: request.CodeUTF8, ModuleDigest: c.codeHash, HeapBytes: request.HeapBytes, Env: request.Env,
			Bindings: request.Bindings.Names()}, m.cfg.BindingLimits.NameBytes)
	if err != nil {
		return true, c.settleCreateFailure(api.HostRefusal{Reason: api.HostRefusalNotSent}, false)
	}
	if err := m.checkHostNoSwapAdmission(createCtx, group, hostIdentity, backend); err != nil {
		return true, c.settleCreateFailure(err, false)
	}
	rssBytes, rssErr := m.sampleHostRSSAndLock(createCtx, group, hostIdentity)
	if rssErr != nil {
		return true, c.settleCreateFailure(rssRefusal(rssErr), false)
	}
	if done, err := c.resumeLocked(); done {
		return true, err
	}
	ownerErr := m.validateRetainedOwnerLocked(createCtx, owner)
	if ownerErr == nil {
		ownerErr = createContextError(createCtx)
	}
	if task.Aborted || ownerErr != nil || m.poisoned || task.end.want != endNone {
		// Stopped before binding: an end asked meanwhile settled the open
		// record already (row 2), unless the list could not run.
		var seen error
		switch {
		case ownerErr != nil:
			seen = ownerErr
		case m.poisoned:
			seen = ErrManagerNotReady
		case task.end.want != endNone:
			seen = createFailure(task)
		}
		return true, m.abortUnpreparedCreateLocked(task, seen)
	}
	// The last point before Prepare is issued: the same re-check, under the
	// lock that publishes the Prepare below. Whether a Prepare may go to
	// this Host is the call gate's to answer, at each dispatch.
	if closed := c.groupClosedErrLocked(api.StageBeforePrepare); closed != nil {
		m.unlockRPC()
		return true, c.settleCreateFailure(closed, false)
	}
	// A Front that ended, or is ending, after it was resolved is not bound: the
	// hold that recorded it (endFrontLocked) reached only the tasks bound by
	// then, and this task is refused in its own binding hold.
	if m.endedFronts[owner.sandbox][front] {
		m.unlockRPC()
		return true, c.settleCreateFailure(errFrontLost, false)
	}
	usage := m.hostUsage[hostIdentity.SpawnID]
	groupUsage := m.groupUsage[group]
	var admissionErr error
	switch {
	case rssBytes >= c.hostRSSThreshold(request.HeapBytes):
		admissionErr = errRSSAdmissionThreshold()
	case groupUsage.count > m.cfg.Limits.MaxTasksPerHost || usage.count >= m.cfg.Limits.MaxTasksPerHost:
		admissionErr = errMaxTasksPerHost()
	case !c.hostHeapFits(groupUsage.bytes, 0) || !c.hostHeapFits(usage.bytes, request.HeapBytes):
		admissionErr = errMemoryBudget()
	}
	if admissionErr != nil {
		m.unlockRPC()
		return true, c.settleCreateFailure(admissionErr, false)
	}
	// A Host whose end began admits no Prepare: the task is not bound to it,
	// and is refused as its gate would refuse the Prepare.
	if life := m.hostLifeOfLocked(hostIdentity); life == nil || life.state != hostLive {
		m.unlockRPC()
		return true, c.settleCreateFailure(api.HostRefusal{Reason: api.HostRefusalEnding}, false)
	}
	task.Front = front
	task.Host = hostIdentity
	task.backend = backend
	task.HostWorkerCount = workerCount
	usage.count++
	usage.bytes += request.HeapBytes
	m.hostUsage[hostIdentity.SpawnID] = usage
	task.UpdatedAt = time.Now().UTC()
	m.taskChangedLocked(task)
	// Bound: the record is preparing, and its list writes the Prepare (row
	// 3), in this hold when the Host's gate is open.
	task.PrepareIssued = true
	task.settle = settlePreparing
	task.end.prepare = prepare
	m.taskChangedLocked(task)
	m.runTaskListLocked(task)
	m.unlockRPC()
	c.hostIdentity, c.backend = hostIdentity, backend
	return false, nil
}

// awaitRecord waits on the task's record, and decides the Create's outcome
// in its own hold (decideLocked), the only one that closes it. It wakes on
// the record's signal (also given on poison) and on its context, which ends
// with its caller, its owner's lease, an AbortCreate and the Manager's
// close. It returns with the RPC lock held on success only.
func (c *createCall) awaitRecord() error {
	m, task := c.m, c.task
	c.stage = "prepare"
	timer, deadline := createDeadlineTimer(c.createCtx)
	if timer != nil {
		defer timer.Stop()
	}
	m.lockRPC(c.ctx)
	for {
		if decided, err := c.decideLocked(); decided {
			if err != nil {
				m.unlockRPC()
			}
			return err
		}
		changed := task.changed
		m.unlockRPC()
		select {
		case <-changed:
		case <-c.createCtx.Done():
		case <-createCallerDone(c.createCtx):
		case <-deadline:
		case <-m.lifecycleContext().Done():
		}
		m.lockRPC(c.ctx)
	}
}

// decideLocked is the Create's one decision, in one hold of m.mu. CREATED is
// published only when the record is prepared, no end is wanted, the Host's
// gate is open (hostGateOpenLocked: its end not begun, its exit not proven,
// its transport not failed, which raises its doubt when found), the Create's
// context is alive, its retained owner is still valid, and the Manager is
// neither poisoned nor closing. While the record is preparing and all else
// holds, the Create waits. Any other outcome fails it (failAppCreateLocked).
func (c *createCall) decideLocked() (bool, error) {
	m, task, end := c.m, c.task, &c.task.end
	if task.createClosed {
		return true, task.createErr
	}
	ownerErr := m.validateRetainedOwnerLocked(c.createCtx, c.owner)
	if ownerErr == nil {
		ownerErr = createContextError(c.createCtx)
	}
	closing := m.lifecycleContext().Err() != nil
	alive := ownerErr == nil && !m.poisoned && !closing && !task.Aborted && end.want == endNone &&
		m.tasks[task.Key] == task && !task.Finalized
	switch {
	case alive && task.settle == settlePrepared && m.hostGateOpenLocked(task, "create_failed", task.backend):
		m.setTaskLifecycleLocked(task, StateCreated, task.Finalized)
		task.UpdatedAt = time.Now().UTC()
		m.taskChangedLocked(task)
		m.closeCreateLocked(task, nil)
		return true, nil
	case alive && task.settle == settlePreparing:
		return false, nil
	}
	var seen error
	switch {
	case ownerErr != nil:
		seen = ownerErr
	case m.poisoned || closing:
		seen = ErrManagerNotReady
	case end.want != endNone:
		seen = createFailure(task)
	case task.settle == settlePrepared:
		seen = errCreateHostExited
	}
	return true, m.failAppCreateLocked(task, seen, false)
}

// rssRefusal makes a Create refused for want of a usable RSS sample a typed
// refusal for its caller: the refusal is retryable, and the API answers
// UNAVAILABLE rss_unavailable, which is not a threshold reached (that is
// RESOURCE_EXHAUSTED rss_threshold). A Host found gone is host_exited. A
// group closed meanwhile (groupClosedRefusal) and the caller's own end stay
// what they are. The sample's own error stays wrapped for the Manager's diag
// and is never part of the answer.
func rssRefusal(err error) error {
	var closed groupClosedRefusal
	switch {
	case err == nil, errors.As(err, &closed):
		return err
	case errors.Is(err, hostpool.ErrHostProcessGone):
		return api.NewRefusal(api.ReasonHostExited, "", err)
	case errors.Is(err, hostpool.ErrRSSUnavailable), errors.Is(err, hostpool.ErrRSSLate):
		return api.NewRefusal(api.ReasonRSSUnavailable, "", err)
	}
	return err
}

// abandonedStartRefusal is the refusal of a Create whose group's Host start
// was abandoned, by the cause the abandonment recorded: a closure is
// group_closed, with the blocker the group has in the hold that wakes this
// Create (hostStartupAbandonedLocked); the Manager's shutdown is not ready;
// any other abandonment (the start's waiters all left) proves neither, and is
// host_start_abandoned.
func abandonedStartRefusal(err error) error {
	var abandoned hostStartupAbandoned
	switch {
	case !errors.As(err, &abandoned) || abandoned.cause == abandonUnproven:
		return api.NewRefusal(api.ReasonHostStartAbandoned, api.StageBeforeHost, err)
	case abandoned.cause == abandonShutdown:
		return fmt.Errorf("%w: the Manager is stopping", ErrManagerNotReady)
	}
	return groupClosedRefusal{stage: api.StageBeforeHost, blocker: abandoned.blocker}
}
