package manager

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/runv8/runv8/internal/rolerun"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/criruntime"
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/launchsvc"
	"github.com/runv8/runv8/internal/podcgroup"
	"github.com/runv8/runv8/internal/supervisor"
)

const (
	managerCurrentKind   = "manager-current"
	managerOwnerKind     = "manager-owner"
	managerTaskKind      = "manager-task"
	managerTombstoneKind = "manager-tombstone"
)

var (
	ErrInvalidConfig = api.ErrInvalidConfig
	ErrTaskFinalized = api.ErrTaskFinalized
)

type frontAbortDisposition string

const (
	frontAbortPending  frontAbortDisposition = "pending"
	frontAbortShared   frontAbortDisposition = "shared"
	frontAbortReleased frontAbortDisposition = "released"
)

type ownerContextKey struct{}

type ownerCapability struct {
	createDeadline time.Time // Protected by Manager.mu; zero for legacy owners.
	manager        *Manager
	session        string
	bootID         string
	sandbox        string
	process        rolerun.Identity
	lease          OwnerLease
	heldAll        func([]api.TaskKey) bool // TaskServiceIdentity.HeldAll; may be nil
	pod            *podcgroup.Target
	dedicated      bool
	// limits are the Pod's declared limits (its sandbox's annotations), a
	// dedicated Pod's memory limit cut down to whole pages
	// (dedicatedPodLimits); a dedicated Host runs with exactly these.
	limits  bundle.PodLimits
	netns   *os.File
	expired bool
	watcher ownerWatcher
}

type ownerSequence struct {
	session  string
	sequence uint64
}

type invokeCorrelationState string

const (
	invokeCorrelationIssued  invokeCorrelationState = "issued"
	invokeCorrelationUnknown invokeCorrelationState = "outcome_unknown"
	maxInvokeCorrelations                           = 65
)

type invokeCorrelation struct {
	Sequence uint64                 `json:"sequence"`
	State    invokeCorrelationState `json:"state"`
}

type hostUsage struct {
	count uint16
	bytes uint64
}

type taskRecord struct {
	Key                   hostproto.TaskKey
	SandboxID             string
	SandboxIncarnation    uint64
	BundleDir             string
	BundleIdentity        *api.BundleIdentity
	AnnotationFamily      string
	Kind                  TaskKind
	BundleDigest          string
	CodeHash              string
	Fingerprint           string
	Group                 string
	HeapBytes             uint64
	Stdout                string
	Stderr                string
	Terminal              bool
	State                 State
	Front                 FrontIdentity
	Host                  supervisor.ProcessIdentity
	WorkerID              uint16
	WorkerAssigned        bool
	DestroyAck            *hostproto.DestroyAck
	Exit                  *Exit
	PrepareIssued         bool
	PrepareReleased       bool
	InitializeIssued      bool
	InitializeCompleted   bool
	StopSignal            uint32
	StopTermRequested     bool
	HostWorkerCount       uint16
	Aborted               bool
	Finalized             bool
	FrontReleased         bool
	FrontAbortDisposition frontAbortDisposition
	InvokeHighWater       uint64
	LastInvokeID          string
	InvokeStatus          string
	InvokeCorrelations    []invokeCorrelation
	Reservation           bool
	CreatedAt             time.Time
	UpdatedAt             time.Time

	backend hostpool.Backend
	// fetches: the Host said the module may use fetch().
	fetches bool
	// bindings are the volumes the module reads through env, nil when it has
	// none; never changed once recorded.
	bindings *bundle.Bindings
	// frontGranted: a Pod's word has named the task (front_publish.go); in
	// memory only.
	frontGranted bool
	changed      chan struct{}
	// untold: an AbortCreate came for the task, so the container runtime is
	// told nothing of its exit (tellExitLocked).
	untold bool
	// invokesInHost counts this task's Invokes from their write to the hold
	// of their applier (in memory only): the record's invokes. A receipt is
	// committed only at zero (task_settle.go).
	invokesInHost int
	// diagPhases, diagInvokeSeq, diagInvokeStatus and diagExit are the
	// phases already logged, in memory only: 10 bytes per task.
	diagPhases         uint16
	diagInvokeSeq      uint64
	diagInvokeStatus   string
	diagExit           bool
	createDone         chan struct{}
	createErr          error
	createClosed       bool
	frontEnsurePending bool
	createCancel       context.CancelFunc
	// createCtx and createLease are the open Create's context and its
	// owner's lease, read by its failure (failAppCreateLocked) to choose the
	// cause of the end it asks; both are dropped when the Create closes.
	createCtx   context.Context
	createLease OwnerLease
	// startClosed and startErr are a task's Start decided: published
	// (startPublished) or, for an app task, failed (start_task.go). An infra
	// task's Start, once admitted, only publishes.
	startClosed bool
	startErr    error
	// settle, end, finalizeWanted and finalizeErr are an app task's record
	// of its settlement (task_settle.go), in memory only.
	settle         taskSettle
	end            taskEnd
	finalizeWanted string
	finalizeErr    error
	// waitsReported: the request/wait pairs a refusal recorded (task.end_waiting)
	waitsReported map[string]bool
	// finalizeWatched: the deletion worker waits for the finalization, and what
	// it waits for is being recorded (watchFinalizationLocked).
	finalizeWatched bool
}

type taskRow struct {
	SchemaVersion         uint32                     `json:"schema_version"`
	Key                   hostproto.TaskKey          `json:"key"`
	SandboxID             string                     `json:"sandbox_id"`
	SandboxIncarnation    uint64                     `json:"sandbox_incarnation,omitempty"`
	BundleDir             string                     `json:"bundle_dir,omitempty"`
	BundleIdentity        *api.BundleIdentity        `json:"bundle_identity,omitempty"`
	AnnotationFamily      string                     `json:"annotation_family,omitempty"`
	TaskKind              TaskKind                   `json:"task_kind"`
	BundleDigest          string                     `json:"bundle_digest"`
	CodeHash              string                     `json:"code_hash"`
	Fingerprint           string                     `json:"fingerprint"`
	SharingGroup          string                     `json:"sharing_group"`
	HeapBytes             uint64                     `json:"heap_bytes"`
	Stdout                string                     `json:"stdout,omitempty"`
	Stderr                string                     `json:"stderr,omitempty"`
	Terminal              bool                       `json:"terminal"`
	State                 State                      `json:"state"`
	Front                 FrontIdentity              `json:"front,omitempty"`
	Host                  supervisor.ProcessIdentity `json:"host,omitempty"`
	WorkerID              uint16                     `json:"worker_id,omitempty"`
	WorkerAssigned        bool                       `json:"worker_assigned,omitempty"`
	DestroyAck            *hostproto.DestroyAck      `json:"destroy_ack,omitempty"`
	Exit                  *Exit                      `json:"exit,omitempty"`
	PrepareIssued         bool                       `json:"prepare_issued"`
	PrepareReleased       bool                       `json:"prepare_released"`
	InitializeIssued      bool                       `json:"initialize_issued,omitempty"`
	InitializeCompleted   bool                       `json:"initialize_completed,omitempty"`
	StopSignal            uint32                     `json:"stop_signal,omitempty"`
	StopTermRequested     bool                       `json:"stop_term_requested,omitempty"`
	HostWorkerCount       uint16                     `json:"host_worker_count,omitempty"`
	Aborted               bool                       `json:"aborted"`
	Finalized             bool                       `json:"finalized"`
	FrontReleased         bool                       `json:"front_released"`
	FrontAbortDisposition frontAbortDisposition      `json:"front_abort_disposition,omitempty"`
	InvokeHighWater       uint64                     `json:"invoke_high_water"`
	LastInvokeID          string                     `json:"last_invoke_id,omitempty"`
	InvokeStatus          string                     `json:"invoke_status,omitempty"`
	InvokeCorrelations    []invokeCorrelation        `json:"invoke_correlations,omitempty"`
	Reservation           bool                       `json:"reservation"`
	CreatedAt             time.Time                  `json:"created_at"`
	UpdatedAt             time.Time                  `json:"updated_at"`
}

type ownerRow struct {
	SchemaVersion      uint32 `json:"schema_version"`
	Session            string `json:"session"`
	BootID             string `json:"boot_id"`
	SandboxID          string `json:"sandbox_id"`
	PeerUID            uint32 `json:"peer_uid"`
	PeerPID            int    `json:"peer_pid"`
	PeerStartTimeTicks uint64 `json:"peer_start_time_ticks"`
	LastCreateSequence uint64 `json:"last_create_sequence"`
	FinalizedHighWater uint64 `json:"finalized_create_high_water"`
	Expired            bool   `json:"expired"`
	// Group is the sandbox's Host group when group_by computed it from the
	// sandbox config. Nothing reads it back; the dump shows it.
	Group string `json:"group,omitempty"`
}

// currentRow is the dump's shape of the Manager's boot and readiness
// (m.bootID, m.ready); RecoveryComplete always equals Ready.
type currentRow struct {
	SchemaVersion    uint32 `json:"schema_version"`
	BootID           string `json:"boot_id"`
	Ready            bool   `json:"ready"`
	RecoveryComplete bool   `json:"recovery_complete"`
}

type tombstoneRow struct {
	SandboxIncarnation uint64              `json:"sandbox_incarnation,omitempty"`
	BundleDir          string              `json:"bundle_dir,omitempty"`
	BundleIdentity     *api.BundleIdentity `json:"bundle_identity,omitempty"`
	AnnotationFamily   string              `json:"annotation_family,omitempty"`
	Exit               *Exit               `json:"exit,omitempty"`
	SandboxPID         int                 `json:"sandbox_pid,omitempty"`
	SchemaVersion      uint32              `json:"schema_version"`
	SandboxID          string              `json:"sandbox_id"`
	TaskID             string              `json:"task_id"`
	Key                hostproto.TaskKey   `json:"key"`
	TaskKind           TaskKind            `json:"task_kind"`
	// DestroyAck is the app's committed acknowledgment.
	DestroyAck            *hostproto.DestroyAck `json:"destroy_ack,omitempty"`
	FrontAbortDisposition frontAbortDisposition `json:"front_abort_disposition,omitempty"`
	Finalized             bool                  `json:"finalized"`
	FinalizedAt           time.Time             `json:"finalized_at"`
}

type sandboxTransition struct {
	token chan struct{}
	refs  int
}

type Manager struct {
	// dynamicGroups maps a sandbox ID to the group Decide computed for it.
	dynamicGroups sync.Map
	// imageSandboxes holds the sandboxes whose apps are grouped by module.
	imageSandboxes sync.Map
	nodeLimits     nodeLimitsReading

	socketFiles            fsguard.Operations
	mu                     managerMutex
	front                  frontPublication
	frontResponses         frontResponseBudget
	rssMu                  sync.Mutex
	rssClosing             bool
	rssWG                  sync.WaitGroup
	workerMu               sync.Mutex
	workerGateClosed       bool
	workerWG               sync.WaitGroup
	lifecycleCtx           context.Context
	lifecycleCancel        context.CancelFunc
	sandboxHighWater       uint64
	sandboxRetirements     map[string]sandboxRetirement
	retirementIPC          retirementServer
	finalRetirementRunning map[string]bool
	sandboxLifetimes       map[string]*sandboxLifetime
	deleteRequests         map[hostproto.TaskKey]deleteRequestRow
	taskServiceContacts    map[taskServiceContactKey]*taskServiceContact
	cfg                    Config
	deps                   Dependencies
	exits                  criruntime.ExitNotices
	bootID                 string
	ready                  bool
	poisoned               bool
	groupClosed            map[string]bool     // known admission groups, including open ones
	observedSandboxes      map[string]struct{} // sandboxes known to admission
	// unstoredWarned is when warnAnswerUnstored last left a record.
	unstoredWarned atomic.Pointer[time.Time]
	// diagFenced holds the first reason for each group fence.
	diagFenced map[string]string
	// groupDoubts holds, for each closed group, what the reasons that closed
	// it left in doubt (diag.go, groupDoubt); it is cleared when the group
	// reopens.
	groupDoubts map[string]*groupDoubt
	// groupBlockedLogged: when group.blocked was last written per group.
	groupBlockedLogged map[string]time.Time
	// diagRPC holds the keys of the RPC whose goroutine holds m.mu (lockRPC);
	// nil otherwise. Read and written under m.mu only, and
	// cleared before the RPC releases the mutex (unlockRPC).
	diagRPC *rpcDiag
	// deleteDecisionSeq orders only settled DeleteDead refusal/final-prune
	// observations. It is transient, protected by mu, and never authorizes work.
	deleteDecisionSeq uint64
	// fencingSandboxes holds sandboxes whose owner task service was lost while they
	// still had tasks without terminal evidence. Their sharing group admits
	// no new Create until the task-service-loss fence verifies that evidence; it is
	// cleared by that fence, while groupClosed is cleared by the reopen rule.
	fencingSandboxes       map[string]bool
	taskServiceRetirements map[string]*taskServiceRetirementState
	owners                 map[string]*ownerCapability
	ownerRows              map[string]*ownerRow
	tasks                  map[hostproto.TaskKey]*taskRecord
	// sandboxTasks holds the records of tasks by their sandbox, so that a
	// request finds its Pod's app without reading every task of the node.
	// retainTaskLocked and removeTaskLocked, the only writers of tasks, write
	// it with it; a record's SandboxID never changes.
	sandboxTasks        map[string]map[hostproto.TaskKey]*taskRecord
	byOwnerSequence     map[ownerSequence]*taskRecord
	latestBySandboxTask map[string]*taskRecord // unfinalized rows by sandbox and task ID
	// sandboxGroups holds each sandbox's Host groups of app tasks (group_by
	// image gives one per module) beside its own group (groupOf): its
	// retirement finds the pool entries after the task rows are gone, and the
	// Task service fences judge the group a Create names
	// (sandboxInGroupLocked). Dropped with the sandbox.
	sandboxGroups      map[string]map[string]struct{}
	tombstones         map[hostproto.TaskKey]tombstoneRow
	groupUsage         map[string]hostUsage
	hostUsage          map[string]hostUsage
	hostRSS            map[string]hostpool.RSSSample
	rssObservers       map[string]supervisor.ProcessIdentity
	taskServices       map[string]rolerun.Identity
	sandboxTransitions map[string]*sandboxTransition
	pendingInfraFront  map[string]*taskRecord
	// staleTaskEvents counts the events that came for an app task already
	// settled (task_settle.go): dropped, as the record says nothing waits
	// for them.
	staleTaskEvents uint64
	// groupCreates counts the Create bodies of a group that passed admission
	// and have not returned; hostLives holds one record per Host incarnation
	// from the Create that receives it until nothing names it (host_end.go).
	// Both under mu. hostExit is the lock of the Host ends, taken before mu.
	groupCreates map[string]int
	hostStartups map[string]*groupHostStartup
	hostLives    map[string]*hostLife
	// hostExits holds each exited Host's exit summary by SpawnID: the task
	// keys it owned and whether every one of them is settled. Written under
	// hostExit and mu, read under mu.
	hostExits map[string]hostExitRow
	// taskServiceSockets holds each sandbox's published TaskService socket and
	// taskServiceDirectories its TaskService directory note, by sandbox ID. Under mu.
	taskServiceSockets      map[string]TaskServiceSocketRecord
	taskServiceDirectories  map[string]taskServiceDirectoryRow
	hostExit                hostRetireLock
	taskServiceLossAttempts map[string]*sandboxLossAttempt
	// endedFronts holds, by sandbox ID, every Front of the sandbox whose run
	// is about to return (OnFrontEnding) or was reported to have ended
	// (OnFrontFailure). One is never taken out or replaced, so that a Create
	// that resolved it before is refused in its binding hold, whatever order the
	// ends were reported in, and no request of its Pod goes to a task bound to it
	// (frontTaskLocked). A later Front of the sandbox is another identity. The
	// set goes in the retirement's last step, after the reports of the Fronts'
	// ends have been drained (forgetRetirementFronts), so none adds to it again.
	// Under mu.
	endedFronts map[string]map[FrontIdentity]bool
}

func NewManagerWithStartupContext(parent context.Context, config Config, dependencies Dependencies) (*Manager, error) {
	if parent == nil {
		return nil, ErrInvalidConfig
	}
	// Keep the historical inline API's absent controller absent when a caller
	// assigns a nil concrete pointer to the capability interface.
	if controller, ok := dependencies.PodCgroups.(*podcgroup.Controller); ok && controller == nil {
		dependencies.PodCgroups = nil
	}
	startupTimeout := config.StartupTimeout
	if startupTimeout == 0 {
		startupTimeout = supervisor.MaxStartupTimeout
	}
	if startupTimeout <= 0 || startupTimeout > supervisor.MaxStartupTimeout {
		return nil, ErrInvalidConfig
	}
	startupCtx, startupCancel := context.WithTimeout(parent, startupTimeout)
	defer startupCancel()
	checkStartup := func(stage string) error {
		if err := stopContextError(startupCtx); err != nil {
			return fmt.Errorf("manager startup budget %s: %w", stage, err)
		}
		return nil
	}
	if dependencies.Hosts == nil || dependencies.Sandboxes == nil || dependencies.Supervisor == nil {
		return nil, ErrInvalidConfig
	}
	// A dedicated Pod is never placed behind a Gateway: a Manager that serves
	// Gateway assignments takes the shared handler alone.
	if dependencies.GatewayAssignments != nil && config.Handlers != HandlersShared {
		return nil, ErrInvalidConfig
	}
	// The Host memory and the budget's values are the command's; none has a
	// default here.
	if err := CheckHostMemory(config.HostMemoryMaxBytes, config.Limits); err != nil {
		return nil, err
	}
	if err := config.Times.Check(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	if config.ManagerResponseBytes == 0 {
		config.ManagerResponseBytes = DefaultManagerResponseBytes
	}
	if config.ManagerResponseBytes < MinManagerResponseBytes {
		return nil, fmt.Errorf("%w: http.manager_response_bytes must be at least %d", ErrInvalidConfig, MinManagerResponseBytes)
	}
	if config.DeadDeleteTimeout == 0 {
		config.DeadDeleteTimeout = maxDeadDeleteTimeout
	}
	if config.DeadDeleteTimeout < 0 || config.DeadDeleteTimeout > maxDeadDeleteTimeout {
		return nil, ErrInvalidConfig
	}
	if config.AbandonedSandboxAfter == 0 {
		config.AbandonedSandboxAfter = defaultAbandonedSandboxAfter
	}
	if config.AbandonedSandboxAfter < 0 {
		return nil, ErrInvalidConfig
	}
	if config.RuntimeDir == "" {
		config.RuntimeDir = "/run/runv8"
	}
	if config.TaskServiceRuntimeDir == "" {
		config.TaskServiceRuntimeDir = config.RuntimeDir
	}
	if !filepath.IsAbs(config.TaskServiceRuntimeDir) || filepath.Clean(config.TaskServiceRuntimeDir) != config.TaskServiceRuntimeDir {
		return nil, ErrInvalidConfig
	}
	if config.ManagerSocket == "" {
		config.ManagerSocket = filepath.Join(config.RuntimeDir, "manager.sock")
	}
	if config.BootID == "" {
		bootID, err := fsguard.RandomID()
		if err != nil {
			return nil, fmt.Errorf("create manager boot ID: %w", err)
		}
		config.BootID = bootID
	} else if !fsguard.ValidID(config.BootID) {
		return nil, ErrInvalidConfig
	}
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	m := &Manager{
		lifecycleCtx:           lifecycleCtx,
		lifecycleCancel:        lifecycleCancel,
		cfg:                    config,
		deps:                   dependencies,
		exits:                  config.ExitNotices,
		bootID:                 config.BootID,
		sandboxLifetimes:       make(map[string]*sandboxLifetime),
		deleteRequests:         make(map[hostproto.TaskKey]deleteRequestRow),
		taskServiceContacts:    make(map[taskServiceContactKey]*taskServiceContact),
		groupClosed:            make(map[string]bool),
		sandboxRetirements:     make(map[string]sandboxRetirement),
		diagFenced:             make(map[string]string),
		fencingSandboxes:       make(map[string]bool),
		taskServiceRetirements: make(map[string]*taskServiceRetirementState),
		owners:                 make(map[string]*ownerCapability),
		ownerRows:              make(map[string]*ownerRow),
		tasks:                  make(map[hostproto.TaskKey]*taskRecord),
		byOwnerSequence:        make(map[ownerSequence]*taskRecord),
		latestBySandboxTask:    make(map[string]*taskRecord),
		sandboxGroups:          make(map[string]map[string]struct{}),
		tombstones:             make(map[hostproto.TaskKey]tombstoneRow),
		groupUsage:             make(map[string]hostUsage),
		hostUsage:              make(map[string]hostUsage),
		hostRSS:                make(map[string]hostpool.RSSSample),
		rssObservers:           make(map[string]supervisor.ProcessIdentity),
		taskServices:           make(map[string]rolerun.Identity),
		sandboxTransitions:     make(map[string]*sandboxTransition),
		frontResponses: frontResponseBudget{
			limit:     config.ManagerResponseBytes,
			bySandbox: make(map[string]int64),
		},
	}
	if m.exits == nil {
		m.exits = criruntime.NoExitNotices{}
	}
	if dependencies.Egress != nil {
		m.mu.publish = m.publishFrontLocked
	}
	startupSucceeded := false
	defer func() {
		if !startupSucceeded {
			lifecycleCancel()
		}
	}()
	if err := checkStartup("before sandbox observation"); err != nil {
		return nil, err
	}
	if err := dependencies.Supervisor.RejectUnknownPopulated(startupCtx); err != nil {
		return nil, fmt.Errorf("check supervisor cgroups: %w", err)
	}
	if err := checkStartup("after supervisor check"); err != nil {
		return nil, err
	}
	if err := dependencies.Sandboxes.SetHandlers(m.OnFrontFailure, m.OnFrontEnding); err != nil {
		return nil, fmt.Errorf("register front handlers: %w", err)
	}
	if err := dependencies.Sandboxes.SetInvoke(m.DirectFrontInvoke); err != nil {
		return nil, fmt.Errorf("register front invoke: %w", err)
	}
	if err := checkStartup("after failure-handler registration"); err != nil {
		return nil, err
	}
	m.ready = true
	if err := checkStartup("before returning manager"); err != nil {
		m.ready = false
		return nil, err
	}
	startupSucceeded = true
	m.startSandboxRetention()
	if ticket, ok := m.reserveManagerWorker(); ok {
		ticket.start(func() { m.exits.Run(m.lifecycleContext(), m.warnExitNotice) })
	}
	return m, nil
}

// Close stops accepting new manager operations and joins lifecycle-owned workers.
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.BeginClose()
	m.mu.Lock()
	m.ready = false
	m.mu.Unlock()
	m.joinManagerWorkers()
	m.stopRSSObservers()
	m.mu.Lock()
	for _, owner := range m.owners {
		if owner.netns != nil {
			_ = owner.netns.Close()
			owner.netns = nil
		}
	}
	m.mu.Unlock()
	return nil
}

func (m *Manager) registerOwner(ctx context.Context, sandboxID string, taskServiceIdentity TaskServiceIdentity, pod *podcgroup.Target, group string, byImage, dedicated bool, limits bundle.PodLimits, netns *os.File, netnsID podNamespaceIdentity) (Owner, error) {
	if m.deps.PodCgroups != nil && pod == nil {
		return Owner{}, ErrInvalidOwner
	}
	if ctx == nil || !fsguard.ValidID(sandboxID) || taskServiceIdentity.Lease == nil || taskServiceIdentity.Peer.PID <= 0 || taskServiceIdentity.Peer.StartTimeTicks == 0 {
		return Owner{}, ErrInvalidOwner
	}
	if !fsguard.ValidID(group) {
		return Owner{}, ErrInvalidOwner
	}
	if err := verifyPeer(taskServiceIdentity.Peer); err != nil {
		return Owner{}, fmt.Errorf("verify owner peer: %w", err)
	}
	if taskServiceIdentity.Process.Role != "" {
		// The TaskService registers during its own start, as the run the
		// runner is running for this sandbox.
		if err := taskServiceIdentity.Process.Validate(); err != nil || taskServiceIdentity.Process.Role != rolerun.RoleTaskService || taskServiceIdentity.Process.SubjectID != sandboxID ||
			taskServiceIdentity.Process.ManagerBootID != m.bootID || m.deps.Runs.Live(taskServiceIdentity.Process) != nil {
			return Owner{}, ErrInvalidOwner
		}
	}
	if leaseDone(taskServiceIdentity.Lease) {
		return Owner{}, ErrOwnerLeaseExpired
	}
	session, err := fsguard.RandomID()
	if err != nil {
		return Owner{}, err
	}
	if pod != nil {
		copy := *pod
		copy.Identity.Handle = append([]byte(nil), pod.Identity.Handle...)
		pod = &copy
	}
	var ownerNetNS *os.File
	if dedicated {
		if pod == nil {
			return Owner{}, ErrInvalidOwner
		}
		ownerNetNS, err = duplicatePodNetworkNamespace(netns)
		if err != nil {
			return Owner{}, err
		}
		// The Front opens the bundle's own path and checks it against the
		// namespace this owner keeps open: it is never told a descriptor number.
		pod.NetworkNSDevice, pod.NetworkNSInode = netnsID.device, netnsID.inode
	}
	registered := false
	defer func() {
		if !registered && ownerNetNS != nil {
			_ = ownerNetNS.Close()
		}
	}()
	capability := &ownerCapability{manager: m, session: session, bootID: m.bootID, sandbox: sandboxID, process: taskServiceIdentity.Process, lease: taskServiceIdentity.Lease, heldAll: taskServiceIdentity.HeldAll, pod: pod, dedicated: dedicated, limits: limits, netns: ownerNetNS}
	row := &ownerRow{
		SchemaVersion: diag.RecordSchema, Session: session, BootID: m.bootID, SandboxID: sandboxID,
		PeerUID: taskServiceIdentity.Peer.UID, PeerPID: taskServiceIdentity.Peer.PID, PeerStartTimeTicks: taskServiceIdentity.Peer.StartTimeTicks,
	}
	worker, ok := m.reserveManagerWorker()
	if !ok {
		return Owner{}, ErrManagerNotReady
	}
	defer worker.release()
	m.mu.Lock()
	if !m.ready || m.poisoned {
		m.mu.Unlock()
		return Owner{}, ErrManagerNotReady
	}
	if lifetime := m.sandboxLifetimes[sandboxID]; m.sandboxRetirements[sandboxID].SandboxID != "" || lifetime != nil && (lifetime.row.Retiring || lifetime.row.OwnerSession != "") {
		m.mu.Unlock()
		return Owner{}, ErrUnknownTask
	}
	if existing := m.activeOwnerLocked(sandboxID); existing != nil {
		m.mu.Unlock()
		return Owner{}, ErrAlreadyExists
	}
	if assigned := m.assignedGroup(sandboxID); assigned != "" && assigned != group {
		m.mu.Unlock()
		return Owner{}, supervisor.ErrIdentityMismatch
	}
	if group != sandboxID {
		m.assignGroup(sandboxID, group)
		row.Group = group
	}
	if byImage {
		m.noteByImage(sandboxID)
	}
	capability.watcher = newOwnerWatcher(m.lifecycleContext())
	m.owners[session] = capability
	m.ownerRows[session] = row
	m.taskServices[sandboxID] = taskServiceIdentity.Process
	m.observeSandboxLocked(sandboxID, group)
	registered = true
	m.mu.Unlock()
	worker.start(func() { m.watchOwnerLease(capability) })
	return Owner{Session: session, BootID: m.bootID, SandboxID: sandboxID, cap: capability}, nil
}

func (m *Manager) acquireSandboxTransition(ctx context.Context, sandbox string) (func(), error) {
	if ctx == nil || !fsguard.ValidID(sandbox) {
		return nil, ErrFailedPrecondition
	}
	m.mu.Lock()
	transition := m.sandboxTransitions[sandbox]
	if transition == nil {
		transition = &sandboxTransition{token: make(chan struct{}, 1)}
		transition.token <- struct{}{}
		if m.sandboxTransitions == nil {
			m.sandboxTransitions = make(map[string]*sandboxTransition)
		}
		m.sandboxTransitions[sandbox] = transition
	}
	transition.refs++
	m.mu.Unlock()
	releaseReference := func() {
		m.mu.Lock()
		transition.refs--
		if transition.refs == 0 && m.sandboxTransitions[sandbox] == transition {
			delete(m.sandboxTransitions, sandbox)
		}
		m.mu.Unlock()
	}
	select {
	case <-ctx.Done():
		releaseReference()
		return nil, ctx.Err()
	case <-transition.token:
		return func() {
			transition.token <- struct{}{}
			releaseReference()
		}, nil
	}
}

func (m *Manager) contextWithOwnerLease(parent context.Context, owner *ownerCapability) (context.Context, context.CancelFunc, *managerWorkerTicket, error) {
	ctx, cancel := context.WithCancel(parent)
	if owner == nil || owner.lease == nil {
		cancel()
		return ctx, cancel, nil, nil
	}
	ticket, ok := m.reserveManagerWorker()
	if !ok {
		cancel()
		return ctx, cancel, nil, ErrManagerNotReady
	}
	if !ticket.start(func() {
		select {
		case <-owner.lease.Done():
			cancel()
		case <-ctx.Done():
		case <-m.lifecycleCtx.Done():
			cancel()
		}
	}) {
		ticket.release()
		cancel()
		return ctx, cancel, nil, ErrManagerNotReady
	}
	return ctx, cancel, ticket, nil
}

func (m *Manager) validateRetainedOwnerLocked(ctx context.Context, retained *ownerCapability) error {
	if ctx == nil || retained == nil {
		return ErrInvalidOwner
	}
	current, err := m.authorizeLocked(ctx)
	if err != nil {
		return err
	}
	if current != retained {
		return ErrInvalidOwner
	}
	return ctx.Err()
}

// Create creates a task. A created task has its sandbox's Front, so its PID is
// this process's, as State shows it (taskPID).
func (m *Manager) Create(ctx context.Context, request CreateRequest) (api.Created, error) {
	generation, err := m.createTask(ctx, request)
	if err != nil {
		return api.Created{}, err
	}
	return api.Created{Generation: apiGeneration(generation), TaskPID: os.Getpid()}, nil
}

func (m *Manager) Start(ctx context.Context, key hostproto.TaskKey) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	m.lockRPC(ctx)
	task, _, err := m.authorizeKeyLocked(ctx, key)
	if err != nil {
		m.logAuthRefused(ctx, "Start", err)
		m.unlockRPC()
		return err
	}
	if task.Kind == TaskApp {
		return m.startApp(ctx, task)
	}
	if task.State == StateRunning {
		m.unlockRPC()
		return nil
	}
	if task.State != StateCreated {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	m.setTaskLifecycleLocked(task, StateRunning, task.Finalized)
	task.UpdatedAt = time.Now().UTC()
	m.taskChangedLocked(task)
	// The publication is what tells a started infra task that is being
	// stopped from an unstarted one (infraDeletable).
	m.closeStartLocked(task, nil)
	m.unlockRPC()
	return nil
}

// FrontInvoke runs one call of handle for a Pod's Front (the caller is the
// sandbox's committed Front, inside this process). The call goes
// to the sandbox's one running app task, with the task's next invoke sequence.
// The caller owns the returned reservation on success.
func (m *Manager) FrontInvoke(ctx context.Context, sandboxID, requestID, inputJSON string) (hostproto.InvokeResult, func(), error) {
	// The answer may come long after the call has to have entered.
	entry := min(time.Now().Add(m.cfg.Times.EntryDeadline()).UnixMilli(), m.deadlineUnixMS(ctx))
	request := InvokeRequest{RequestID: requestID, InputJSON: inputJSON, DeadlineUnixMS: entry}
	return m.invoke(ctx, request, func() (*taskRecord, error) {
		return m.frontTaskLocked(sandboxID)
	})
}

// frontTaskLocked is the task a Pod's request goes to: the sandbox's one app task whose Start
// published, that is live and whose Front has not ended. FrontInvoke and the publication of a
// Pod's word ask it.
func (m *Manager) frontTaskLocked(sandboxID string) (*taskRecord, error) {
	if !m.ready || m.poisoned {
		return nil, ErrManagerNotReady
	}
	var found *taskRecord
	for _, task := range m.sandboxTasks[sandboxID] {
		if task.Kind != TaskApp || task.Finalized || !startPublished(task) || task.settle != settleLive ||
			m.endedFronts[sandboxID][task.Front] {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("%w: more than one running app container in the Pod", ErrFailedPrecondition)
		}
		found = task
	}
	if found == nil {
		return nil, fmt.Errorf("%w: no running app container in the Pod", ErrFailedPrecondition)
	}
	return found, nil
}

// invoke runs one call on the task resolve returns; resolve runs under m.mu,
// once to choose the task its request is built for, and again in the hold
// that writes it, which writes only if resolve still returns the same task.
// A zero InvokeSequence takes the task's next sequence in that hold.
func (m *Manager) invoke(ctx context.Context, request InvokeRequest, resolve func() (*taskRecord, error)) (_ hostproto.InvokeResult, _ func(), resultErr error) {
	if ctx == nil || request.RequestID == "" || len(request.RequestID) > 128 {
		return hostproto.InvokeResult{}, nil, ErrFailedPrecondition
	}
	input, valid := hostproto.CheckInvokeInput(request.InputJSON)
	if !valid {
		return hostproto.InvokeResult{}, nil, ErrFailedPrecondition
	}
	stage := "validate"
	if m.cfg.Diag != nil {
		defer func() { m.logOperationDeadline(ctx, api.MethodInvoke, stage, resultErr) }()
	}
	if limit := time.Now().Add(m.cfg.Times.MaxWireDeadline).UnixMilli(); request.DeadlineUnixMS <= 0 {
		request.DeadlineUnixMS = m.deadlineUnixMS(ctx)
	} else if request.DeadlineUnixMS > limit {
		request.DeadlineUnixMS = limit
	}
	if time.Now().UnixMilli() >= request.DeadlineUnixMS {
		return hostproto.InvokeResult{}, nil, context.DeadlineExceeded
	}
	m.lockRPC(ctx)
	task, err := resolve()
	if err != nil {
		m.unlockRPC()
		return hostproto.InvokeResult{}, nil, err
	}
	key := task.Key
	m.unlockRPC()
	// The request, most of which is its input, is built and checked once,
	// outside m.mu; the hold that admits the Invoke writes it with its
	// sequence and builds nothing.
	built, err := hostproto.BuildInvoke(key, input, request.DeadlineUnixMS)
	if err != nil {
		return hostproto.InvokeResult{}, nil, fmt.Errorf("%w: %v", ErrFailedPrecondition, err)
	}
	m.lockRPC(ctx)
	// The task chosen before the build must still be the one resolve
	// returns (for the Front: still the Pod's one running app).
	again, err := resolve()
	if err == nil && again != task {
		err = fmt.Errorf("%w: the Pod's running app container changed", ErrFailedPrecondition)
	}
	var outcome chan invokeOutcome
	if err == nil {
		outcome, err = m.writeTaskInvokeLocked(ctx, task, request, built)
	}
	m.unlockRPC()
	if err != nil {
		return hostproto.InvokeResult{}, nil, err
	}
	stage = "dispatched"
	// The caller waits for the outcome or leaves; the applier writes the
	// result into the record either way. An outcome already there when the
	// caller leaves is its answer.
	select {
	case result := <-outcome:
		return result.output, result.release, result.err
	case <-ctx.Done():
		// If the answer was already published, the slot is full and only
		// the receive can proceed. Otherwise leave a marker so a later
		// callback returns its own reservation.
		select {
		case result := <-outcome:
			return result.output, result.release, result.err
		case outcome <- invokeOutcome{}:
			return hostproto.InvokeResult{}, nil, fmt.Errorf("%w: %v", ErrResultUnknown, ctx.Err())
		}
	}
}

func (m *Manager) Stop(ctx context.Context, key hostproto.TaskKey, request StopRequest) error {
	started := time.Now()
	authorized, stage := false, ""
	var release func()
	err := m.stopTask(ctx, key, request, func(*taskRecord) {
		authorized = true
	}, &stage, &release)
	// The sandbox transition's release takes m.mu: it runs only after a normal
	// return, so a panic under m.mu ends the process.
	if release != nil {
		release()
	}
	if authorized {
		m.logStop(ctx, key, request.Signal, stage, err, started)
	}
	if stage == "" {
		stage = "validate"
	}
	m.logOperationDeadline(ctx, api.MethodStop, stage, err)
	return err
}

// stopTask is Stop; stage receives the last stage it reached (the stop intent
// set, the stop dispatched, the exit confirmed) for the task.stop record.
func (m *Manager) stopTask(ctx context.Context, key hostproto.TaskKey, request StopRequest, onAuthorized func(*taskRecord), stage *string, held *func()) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	if request.Signal != 0 && request.Signal != uint32(syscall.SIGTERM) && request.Signal != uint32(syscall.SIGKILL) {
		return ErrFailedPrecondition
	}
	stopCtx := ctx
	var cancel context.CancelFunc
	if request.DeadlineUnixMS != nil {
		if *request.DeadlineUnixMS <= 0 {
			return ErrFailedPrecondition
		}
		deadline := time.UnixMilli(*request.DeadlineUnixMS)
		if !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		stopCtx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	if err := stopContextError(stopCtx); err != nil {
		return err
	}
	m.lockRPC(ctx)
	if err := stopContextError(stopCtx); err != nil {
		m.unlockRPC()
		return err
	}
	task, _, err := m.authorizeKeyLocked(stopCtx, key)
	if err != nil {
		m.unlockRPC()
		return err
	}
	if onAuthorized != nil {
		onAuthorized(task)
	}
	if request.Signal == 0 {
		// An app is checked only once its Create published (createPublished);
		// an undecided or failed one is refused, as an aborted infra task is.
		unpublished := task.Aborted
		if task.Kind == TaskApp {
			unpublished = !createPublished(task)
		}
		if task.State == StateStopped || task.State == StateDeleted || taskExitConfirmed(task) || task.Finalized || unpublished {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		host, front := task.Host, task.Front
		kind, prepared := task.Kind, task.PrepareIssued
		if kind == TaskApp {
			if !prepared || front.Validate() != nil || front.Role != rolerun.RoleFront || host.Validate() != nil || host.Role != supervisor.RoleHost {
				m.unlockRPC()
				return ErrFailedPrecondition
			}
		} else if kind == TaskInfra {
			if front.Validate() != nil || front.Role != rolerun.RoleFront {
				m.unlockRPC()
				return ErrFailedPrecondition
			}
		} else {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		m.unlockRPC()
		if err := stopCtx.Err(); err != nil {
			return err
		}
		if err := m.deps.Runs.Live(front); err != nil {
			return err
		}
		if kind == TaskApp {
			return m.deps.Supervisor.CheckLive(stopCtx, host)
		}
		return nil
	}
	if task.State == StateStopped || task.State == StateDeleted {
		m.unlockRPC()
		return nil
	}
	if !stoppable(task) {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	if task.Kind == TaskInfra {
		sandbox := task.SandboxID
		m.unlockRPC()
		releaseTransition, err := m.acquireSandboxTransition(stopCtx, sandbox)
		if err != nil {
			return err
		}
		*held = releaseTransition
		m.lockRPC(ctx)
		if err := stopContextError(stopCtx); err != nil {
			m.unlockRPC()
			return err
		}
		task, _, err = m.authorizeKeyLocked(stopCtx, key)
		if err != nil {
			m.unlockRPC()
			return err
		}
		if task.frontEnsurePending {
			m.unlockRPC()
			return ErrUncertainCleanup
		}
		if task.State == StateStopped || task.State == StateDeleted {
			m.unlockRPC()
			return nil
		}
		if !stoppable(task) {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		// CRI runtimes stop the sandbox after its containers have exited and
		// remove the containers afterwards: every app needs a proven exit here,
		// as confirmInfraExit requires for the Front's ended evidence, not to be
		// finalized. FinalizeTask still requires finalized apps.
		if !childrenTerminalLocked(m, task.SandboxID, task.Key) {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		if err := stopContextError(stopCtx); err != nil {
			m.unlockRPC()
			return err
		}
		effectiveSignal := request.Signal
		if task.StopSignal == uint32(syscall.SIGKILL) || request.Signal == uint32(syscall.SIGKILL) {
			effectiveSignal = uint32(syscall.SIGKILL)
		}
		m.setStopIntentLocked(task, effectiveSignal)
		*stage = "intent_recorded"
		frontID := task.Front
		aborted := task.Aborted && task.createClosed && task.createErr != nil
		sandbox = task.SandboxID
		m.endSandboxHostsLocked(sandbox, "infra_stop")
		m.unlockRPC()
		if err := stopContextError(stopCtx); err != nil {
			return err
		}
		var proof rolerun.Ended
		retired := false
		if aborted {
			var current bool
			proof, retired, current = m.abortedFrontEvidence(sandbox, frontID)
			if !retired && !current {
				return ErrUncertainCleanup
			}
		}
		if retired {
			// The exact run ended and was released; a newer Front is untouched.
		} else if stopErr := m.deps.Sandboxes.Stop(stopCtx, sandbox); stopErr != nil {
			retired, ok := m.deps.Sandboxes.RetiredIdentity(sandbox)
			if !ok || retired != frontID {
				return stopErr
			}
			var ended bool
			proof, ended = m.deps.Runs.Ended(frontID)
			if !ended {
				return stopErr
			}
		} else {
			if err := stopContextError(stopCtx); err != nil {
				return err
			}
			proof, err = m.deps.Runs.Stop(stopCtx, frontID)
			if err != nil {
				return err
			}
		}
		if err := stopContextError(stopCtx); err != nil {
			return err
		}
		*stage = "dispatched"
		if err := m.ConfirmExit(stopCtx, key, proof); err != nil {
			return err
		}
		*stage = "confirmed"
		return nil
	}
	if task.backend == nil {
		m.unlockRPC()
		return ErrManagerNotReady
	}
	if err := stopContextError(stopCtx); err != nil {
		m.unlockRPC()
		return err
	}
	effectiveSignal := request.Signal
	if task.StopSignal == uint32(syscall.SIGKILL) || request.Signal == uint32(syscall.SIGKILL) {
		effectiveSignal = uint32(syscall.SIGKILL)
	}
	if task.State != StateStopping || task.StopSignal != effectiveSignal || (effectiveSignal == uint32(syscall.SIGTERM) && !task.StopTermRequested) {
		m.setStopIntentLocked(task, effectiveSignal)
	}
	*stage = "intent_recorded"
	// The end is asked of the task's record: its list writes End (a KILL after
	// a TERM raises the end wanted; the list writes End(kill) once the End
	// out has returned), and the exit reaches the caller by Wait. With its
	// Host's gate closed nothing is written: the Host's exit settles the task.
	want := endTerm
	if effectiveSignal == uint32(syscall.SIGKILL) {
		want = endKill
	}
	m.requestTaskEndLocked(task, endCauseStopped, want)
	m.unlockRPC()
	if m.lifecycleContext().Err() != nil {
		// The Manager's lifetime had ended by the release: its list may
		// have written nothing, so the stop is not acknowledged.
		return ErrManagerNotReady
	}
	*stage = "dispatched"
	return nil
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

// retireInfra retires an infra task by the ordinary Delete and FinalizeTask.
// One started meanwhile cannot be deleted yet: it is stopped, which ends it, and
// deleted then, unless the request has ended by that time. Once the task is
// deleted, FinalizeTask is tried even then; it can itself fail for that.
func (m *Manager) retireInfra(ctx context.Context, key hostproto.TaskKey) error {
	err := m.Delete(ctx, key)
	if errors.Is(err, ErrFailedPrecondition) {
		if err := m.Stop(ctx, key, StopRequest{Signal: uint32(syscall.SIGKILL)}); err != nil {
			return err
		}
		if err := stopContextError(ctx); err != nil {
			return err
		}
		err = m.Delete(ctx, key)
	}
	if err != nil {
		return err
	}
	return m.FinalizeTask(ctx, key)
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

func (m *Manager) State(ctx context.Context, key hostproto.TaskKey) (Snapshot, error) {
	if ctx == nil {
		return Snapshot{}, ErrInvalidOwner
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	task, owner, err := m.authorizeKeyLocked(ctx, key)
	if errors.Is(err, ErrTaskFinalized) {
		return m.retainedTaskSnapshotLocked(owner, key)
	}
	if err != nil {
		return Snapshot{}, err
	}
	return snapshotOf(task), nil
}

func (m *Manager) LookupTask(ctx context.Context, taskID string) (Snapshot, error) {
	if ctx == nil || !fsguard.ValidID(taskID) {
		return Snapshot{}, ErrUnknownTask
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	owner, err := m.authorizeLocked(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	sandbox := owner.sandbox
	if task := m.byOwnerSequence[ownerSequence{session: owner.session, sequence: m.latestSequenceForTaskLocked(owner.session, taskID)}]; task != nil && task.Key.TaskID == taskID {
		return m.lookupSnapshotLocked(ctx, task.Key)
	}
	scopeSession := owner.session
	var retained *tombstoneRow
	legacy := false
	consider := func(row tombstoneRow) {
		if row.SandboxID != sandbox || row.TaskID != taskID || !row.Finalized {
			return
		}
		if row.BundleIdentity == nil {
			legacy = true
		}
		if row.Key.Generation.OwnerSession != scopeSession {
			return
		}
		if retained == nil || retained.Key.Generation.CreateSequence < row.Key.Generation.CreateSequence {
			copy := row
			retained = &copy
		}
	}
	// A failed Create may have set Finalized+Exit before any tombstone exists.
	// Inline row-only tasks deliberately retain their original Lookup behavior.
	for _, task := range m.tasks {
		if task.Finalized && task.BundleIdentity != nil {
			consider(tombstoneForTask(task))
		}
	}
	for _, row := range m.tombstones {
		consider(row)
	}
	if retained != nil {
		return m.deletedTaskSnapshotLocked(owner, *retained)
	}
	if legacy {
		return Snapshot{}, ErrTaskFinalized
	}
	return Snapshot{}, ErrUnknownTask
}

// A lookup returns the same authorized snapshot as State while task selection,
// owner lease validation, and the snapshot remain under one Manager lock.
func (m *Manager) lookupSnapshotLocked(ctx context.Context, key hostproto.TaskKey) (Snapshot, error) {
	task, owner, err := m.authorizeKeyLocked(ctx, key)
	if errors.Is(err, ErrTaskFinalized) {
		return m.retainedTaskSnapshotLocked(owner, key)
	}
	if err != nil {
		return Snapshot{}, err
	}
	return snapshotOf(task), nil
}

func (m *Manager) Wait(ctx context.Context, key hostproto.TaskKey) (Exit, error) {
	if ctx == nil {
		return Exit{}, ErrInvalidOwner
	}
	diagAdmitted := false
	for {
		m.mu.Lock()
		task, owner, err := m.authorizeKeyLocked(ctx, key)
		if errors.Is(err, ErrTaskFinalized) {
			snapshot, retainedErr := m.retainedTaskSnapshotLocked(owner, key)
			m.mu.Unlock()
			if retainedErr != nil {
				return Exit{}, retainedErr
			}
			return *snapshot.Exit, nil
		}
		if err != nil {
			m.mu.Unlock()
			return Exit{}, err
		}
		if task.Exit != nil && task.Exit.Confirmed {
			exit := *task.Exit
			m.mu.Unlock()
			return exit, nil
		}
		changed := task.changed
		if !diagAdmitted {
			diagAdmitted = true
			m.rpcStage(ctx, "admitted")
		}
		// The caller's end is answered here alone, in the hold that found the
		// exit not confirmed: one confirmed before the end was seen wins.
		err = ctx.Err()
		m.mu.Unlock()
		if err != nil {
			m.logOperationDeadline(ctx, api.MethodWait, "wait", err)
			return Exit{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
		}
	}
}

// AwaitTaskGone waits until the record of key is finalized, or is no longer
// known. It only reads: nothing is asked of the task or of its record. It
// returns an error when it cannot tell: the caller ends, its authorization
// does, or the Manager takes no more work.
func (m *Manager) AwaitTaskGone(ctx context.Context, key hostproto.TaskKey) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	for {
		m.mu.Lock()
		task, _, err := m.authorizeKeyLocked(ctx, key)
		if err != nil {
			m.mu.Unlock()
			if errors.Is(err, ErrTaskFinalized) || errors.Is(err, ErrUnknownTask) {
				return nil
			}
			return err
		}
		changed := task.changed
		err = ctx.Err()
		m.mu.Unlock()
		if err != nil {
			return err
		}
		select {
		case <-changed:
		case <-ctx.Done():
		}
	}
}

// Delete deletes a task. The sandbox transition deleteTask takes is released
// here, after deleteTask has returned, and not by a deferred call: its release
// takes m.mu, which a panic can leave held by the manual regions of deleteTask
// and its callees, and a deferred release would wait for it for ever instead of
// letting the panic end the process.
func (m *Manager) Delete(ctx context.Context, key hostproto.TaskKey) error {
	attempt := func() error {
		var release func()
		err := m.deleteTask(ctx, key, &release)
		if release != nil {
			release()
		}
		return err
	}
	err := attempt()
	if errors.Is(err, errTaskGone) {
		// Answered as for a task that is gone. Once is enough: a finalized or
		// removed task is not found as a live one again.
		err = attempt()
	}
	if err == nil {
		// Before the answer: the container runtime removes its exit file once
		// its Delete has succeeded, so a first telling later than that would
		// leave one behind. A telling that fails does not fail the Delete: it
		// is tried again.
		if tellErr := m.exits.TellNow(container(key)); tellErr != nil {
			m.warnExitNotice(tellErr, 1)
		}
	}
	return err
}

func (m *Manager) deleteTask(ctx context.Context, key hostproto.TaskKey, held *func()) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	m.lockRPC(ctx)
	task, owner, err := m.authorizeKeyLocked(ctx, key)
	if err != nil {
		if errors.Is(err, ErrTaskFinalized) {
			accessErr := m.finalizedBundleTaskAccessLocked(owner, key)
			var settled deleteTarget
			var answer api.DeleteDeadResponse
			answered := false
			if accessErr == nil {
				if target, ok := m.deleteTargetByKeyLocked(key); ok && target.identity != nil {
					accessErr = m.recordTaskServiceDeleteLocked(target)
					settled = target
					answer, answered = m.deleteAnswerLocked(key)
				}
			}
			m.unlockRPC()
			if accessErr == nil && answered {
				_, _, accessErr = m.confirmDeleteAnswer(settled, answer)
			}
			return accessErr
		}
		m.unlockRPC()
		return err
	}
	if task.BundleIdentity == nil {
		return m.deleteTaskLocked(ctx, task)
	}
	target := deleteTargetForTask(task)
	if task.Kind == TaskInfra && !taskExitConfirmed(task) {
		if !infraDeletable(task) || m.hasUnsettledChildrenLocked(task.SandboxID, key) {
			m.unlockRPC()
			return ErrFailedPrecondition
		}
		sandbox := task.SandboxID
		m.unlockRPC()
		release, err := m.acquireSandboxTransition(ctx, sandbox)
		if err != nil {
			return err
		}
		*held = release
		err = func() error {
			m.lockRPC(ctx)
			defer m.unlockRPC()
			task, _, err = m.authorizeKeyLocked(ctx, key)
			if errors.Is(err, ErrTaskFinalized) {
				return errTaskGone // finalized while this Delete waited
			}
			if err != nil {
				return err
			}
			if taskExitConfirmed(task) {
				return nil // meanwhile: the fence below finds nothing to stop
			}
			if !infraDeletable(task) || m.hasUnsettledChildrenLocked(sandbox, key) {
				return ErrFailedPrecondition
			}
			// Reserve the stop while still locked; Start does not use the sandbox
			// transition and must not cross the state recheck before the OS fence.
			m.setStopIntentLocked(task, uint32(syscall.SIGKILL))
			return nil
		}()
		if err != nil {
			return err
		}
		// A created infra already has a Front run. Its end must come from the
		// same ended evidence as for an infra stopped after Start.
		if err := m.fenceInfraAfterTaskServiceLossWithTransition(ctx, key, sandbox); err != nil {
			return err
		}
		m.lockRPC(ctx)
		task = m.tasks[key]
		if task == nil {
			m.unlockRPC()
			return ErrUnknownTask
		}
	}
	if task.Kind == TaskApp && (task.State == StateCreated || task.end.want != endNone && !taskExitConfirmed(task)) {
		// The task's end can outlast this request: its deletion is recorded
		// before the wait, and the sandbox's deletion worker deletes and
		// finalizes it once its exit is committed, whether or not this
		// request, or a retry, is still there.
		if err := m.recordTaskServiceDeleteLocked(target); err != nil {
			m.unlockRPC()
			return err
		}
	}
	if err := m.deleteTaskLocked(ctx, task); err != nil {
		return err
	}
	m.lockRPC(ctx)
	if err := m.recordTaskServiceDeleteLocked(target); err != nil {
		m.unlockRPC()
		return err
	}
	answer, answered := m.deleteAnswerLocked(key)
	m.unlockRPC()
	if answered {
		_, _, err := m.confirmDeleteAnswer(target, answer)
		return err
	}
	return nil
}

// errTaskGone: the task a handler retained was finalized and removed while the
// handler waited without m.mu. It never reaches a caller: Delete runs once more
// on it, and the deletion worker takes it as done.
var errTaskGone = errors.New("task finalized and removed meanwhile")

// taskGoneLocked reports a retained task that is no longer the live entry. A
// handler that drops m.mu re-checks this before changing the task again, so a
// removed task is never marked, counted or logged as changed.
func (m *Manager) taskGoneLocked(task *taskRecord) bool {
	return task.Finalized || m.tasks[task.Key] != task
}

// deleteTaskLocked enters with m.mu held and releases it on every return. When
// the task is gone after the wait for its exit, it returns errTaskGone; Delete
// then answers as for a task that is gone.
func (m *Manager) deleteTaskLocked(ctx context.Context, task *taskRecord) error {
	if task.State == StateDeleted {
		m.unlockRPC()
		return nil
	}
	if task.Kind == TaskApp && (task.State == StateCreated || task.end.want != endNone && !taskExitConfirmed(task)) {
		// A CREATED app is ended through its record, whose list has the Host
		// end and release it; this Delete, and any retried one, waits for
		// its exit within ctx, then deletes it as a stopped task.
		if task.State == StateCreated {
			m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
			m.requestTaskEndLocked(task, endCauseDeleted, endKill)
			m.taskChangedLocked(task)
		}
		if err := m.awaitTaskLocked(ctx, task, func(task *taskRecord) bool {
			return taskExitConfirmed(task) || m.taskGoneLocked(task)
		}); errors.Is(err, ErrManagerNotReady) {
			m.unlockRPC()
			return err
		} else if err != nil {
			refusal := m.taskEndRefusalLocked(ctx, task, api.MethodDelete)
			m.unlockRPC()
			return refusal
		}
		if m.taskGoneLocked(task) {
			m.unlockRPC()
			return errTaskGone
		}
		if task.State == StateDeleted {
			// A Delete that waited with this one deleted it first.
			m.unlockRPC()
			return nil
		}
	}
	if task.State == StateRunning || task.State == StateStarting || task.State == StateStopping || task.State == StateFencing {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	if task.State != StateCreated && task.State != StateStopped {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	if task.Exit == nil {
		m.markTerminalLocked(task, 0, "task deleted")
	}
	m.setTaskLifecycleLocked(task, StateDeleted, task.Finalized)
	task.UpdatedAt = time.Now().UTC()
	m.taskChangedLocked(task)
	m.signalTaskLocked(task)
	m.unlockRPC()
	return nil
}

func (m *Manager) FinalizeTask(ctx context.Context, key hostproto.TaskKey) error {
	var release func()
	err := m.finalizeTask(ctx, key, &release)
	// The sandbox transition's release takes m.mu: it runs only after a normal
	// return, so a panic under m.mu ends the process.
	if release != nil {
		release()
	}
	return err
}

// finalizeTask is FinalizeTask; an infra task's sandbox transition is handed
// back in held, for the caller to release.
func (m *Manager) finalizeTask(ctx context.Context, key hostproto.TaskKey, held *func()) error {
	if ctx == nil {
		return ErrInvalidOwner
	}
	m.lockRPC(ctx)
	task, owner, err := m.authorizeKeyLocked(ctx, key)
	if err != nil {
		if errors.Is(err, ErrTaskFinalized) {
			accessErr := m.finalizedBundleTaskAccessLocked(owner, key)
			m.unlockRPC()
			return accessErr
		}
		m.unlockRPC()
		return err
	}
	if task.State != StateDeleted && task.State != StateStopped {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	if task.Kind == TaskInfra && m.hasUnsettledChildrenLocked(task.SandboxID, task.Key) {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	if task.Finalized {
		m.unlockRPC()
		return nil
	}
	sandbox, kind := task.SandboxID, task.Kind
	m.unlockRPC()
	if kind == TaskInfra {
		releaseTransition, err := m.acquireSandboxTransition(ctx, sandbox)
		if err != nil {
			return err
		}
		*held = releaseTransition
	}
	m.lockRPC(ctx)
	task, owner, err = m.authorizeKeyLocked(ctx, key)
	if err != nil {
		if errors.Is(err, ErrTaskFinalized) {
			accessErr := m.finalizedBundleTaskAccessLocked(owner, key)
			m.unlockRPC()
			return accessErr
		}
		m.unlockRPC()
		return err
	}
	if task.State != StateDeleted && task.State != StateStopped || task.Finalized {
		m.unlockRPC()
		if task.Finalized {
			return nil
		}
		return ErrFailedPrecondition
	}
	if task.Kind == TaskInfra && m.hasUnsettledChildrenLocked(task.SandboxID, task.Key) {
		m.unlockRPC()
		return ErrFailedPrecondition
	}
	return m.finalizeTaskResourcesLocked(ctx, task)
}

// finalizeTaskResourcesLocked enters with m.mu held. For infra, the caller
// also owns its sandbox transition. It releases m.mu on every return. An app
// task, which FinalizeTask alone brings here, is finalized by its list once its
// Host released it: this waits for that within ctx (awaitTaskFinalizedLocked).
func (m *Manager) finalizeTaskResourcesLocked(ctx context.Context, task *taskRecord) error {
	sandbox, kind := task.SandboxID, task.Kind
	if kind == TaskInfra && task.frontEnsurePending {
		m.unlockRPC()
		return ErrUncertainCleanup
	}
	if kind == TaskApp {
		err := m.awaitTaskFinalizedLocked(ctx, task)
		m.unlockRPC()
		return err
	}
	front := task.Front
	aborted := task.Aborted && task.createClosed && task.createErr != nil && front.Validate() == nil
	m.unlockRPC()
	if kind == TaskInfra && !task.FrontReleased {
		retired := false
		if aborted {
			var current bool
			_, retired, current = m.abortedFrontEvidence(sandbox, front)
			if !retired && !current {
				return ErrUncertainCleanup
			}
		}
		if !retired {
			if err := m.deps.Sandboxes.Release(ctx, sandbox); err != nil {
				return err
			}
		}
	}
	m.lockRPC(ctx)
	if task.Finalized {
		m.unlockRPC()
		return nil
	}
	if kind == TaskInfra {
		task.FrontReleased = true
	}
	m.setTaskLifecycleLocked(task, task.State, true)
	task.UpdatedAt = time.Now().UTC()
	err := m.finalizeTaskLocked(task)
	m.unlockRPC()
	return err
}

// The caller holds the sandbox transition while using this evidence to stop or
// release an aborted Front, so a new Create cannot replace the mapping.
func (m *Manager) abortedFrontEvidence(sandbox string, front FrontIdentity) (rolerun.Ended, bool, bool) {
	if retired, ok := m.deps.Sandboxes.RetiredIdentity(sandbox); ok && retired == front {
		if m.deps.Runs != nil {
			if proof, ended := m.deps.Runs.Ended(front); ended {
				return proof, true, false
			}
		}
		return rolerun.Ended{}, false, false
	}
	current, ok := m.deps.Sandboxes.(interface {
		CurrentIdentity(string) (FrontIdentity, bool)
	})
	if !ok {
		return rolerun.Ended{}, false, false
	}
	identity, found := current.CurrentIdentity(sandbox)
	return rolerun.Ended{}, false, found && identity == front
}

func (m *Manager) finalizeTaskLocked(task *taskRecord) error {
	if prior, exists := m.tombstones[task.Key]; exists && !sameTombstoneTaskOutcome(prior, tombstoneForTask(task)) {
		m.poisonLocked("finalize_failed", "finalized", ErrCorrupt)
		m.closeGroupForTaskLocked(task, "finalize_failed")
		return ErrCorrupt
	}
	if task.Kind == TaskInfra && task.Aborted && task.Exit == nil {
		if task.FrontAbortDisposition != frontAbortShared &&
			!(task.FrontAbortDisposition == frontAbortReleased && task.FrontReleased) {
			return ErrUncertainCleanup
		}
	}
	if task.Kind == TaskInfra && task.Aborted && taskExitConfirmed(task) && task.Front.Validate() == nil && !task.FrontReleased {
		return ErrUncertainCleanup
	}
	m.taskChangedLocked(task)
	if err := m.putTombstoneLocked(tombstoneForTask(task)); err != nil {
		m.closeGroupForTaskLocked(task, "finalize_failed")
		return err
	}
	rowOwner := m.ownerRows[task.Key.Generation.OwnerSession]
	if rowOwner == nil {
		m.poisonLocked("finalize_failed", "finalized", ErrCorrupt)
		m.closeGroupForTaskLocked(task, "finalize_failed")
		return ErrManagerNotReady
	}
	newHighWater, highWaterErr := m.finalizedHighWaterLocked(rowOwner)
	if highWaterErr != nil {
		m.poisonLocked("finalize_failed", "finalized", highWaterErr)
		m.closeGroupForTaskLocked(task, "finalize_failed")
		return highWaterErr
	}
	if newHighWater > rowOwner.FinalizedHighWater {
		rowOwner.FinalizedHighWater = newHighWater
	}
	m.releaseReservationLocked(task)
	if m.pendingInfraFront[task.SandboxID] == task {
		delete(m.pendingInfraFront, task.SandboxID)
	}
	m.signalTaskLocked(task)
	m.forgetFinalizedTaskLocked(task)
	return nil
}

// forgetFinalizedTaskLocked removes a finalized task's row. Its tombstone, written
// by the finalization, keeps the answer; the owner's LastCreateSequence keeps
// the memory that the sequence was used.
func (m *Manager) forgetFinalizedTaskLocked(task *taskRecord) {
	if m.tasks[task.Key] != task {
		return
	}
	m.logTaskRetired(task)
	delete(m.byOwnerSequence, ownerSequence{session: task.Key.Generation.OwnerSession, sequence: task.Key.Generation.CreateSequence})
	m.removeTaskLocked(task.Key)
	if latestKey := sandboxTaskKey(task.SandboxID, task.Key.TaskID); m.latestBySandboxTask[latestKey] == task {
		delete(m.latestBySandboxTask, latestKey)
	}
}

// ConfirmExit confirms an infra task's exit once its Front's run ended.
func (m *Manager) ConfirmExit(ctx context.Context, key hostproto.TaskKey, proof rolerun.Ended) error {
	if ctx == nil || key.Validate() != nil {
		return ErrFailedPrecondition
	}
	if _, err := m.authorize(ctx); err != nil {
		return err
	}
	return m.confirmInfraExit(key, proof)
}

// OnFrontEnding is called by a Front's run as it ends, stopped or not, with its
// listener and connections still open. It asks no end of any task and proves
// none: the report of the end comes for that (OnFrontFailure). The run returns
// once the channel returned, unless nil, is closed: no Host has the Front's
// socket then.
func (m *Manager) OnFrontEnding(identity FrontIdentity) <-chan struct{} {
	m.mu.Lock()
	m.endFrontLocked(identity)
	m.mu.Unlock()
	// After the words are taken: the socket is taken back from its Host next.
	if m.deps.Egress == nil {
		return nil
	}
	return m.deps.Egress.FrontEnding(identity.SubjectID, identity.RunID)
}

// endFrontLocked records that identity's run has ended or is about to, and
// takes the words of the app tasks bound to it. From this hold on no request of
// the Pod goes to a task bound to it, neither in a call the Manager writes nor
// by a word a Host reads, whatever changes of the task are recorded later
// (frontTaskLocked). A Create that resolved the Front but has not bound it yet
// is refused in its binding hold.
func (m *Manager) endFrontLocked(identity FrontIdentity) {
	if m.endedFronts == nil {
		m.endedFronts = make(map[string]map[FrontIdentity]bool)
	}
	if m.endedFronts[identity.SubjectID] == nil {
		m.endedFronts[identity.SubjectID] = make(map[FrontIdentity]bool)
	}
	m.endedFronts[identity.SubjectID][identity] = true
	for _, task := range m.sandboxTasks[identity.SubjectID] {
		if task.Kind == TaskApp && task.Front == identity {
			m.revokeFrontLocked(task)
		}
	}
}

// OnFrontFailure takes the report that a Front has ended, whether it was asked to
// or not.
func (m *Manager) OnFrontFailure(ctx context.Context, identity FrontIdentity) error {
	if ctx == nil || identity.Role != rolerun.RoleFront {
		return ErrFailedPrecondition
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	// Ahead of the ends asked below: no Host admits a request of any of the
	// Front's tasks once the first of them is recorded.
	m.endFrontLocked(identity)
	// Only the unsettled app tasks bound to this Front and to a Host: not
	// finalized and with no confirmed exit. A settled task's binding is
	// history; the Host it names may serve other sandboxes. An open app (no
	// Front bound yet) is refused in its binding hold if it resolved this Front
	// (endedFronts), and is left alone if it resolved another. After a Stop there
	// is none, as it waits for their exits. Each is asked of its record for an
	// end (Front lost, kill); its list ends it, and nothing else of its Host. The
	// doubt reaches this sandbox only, so no group is closed: another sandbox's
	// Create in the group goes on.
	for _, task := range m.sandboxTasks[identity.SubjectID] {
		if task.Kind == TaskApp && !task.Finalized && !taskExitConfirmed(task) && task.Front == identity &&
			m.hostLifeOfLocked(task.Host) != nil {
			m.requestTaskEndLocked(task, endCauseFrontLost, endKill)
		}
	}
	m.settleEndedFrontInfraLocked(identity.SubjectID)
	return nil
}

// settleEndedFrontInfraLocked confirms the exit of a sandbox's infra task whose
// Front's run ended, so that the container runtime sees the sandbox's task end:
// after a loss Kubernetes then makes the Pod's sandbox again, and after a Stop
// or a Delete whose caller left before the end nobody else confirms it. The proof
// is the run's Ended evidence; the sandbox's apps must all have a confirmed
// exit first (confirmInfraExitLocked), as for a Stop. It runs at each of the
// three events whose last one makes the conditions true: the Front's end is
// recorded (OnFrontFailure), an app's exit becomes confirmed
// (taskChangedLocked), and the infra task's Create is published (placeInfra:
// its Front may have ended after Ensure and before the commit).
func (m *Manager) settleEndedFrontInfraLocked(sandbox string) {
	reported := m.endedFronts[sandbox]
	if len(reported) == 0 || m.deps.Runs == nil {
		return
	}
	for _, task := range m.sandboxTasks[sandbox] {
		if task.Kind != TaskInfra || task.Finalized || taskExitConfirmed(task) ||
			task.Aborted || task.frontEnsurePending || !createPublished(task) || !reported[task.Front] {
			continue
		}
		if proof, ended := m.deps.Runs.Ended(task.Front); ended {
			_ = m.confirmInfraExitLocked(task, proof)
		}
	}
}

// confirmInfraExit marks an infra task terminal: its Front's run ended and
// every app of the sandbox has a proven exit.
func (m *Manager) confirmInfraExit(key hostproto.TaskKey, proof rolerun.Ended) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task := m.tasks[key]
	if task == nil {
		if tomb, ok := m.tombstones[key]; ok && tomb.Finalized {
			return nil
		}
		return ErrUnknownTask
	}
	if task.frontEnsurePending {
		return ErrUncertainCleanup
	}
	return m.confirmInfraExitLocked(task, proof)
}

// confirmInfraExitLocked confirms an infra task's exit on the evidence that its
// Front's run ended. The evidence decides the exit, not who brings it: a Stop, a
// Delete and the report of the Front's end each can come with it first.
func (m *Manager) confirmInfraExitLocked(task *taskRecord, proof rolerun.Ended) error {
	if task.Kind != TaskInfra || task.Front.Role != rolerun.RoleFront || !proof.Matches(task.Front) ||
		!childrenTerminalLocked(m, task.SandboxID, task.Key) {
		return ErrFailedPrecondition
	}
	if taskExitConfirmed(task) {
		return nil
	}
	if task.FrontAbortDisposition == frontAbortPending {
		task.FrontAbortDisposition = ""
	}
	code, message := int32(0), "front exited"
	if proof.Failed() && createPublished(task) {
		// Killed (137), as the apps that went with the Front.
		code, message = destroyAckStatus(hostproto.DestroyCauseKill), "front exited unexpectedly"
	}
	m.markTerminalLocked(task, code, message)
	m.taskChangedLocked(task)
	return nil
}

// taskPID is the task PID the runtime sees for a sandbox: the Front runs
// inside the Manager, so it is the Manager's own PID once a Front is assigned.
func taskPID(identity FrontIdentity) int {
	if identity.RunID == "" {
		return 0
	}
	return os.Getpid()
}

const managerHostExitKind = "manager-host-exit"

type hostExitRow struct {
	SchemaVersion uint32                     `json:"schema_version"`
	Identity      supervisor.ProcessIdentity `json:"identity"`
	Tasks         []hostproto.TaskKey        `json:"tasks"`
	Complete      bool                       `json:"complete"`
}

// hostExitLocked returns a copy of the exit summary of spawnID, if any.
func (m *Manager) hostExitLocked(spawnID string) (hostExitRow, bool) {
	batch, ok := m.hostExits[spawnID]
	batch.Tasks = slices.Clone(batch.Tasks)
	return batch, ok
}

// putHostExitLocked stores a copy of batch as its Host's exit summary.
func (m *Manager) putHostExitLocked(batch hostExitRow) {
	if m.hostExits == nil {
		m.hostExits = make(map[string]hostExitRow)
	}
	batch.Tasks = slices.Clone(batch.Tasks)
	m.hostExits[batch.Identity.SpawnID] = batch
}

func (m *Manager) authorize(ctx context.Context) (*ownerCapability, error) {
	if ctx == nil {
		return nil, ErrInvalidOwner
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.authorizeLocked(ctx)
}

func (m *Manager) authorizeLocked(ctx context.Context) (*ownerCapability, error) {
	if !m.ready || m.poisoned {
		return nil, ErrManagerNotReady
	}
	if value := ctx.Value(ownerContextKey{}); value != nil {
		capability, ok := value.(*ownerCapability)
		if !ok || capability == nil || capability.manager != m || m.owners[capability.session] != capability {
			return nil, ErrInvalidOwner
		}
		if capability.expired || leaseDone(capability.lease) {
			capability.expired = true
			return nil, ErrOwnerLeaseExpired
		}
		return capability, nil
	}
	return nil, ErrInvalidOwner
}

func (m *Manager) authorizeKeyLocked(ctx context.Context, key hostproto.TaskKey) (*taskRecord, *ownerCapability, error) {
	if err := key.Validate(); err != nil {
		return nil, nil, ErrUnknownTask
	}
	owner, err := m.authorizeLocked(ctx)
	if err != nil {
		return nil, owner, err
	}
	task := m.tasks[key]
	if task == nil {
		if _, ok := m.tombstones[key]; ok {
			return nil, owner, ErrTaskFinalized
		}
		return nil, owner, ErrUnknownTask
	}
	if task.Finalized {
		return nil, owner, ErrTaskFinalized
	}
	if task.SandboxID != owner.sandbox || key.Generation.OwnerSession != owner.session || key.Generation.BootID != owner.bootID {
		return nil, owner, ErrInvalidOwner
	}
	return task, owner, nil
}

func (m *Manager) finalizedHighWaterLocked(owner *ownerRow) (uint64, error) {
	if owner == nil {
		return 0, ErrManagerNotReady
	}
	candidate := owner.LastCreateSequence
	for key, task := range m.byOwnerSequence {
		if key.session != owner.Session || task.Finalized {
			continue
		}
		if key.sequence <= owner.FinalizedHighWater {
			return owner.FinalizedHighWater, ErrCorrupt
		}
		if key.sequence <= candidate {
			candidate = key.sequence - 1
		}
	}
	if candidate < owner.FinalizedHighWater {
		return owner.FinalizedHighWater, ErrCorrupt
	}
	return candidate, nil
}

// taskChangedLocked follows every change of a live task: it stamps
// UpdatedAt, logs the task's new phases and reopens settled groups.
func (m *Manager) taskChangedLocked(task *taskRecord) {
	m.taskChangedWithInvokeDispositionLocked(task, nil)
}

func (m *Manager) taskChangedWithInvokeDispositionLocked(task *taskRecord, disposition *invokeDisposition) {
	task.UpdatedAt = time.Now().UTC()
	m.logTaskChangeLocked(task, taskRowFrom(task), disposition)
	m.markFrontLocked(task.SandboxID)
	if task.Kind == TaskApp && taskSettled(task) {
		m.reopenSettledGroupsLocked()
		m.settleEndedFrontInfraLocked(task.SandboxID)
	}
}

func taskRowFrom(task *taskRecord) taskRow {
	return taskRow{
		SchemaVersion: diag.RecordSchema, Key: task.Key, SandboxID: task.SandboxID, BundleDir: task.BundleDir,
		SandboxIncarnation: task.SandboxIncarnation,
		BundleIdentity:     cloneBundleIdentity(task.BundleIdentity), AnnotationFamily: task.AnnotationFamily,
		TaskKind: task.Kind, BundleDigest: task.BundleDigest, CodeHash: task.CodeHash, Fingerprint: task.Fingerprint,
		SharingGroup: task.Group, HeapBytes: task.HeapBytes, Stdout: task.Stdout, Stderr: task.Stderr, Terminal: task.Terminal,
		State: task.State, Front: task.Front, Host: task.Host, WorkerID: task.WorkerID, WorkerAssigned: task.WorkerAssigned, DestroyAck: task.DestroyAck, Exit: task.Exit,
		PrepareIssued: task.PrepareIssued, PrepareReleased: task.PrepareReleased,
		InitializeIssued: task.InitializeIssued, InitializeCompleted: task.InitializeCompleted,
		StopSignal: task.StopSignal, StopTermRequested: task.StopTermRequested, HostWorkerCount: task.HostWorkerCount, Aborted: task.Aborted,
		Finalized: task.Finalized, FrontReleased: task.FrontReleased, FrontAbortDisposition: task.FrontAbortDisposition,
		InvokeHighWater: task.InvokeHighWater,
		LastInvokeID:    task.LastInvokeID, InvokeStatus: task.InvokeStatus, InvokeCorrelations: append([]invokeCorrelation(nil), task.InvokeCorrelations...), Reservation: task.Reservation,
		CreatedAt: task.CreatedAt, UpdatedAt: task.UpdatedAt,
	}
}

func (m *Manager) setStopIntentLocked(task *taskRecord, signal uint32) {
	// Before the stop is recorded: no request sent from then on is admitted.
	m.revokeFrontLocked(task)
	m.setTaskLifecycleLocked(task, StateStopping, task.Finalized)
	task.StopSignal = signal
	if signal == uint32(syscall.SIGTERM) {
		task.StopTermRequested = true
	}
	task.UpdatedAt = time.Now().UTC()
	m.logTaskChangeLocked(task, taskRowFrom(task), nil)
}

// stoppable is the one test of the states a Stop with TERM or KILL ends: a
// running, starting or stopping task, whatever its Create (an app's Create
// bound and undecided is STARTING, a failed one may be STOPPING), and a
// CREATED app whose Create published (containerd ends a task whose Start
// failed by killing it before it deletes it). Any other CREATED task, an
// app's whose Create is undecided or failed and an infra task, is refused.
func stoppable(task *taskRecord) bool {
	switch task.State {
	case StateRunning, StateStarting, StateStopping:
		return true
	case StateCreated:
		return task.Kind == TaskApp && createPublished(task)
	}
	return false
}

// infraDeletable is the one test of the states in which Delete ends an infra
// task with no confirmed exit: CREATED, and the stop such a Delete (or the
// fence after its task service's loss) began on one and did not finish, its
// caller having left before the end of the Front's run was recorded: STOPPING
// with KILL, its Create published and no Start. A started infra task is ended
// by Stop alone.
func infraDeletable(task *taskRecord) bool {
	switch task.State {
	case StateCreated:
		return true
	case StateStopping:
		return task.StopSignal == uint32(syscall.SIGKILL) && createPublished(task) && !startPublished(task)
	}
	return false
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

// poisonLocked marks the Manager poisoned. Every caller waiting for its
// record (a Create, a Start) is woken and fails, as on the Manager's close.
// The first call records why (manager.admission_closed): reason and err say
// what was wrong, stage where it was found.
func (m *Manager) poisonLocked(reason, stage string, err error) {
	first := !m.poisoned
	m.poisoned = true
	// Every Host's requests of its own, at once, before the record says admission is closed.
	m.front.hosts.banAll()
	if first {
		m.logAdmissionClosedLocked(reason, stage, err)
	}
	m.wakeAwaitedLocked(nil)
}

// recordAwaited reports that a caller waits on the task's record for its
// decision: a Create not yet decided, or an app task's Start that wrote its
// Initialize and is not yet decided.
func recordAwaited(task *taskRecord) bool {
	return !task.createClosed || task.Kind == TaskApp && task.InitializeIssued && !task.startClosed
}

// wakeAwaitedLocked is the one wake of the callers waiting on their records
// (recordAwaited), of the tasks on accepts (nil: every task): on poison, and
// when a Host's gate closes. Each looks at its record again in its own hold.
// A Start fails at once; a poisoned Manager fails a Create at once, while a
// Create whose record is still preparing waits on, as the table says, until
// the Host's exit batch, its caller, its owner, poison or close decides it.
func (m *Manager) wakeAwaitedLocked(on func(*taskRecord) bool) {
	for _, task := range m.tasks {
		if recordAwaited(task) && (on == nil || on(task)) {
			m.signalTaskLocked(task)
		}
	}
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

func (m *Manager) releaseReservationLocked(task *taskRecord) {
	if !task.Reservation {
		return
	}
	task.Reservation = false
	m.releaseGroupReservationLocked(task)
	m.releaseHostReservationLocked(task)
}

func (m *Manager) releaseGroupReservationLocked(task *taskRecord) {
	usage := m.groupUsage[task.Group]
	if usage.count > 0 {
		usage.count--
	}
	if usage.bytes >= task.HeapBytes {
		usage.bytes -= task.HeapBytes
	} else {
		usage.bytes = 0
	}
	m.setGroupUsageLocked(task.Group, usage)
}

func (m *Manager) releaseHostReservationLocked(task *taskRecord) {
	if task.Host.SpawnID == "" {
		return
	}
	usage := m.hostUsage[task.Host.SpawnID]
	if usage.count > 0 {
		usage.count--
	}
	if usage.bytes >= task.HeapBytes {
		usage.bytes -= task.HeapBytes
	} else {
		usage.bytes = 0
	}
	m.hostUsage[task.Host.SpawnID] = usage
}

func (m *Manager) markTerminalLocked(task *taskRecord, code int32, message string) {
	if taskExitConfirmed(task) {
		return
	}
	m.confirmExitLocked(task, Exit{Code: code, Message: message})
	m.setTaskLifecycleLocked(task, StateStopped, task.Finalized)
	task.UpdatedAt = task.Exit.ExitedAt
	m.signalTaskLocked(task)
}

func (m *Manager) signalTaskLocked(task *taskRecord) {
	if task.changed != nil {
		close(task.changed)
	}
	task.changed = make(chan struct{})
	m.markFrontLocked(task.SandboxID)
	if lifetime := m.sandboxLifetimes[task.SandboxID]; lifetime != nil {
		m.signalSandboxLocked(lifetime)
	}
}

func (m *Manager) activeOwnerLocked(sandbox string) *ownerCapability {
	for _, owner := range m.owners {
		if owner.sandbox == sandbox && !owner.expired && !leaseDone(owner.lease) {
			return owner
		}
	}
	return nil
}

func (m *Manager) watchOwnerLease(owner *ownerCapability) {
	defer owner.watcher.finish()
	watchCtx := owner.watcher.context(m)
	select {
	case <-owner.lease.Done():
	case <-watchCtx.Done():
		return
	}
	m.mu.Lock()
	if watchCtx.Err() != nil || m.poisoned {
		m.mu.Unlock()
		return
	}
	if m.owners[owner.session] == owner {
		owner.expired = true
		// Same-group admission waits for terminal evidence of the lost
		// owner's tasks, not forever: the task-service-loss fence clears it.
		if !m.sandboxSettledLocked(owner.sandbox) {
			m.fenceSandboxLocked(owner.sandbox)
		}
		if row := m.ownerRows[owner.session]; row != nil {
			row.Expired = true
		}
	}
	lifetime, process := m.sandboxLifetimes[owner.sandbox], owner.process
	m.mu.Unlock()
	if lifetime != nil && process.Role == rolerun.RoleTaskService && process.Validate() == nil && m.awaitTaskServiceRetirement(watchCtx, owner.sandbox, process, lifetime) {
		m.finishLostOwner(owner, lifetime, process)
	}
}

func (m *Manager) hasUnsettledChildrenLocked(sandbox string, infra hostproto.TaskKey) bool {
	for _, task := range m.sandboxTasks[sandbox] {
		if task.Key != infra && task.Kind == TaskApp && !task.Finalized {
			return true
		}
	}
	return false
}

func childrenTerminalLocked(m *Manager, sandbox string, infra hostproto.TaskKey) bool {
	for _, task := range m.sandboxTasks[sandbox] {
		if task.Key != infra && task.Kind == TaskApp && !taskExitConfirmed(task) {
			return false
		}
	}
	return true
}

func snapshotOf(task *taskRecord) Snapshot {
	snapshot := Snapshot{
		Key: task.Key, State: shownState(task), TaskKind: task.Kind, BundleDir: task.BundleDir, AnnotationFamily: task.AnnotationFamily,
		Stdout: task.Stdout, Stderr: task.Stderr, Terminal: task.Terminal,
		TaskPID: taskPID(task.Front), HostID: task.Host.SpawnID, HostPID: task.Host.PID, WorkerID: task.WorkerID,
	}
	if task.Exit != nil {
		exit := *task.Exit
		snapshot.Exit = &exit
	}
	return snapshot
}

func sequenceDigest(owner string, sequence uint64) string {
	data := []byte(owner + "\x00" + strconv.FormatUint(sequence, 10))
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

func sandboxTaskKey(sandbox, task string) string { return sandbox + "\x00" + task }

func (m *Manager) latestSequenceForTaskLocked(session, taskID string) uint64 {
	var sequence uint64
	for key, task := range m.byOwnerSequence {
		if key.session == session && task.Key.TaskID == taskID && key.sequence > sequence && !task.Finalized {
			sequence = key.sequence
		}
	}
	return sequence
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

func leaseDone(lease OwnerLease) bool {
	if lease == nil || lease.Done() == nil {
		return true
	}
	select {
	case <-lease.Done():
		return true
	default:
		return false
	}
}

func verifyPeer(peer launchsvc.PeerIdentity) error {
	if peer.PID <= 0 || peer.StartTimeTicks == 0 || peer.UID != uint32(os.Geteuid()) {
		return ErrInvalidOwner
	}
	start, uid, err := launchsvc.ProcessIdentityFromProc(peer.PID)
	if err != nil || start != peer.StartTimeTicks || uid != peer.UID {
		return ErrInvalidOwner
	}
	return nil
}

func stopContextError(ctx context.Context) error {
	if ctx == nil {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// deadlineUnixMS is the wire deadline of an Initialize or an Invoke asked with
// ctx: that of ctx, and at most manager.max_wire_deadline ahead, so its answer
// is due within a bounded time of its write (the Host client fails a
// connection whose request is still unanswered its time past the deadline, or
// past the end of the write if that came later).
func (m *Manager) deadlineUnixMS(ctx context.Context) int64 {
	limit := time.Now().Add(m.cfg.Times.MaxWireDeadline)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(limit) {
		return deadline.UnixMilli()
	}
	return limit.UnixMilli()
}

// errMaxTasksPerHost, errRSSAdmissionThreshold and errMemoryBudget are the
// typed refusals of a genuine capacity limit: each keeps the generic
// resource-exhausted classification for existing callers (api.Refusal.Is)
// while naming the exact admission limit that rejected the Create.
func errMaxTasksPerHost() error {
	return api.NewRefusal(api.ReasonMaxTasksPerHost, "", nil)
}

func errRSSAdmissionThreshold() error {
	return api.NewRefusal(api.ReasonRSSThreshold, "", nil)
}

func errMemoryBudget() error {
	return api.NewRefusal(api.ReasonMemoryBudget, "", nil)
}

// sandboxGroup resolves the sharing group of a sandbox: the group its
// sandbox's bootstrap computed under group_by, or else a group of its own
// named by the sandbox ID.
func (m *Manager) sandboxGroup(sandboxID string) (string, bool) {
	if group := m.assignedGroup(sandboxID); group != "" {
		return group, true
	}
	if !fsguard.ValidID(sandboxID) {
		return "", false
	}
	return sandboxID, true
}

// groupOf is sandboxGroup's group, or "" for a sandbox that is not admitted.
func (m *Manager) groupOf(sandboxID string) string {
	group, _ := m.sandboxGroup(sandboxID)
	return group
}
