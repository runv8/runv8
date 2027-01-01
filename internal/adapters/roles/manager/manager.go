package manager

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/adapters/task/criruntime"
)

var (
	ErrInvalidConfig = api.ErrInvalidConfig
	ErrTaskFinalized = api.ErrTaskFinalized
)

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

// errTaskGone: the task a handler retained was finalized and removed while the
// handler waited without m.mu. It never reaches a caller: Delete runs once more
// on it, and the deletion worker takes it as done.
var errTaskGone = errors.New("task finalized and removed meanwhile")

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
