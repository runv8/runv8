package manager

import (
	"context"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/node/state"
)

const maxInvokeCorrelations = 65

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
	InvokeCorrelations    state.InvokeCorrelations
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

func sandboxTaskKey(sandbox, task string) string { return sandbox + "\x00" + task }
