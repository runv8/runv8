package manager

import (
	"github.com/runv8/runv8/internal/adapters/hostlink/grant"
	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/task/criruntime"

	"context"
	"os"
	"time"

	"github.com/runv8/runv8/internal/adapters/bootstrap/launchsvc"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/settings/timing"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// Sentinels shared with the management API live in internal/adapters/task/api; these are the
// same values, so errors.Is matches across the boundary.
var (
	ErrAlreadyExists      = api.ErrAlreadyExists
	ErrFailedPrecondition = api.ErrFailedPrecondition
	ErrStaleGeneration    = api.ErrStaleGeneration
	ErrUnknownTask        = api.ErrUnknownTask
	ErrInvalidOwner       = api.ErrInvalidOwner
	ErrOwnerLeaseExpired  = api.ErrOwnerLeaseExpired
	ErrResourceExhausted  = api.ErrResourceExhausted
	ErrResultUnknown      = api.ErrResultUnknown
	ErrManagerNotReady    = api.ErrManagerNotReady
	ErrUncertainCleanup   = api.ErrUncertainCleanup
	ErrInvalidTaskKind    = api.ErrInvalidTaskKind
	ErrTaskNotStopped     = api.ErrTaskNotStopped

	// Classified Initialize/Invoke outcomes.
	ErrInitializeFailed            = api.ErrInitializeFailed
	ErrInitializeDeadlineExceeded  = api.ErrInitializeDeadlineExceeded
	ErrInvokeQueueDeadlineExceeded = api.ErrInvokeQueueDeadlineExceeded
	ErrInvokeDeadlineExceeded      = api.ErrInvokeDeadlineExceeded
	ErrInvokeWaitExceeded          = api.ErrInvokeWaitExceeded
	ErrInvokeJSException           = api.ErrInvokeJSException
	ErrInvokeInvalidResult         = api.ErrInvokeInvalidResult
	ErrInvokeResultTooLarge        = api.ErrInvokeResultTooLarge
	ErrInvokeOutOfMemory           = api.ErrInvokeOutOfMemory
	ErrInvokeUnsupportedImport     = api.ErrInvokeUnsupportedImport

	// Explicit admission rejections.
	ErrMaxTasksPerHost       = api.ErrMaxTasksPerHost
	ErrRSSAdmissionThreshold = api.ErrRSSAdmissionThreshold

	// The supervisor's values, so that errors.Is matches its answers too.
	ErrNotFound = supervisor.ErrNotFound
	ErrCorrupt  = supervisor.ErrCorrupt
)

// TaskKind is established by the trusted task service/bundle adapter and checked by
// the manager against the authenticated sandbox connection.
type TaskKind string

const (
	TaskInfra TaskKind = "infra"
	TaskApp   TaskKind = "app"
)

// FrontIdentity names a sandbox's Front: a run inside the Manager.
type FrontIdentity = rolerun.Identity

type State string

const (
	StateCreated  State = "CREATED"
	StateStarting State = "STARTING"
	StateRunning  State = "RUNNING"
	StateStopping State = "STOPPING"
	StateFencing  State = "FENCING"
	StateStopped  State = "STOPPED"
	StateDeleted  State = "DELETED"
)

type Exit struct {
	Code      int32     `json:"code"`
	Message   string    `json:"message,omitempty"`
	ExitedAt  time.Time `json:"exited_at"`
	Confirmed bool      `json:"confirmed"`
	// LogSeq is the number of the task's last console record, when the
	// Host's acknowledgment of its end gave it; nil when no evidence did.
	LogSeq *uint64 `json:"log_seq,omitempty"`
}

type OwnerLease interface {
	Done() <-chan struct{}
}

type TaskServiceIdentity struct {
	Peer    launchsvc.PeerIdentity
	Lease   OwnerLease
	Process rolerun.Identity
	// HeldAll reports that each task of keys has a client's Wait under way at
	// the task service on a connection that has not been hung up. It is called
	// with Manager.mu held. Nil: the task service cannot tell.
	HeldAll func(keys []api.TaskKey) bool
}

// Owner is both registration metadata and an opaque in-process capability.
// The private capability field is intentionally omitted from JSON encodings.
type Owner struct {
	Session   string `json:"session"`
	BootID    string `json:"boot_id"`
	SandboxID string `json:"sandbox_id"`
	cap       *ownerCapability
}

type CreateRequest struct {
	OwnerSession   string            `json:"owner_session"`
	CreateSequence uint64            `json:"create_sequence"`
	TaskID         string            `json:"task_id"`
	SandboxID      string            `json:"sandbox_id"`
	BundleDir      string            `json:"bundle_dir"`
	TaskKind       TaskKind          `json:"task_kind"`
	BundleDigest   string            `json:"bundle_digest"`
	CodeUTF8       string            `json:"code_utf8"`
	Env            map[string]string `json:"env,omitempty"`
	Bindings       *bundle.Bindings  `json:"bindings,omitempty"`
	HeapBytes      uint64            `json:"heap_bytes"`
	SharingGroup   string            `json:"sharing_group,omitempty"`
	Stdout         string            `json:"stdout,omitempty"`
	Stderr         string            `json:"stderr,omitempty"`
	Terminal       bool              `json:"terminal"`
	// Bundle-backed adapter tasks require both fields. An inline module Create
	// with no BundleDir retains the original runtime API representation.
	BundleIdentity   *api.BundleIdentity `json:"bundle_identity,omitempty"`
	AnnotationFamily string              `json:"annotation_family,omitempty"`
}

type InvokeRequest struct {
	Key            hostproto.TaskKey `json:"key"`
	InvokeSequence uint64            `json:"invoke_sequence"`
	RequestID      string            `json:"request_id"`
	InputJSON      string            `json:"input_json"`
	DeadlineUnixMS int64             `json:"deadline_unix_ms"`
}

type StopRequest struct {
	Signal         uint32 `json:"signal"`
	DeadlineUnixMS *int64 `json:"deadline_unix_ms,omitempty"`
}

type Snapshot struct {
	Key              hostproto.TaskKey `json:"key"`
	State            State             `json:"state"`
	TaskKind         TaskKind          `json:"task_kind"`
	BundleDir        string            `json:"bundle_dir"`
	AnnotationFamily string            `json:"annotation_family,omitempty"`
	Stdout           string            `json:"stdout,omitempty"`
	Stderr           string            `json:"stderr,omitempty"`
	Terminal         bool              `json:"terminal"`
	TaskPID          int               `json:"task_pid"`
	HostID           string            `json:"host_id,omitempty"`
	HostPID          int               `json:"host_pid,omitempty"`
	WorkerID         uint16            `json:"worker_id,omitempty"`
	Exit             *Exit             `json:"exit,omitempty"`
}

type HostPool interface {
	// ReadyForGroup starts the group's Host: a shared one, or (host.Pod set) a
	// dedicated one in the Pod's own cgroup with the Pod's limits.
	ReadyForGroup(ctx context.Context, sharingGroup string, host hostpool.GroupHost) (supervisor.ProcessIdentity, hostpool.Backend, error)
	CheckReadyBinding(ctx context.Context, sharingGroup string, identity supervisor.ProcessIdentity, backend hostpool.Backend) (hostpool.ReadyBindingCheck, error)
	hostpool.ReceiptPool
	hostpool.RSSSampler
	GroupHostHeld(group string) bool
	WithGroupsHeld(f func(held func(group string) bool))
	DumpRecords(put func(kind, id string, value any), inner func())
	// HostIncarnation, GroupIncarnation and ReleaseIncarnation find and drop
	// the pool entry of one Host incarnation (host_end.go).
	HostIncarnation(spawnID string) (group string, identity supervisor.ProcessIdentity, backend hostpool.Backend, ok bool)
	GroupIncarnation(group string) (identity supervisor.ProcessIdentity, hostID string, backend hostpool.Backend, ok bool)
	ReleaseIncarnation(group, spawnID, hostID string)
	// CleanupExitedHostSockets and RetireFailedStart remove what an ended Host
	// left, after its pool entry was released: the endpoints of one whose
	// process exit is proven and acknowledged, and the directory and records of
	// a failed start that left no process.
	CleanupExitedHostSockets(identity supervisor.ProcessIdentity, proof supervisor.ProcessExitProof) error
	RetireFailedStart(ctx context.Context, hostID string) error
	// CleanupLeftDirectories removes what failed dedicated starts left, for
	// which the pool holds no entry any more.
	CleanupLeftDirectories(ctx context.Context)
	// HostEvents receives the events of the Hosts the pool started.
	HostEvents() *hostpool.EventPumps
}

type SandboxResolver interface {
	// SetHandlers installs what is called of the Fronts: failed once a Front
	// has ended (OnFrontFailure), and ending by a Front's run as it ends
	// (OnFrontEnding).
	SetHandlers(failed func(context.Context, FrontIdentity) error, ending func(FrontIdentity) <-chan struct{}) error
	// SetInvoke installs the call that answers the Fronts' requests
	// (DirectFrontInvoke).
	SetInvoke(func(ctx context.Context, sandboxID, requestID, inputJSON string) (output hostproto.InvokeResult, release func(), code, message string)) error
	Ensure(ctx context.Context, sandboxID string, pod *podcgroup.Target) (FrontIdentity, error)
	Resolve(ctx context.Context, sandboxID string) (FrontIdentity, error)
	Stop(ctx context.Context, sandboxID string) error
	Release(ctx context.Context, sandboxID string) error
	ForgetRetired(ctx context.Context, identity FrontIdentity) error
	// RetiredIdentity returns the latest Front a Release ended for the
	// sandbox, until ForgetRetired removes it.
	RetiredIdentity(sandboxID string) (FrontIdentity, bool)
	// DumpRecords gives the Front mappings and retirements to put, then runs
	// during, all under the Registry's lock.
	DumpRecords(put func(kind, id string, value any), during func())
}

var _ HostPool = (*hostpool.Pool)(nil)

type ProcessSupervisor interface {
	// RejectUnknownPopulated fails if a cgroup under the supervisor's subtree
	// still holds a process this Manager did not start.
	RejectUnknownPopulated(context.Context) error
	Fence(ctx context.Context, identity supervisor.ProcessIdentity) (supervisor.Evidence, error)
	CheckLive(ctx context.Context, identity supervisor.ProcessIdentity) error
	// CheckHostNoSwap is local read-only admission, never exit evidence.
	CheckHostNoSwap(ctx context.Context, identity supervisor.ProcessIdentity) error
	AcknowledgeExit(ctx context.Context, identity supervisor.ProcessIdentity, evidence supervisor.ProcessExitedEvidence) error
	ForgetFailedRetired(ctx context.Context, process supervisor.ProcessRecord) error
	// SettleFailedSpawn fences a spawn by its ID from the Supervisor's own
	// record: a committed one as Fence does, one that committed no process
	// by emptying and removing its cgroup (nil evidence).
	SettleFailedSpawn(ctx context.Context, spawnID string) (supervisor.Evidence, error)
	ForgetRetired(ctx context.Context, identity supervisor.ProcessIdentity) error
	// Process returns a copy of the supervisor's record of spawnID, or
	// ErrNotFound.
	Process(spawnID string) (supervisor.ProcessRecord, error)
}

type BudgetLimits struct {
	CommonHostCostBytes uint64
	// TaskHeapLimitBytes is an app task's heap: what the Manager reserves for
	// it on the Host and what its isolate is given.
	TaskHeapLimitBytes         uint64
	MaxTasksPerHost            uint16
	RSSAdmissionThresholdBytes uint64
}

type Config struct {
	BootID string
	// GroupBy is the widest set of Pods that may share a Host (see Decide): ""
	// or "pod", "node", "namespace", "image". A Manager behind a Gateway does
	// not decide and takes the Decision it is handed.
	GroupBy string
	// BundleRoots are trusted roots of startup bundles besides RuntimeDir, such
	// as a container runtime's storage (bundleUnderTrustedRoot).
	BundleRoots []string
	// ExitNotices tells the container runtime of the exits it would not learn
	// of; nil when it needs none.
	ExitNotices        criruntime.ExitNotices
	HostMemoryMaxBytes uint64
	Limits             BudgetLimits
	// Fetch is what each Host is started with of fetch().
	Fetch hostpool.FetchLimits
	// BindingLimits checks declarations. HostBindings starts each Host with the
	// limits for reading those bindings.
	BindingLimits         bundle.BindingLimits
	HostBindings          hostpool.BindingLimits
	RuntimeDir            string
	TaskServiceRuntimeDir string
	ManagerSocket         string
	StartupTimeout        time.Duration
	DeadDeleteTimeout     time.Duration
	AbandonedSandboxAfter time.Duration
	// Times are the command's, those in force: the deadlines of a request and of
	// the end of a container; none has a default here.
	Times timing.Times
	// ManagerResponseBytes limits Invoke output held for HTTP delivery in this
	// process. Zero uses DefaultManagerResponseBytes.
	ManagerResponseBytes int64
	// Handlers says which runtime handlers' Pods this Manager takes at
	// bootstrap; the zero value is the shared handler alone.
	Handlers Handlers
	// DedicatedOpen, if set, says whether the record of dedicated Hosts is
	// open. Until it is, a Manager of HandlersBoth takes the shared handler
	// alone. It is asked at every bootstrap and must not wait.
	DedicatedOpen func() bool
	// Diag is the process's log writer (production observability); nil
	// records nothing.
	Diag *diaglog.Writer
}

type PodCgroupController interface {
	Resolve(context.Context, string, string) (podcgroup.Target, error)
	// NodeLimits reads the limits the node sets on the ancestors of Pod
	// slices; an error is a reading that could not be made.
	NodeLimits(context.Context) ([]podcgroup.NodeRestriction, error)
	// KeepCpuset makes sure the parent of a Pod's slice keeps the cpuset
	// controller enabled for it; on an error it names the parent ("pods",
	// "burstable" or "besteffort").
	KeepCpuset(ctx context.Context, cgroupsPath, parent string) (string, error)
}

// Egress passes a Pod's listening socket to the Host that then accepts on it, and carries the
// fetch() of the Hosts' Workers modules. No method waits.
type Egress interface {
	// Road opens and serves the road of a Host, if it is not already.
	Road(host RoadOpener)
	// Front says which app of the sandbox's Pod, on which Host, the socket of the sandbox's
	// Front is for: the one a Host has prepared or runs, with the Front's run, the Host's spawn
	// ID and the word of the Host's table that names the app's tasks. A nil Host says there is
	// no such app.
	Front(sandboxID, runID, spawnID string, key hostproto.TaskKey, host RoadOpener, slot int)
	// HostExited is the proof that a Host has exited.
	HostExited(spawnID string)
	// FrontEnding is the end of the Front of that run, told before its listener closes. The
	// channel it returns is closed once no Host has its socket; a nil one says that none has.
	FrontEnding(sandboxID, runID string) <-chan struct{}
	// TaskEnded closes what is left of a task's requests.
	TaskEnded(key hostproto.TaskKey)
}

// RoadOpener is a Host's client, which makes its road once, fails with it, and has the table of
// words the Host reads.
type RoadOpener = interface {
	OpenRoad() (*os.File, error)
	RoadLost(cause error)
	Grants() (*grant.Table, error)
	Banned() <-chan struct{}
}

type Dependencies struct {
	// Egress has the roads to the Hosts, by which the Pods' sockets and the Hosts' fetch() go.
	// Nil: the Fronts accept every request themselves.
	Egress     Egress
	Hosts      HostPool
	Sandboxes  SandboxResolver
	Supervisor ProcessSupervisor
	PodCgroups PodCgroupController
	// Runs is the table of the in-process role runs (TaskServices and
	// Fronts); TaskServices starts a sandbox's TaskService as one of them.
	Runs         *rolerun.Runner
	TaskServices TaskServiceStarter
	// GatewayAssignments is present only for a Gateway-backed manager.
	GatewayAssignments GatewayAssignments
	// AcquireGatewayPublicationLock excludes address publication during resource removal.
	// A nil callback means the Manager does not serve Gateway assignments.
	AcquireGatewayPublicationLock func(context.Context, string) (Hold, error)
	// PublishGatewayTaskServiceDirectory requires the sandbox publication lock.
	PublishGatewayTaskServiceDirectory func(string) (fsguard.Pin, fsguard.Pin, fsguard.Pin, error)
	// LockGatewayTaskDirectoryAuthority requires publication and ended writers.
	LockGatewayTaskDirectoryAuthority func(string) (Hold, error)
	// ReleaseGatewayAssignment retires a sandbox's assignment after its final
	// resources are forgotten, and with it the directory, records and lock file
	// the assignment owned. It takes the publication lock itself, within ctx. It
	// must tolerate retries, including after success.
	ReleaseGatewayAssignment func(ctx context.Context, sandboxID string) error
	// ConfirmGatewayDelete fixes the answer of a task's confirmed Delete in the
	// Gateway's records and returns the answer that stands: the first one
	// written for the task, else answer. ownerSession and sequence are those of
	// the task's Create; nothing is written unless the task is the latest one
	// the assignment made from the bundle. With ErrAnswerUnrecordable answer
	// stands as well. Nil for a Manager without a Gateway.
	ConfirmGatewayDelete func(sandboxID, taskID, bundleDir string, identity api.BundleIdentity, ownerSession string, sequence uint64, answer api.DeleteDeadResponse) (api.DeleteDeadResponse, error)
}

// GatewayAssignments checks the current slot, and keeps for its assignment what
// has happened to the sandbox's task bundles, locally and promptly. It must not
// call back into the manager or acquire a manager lock.
type GatewayAssignments interface {
	Matches(sandboxID, assignmentID, gatewayGeneration string) bool
	// NoteTaskCreate notes that the owner session's Create of sequence made a
	// task from the bundle, and NoteTaskDelete that a Delete of an app task
	// made from it is recorded.
	NoteTaskCreate(sandboxID, taskID, bundleDir string, identity bundle.Identity, ownerSession string, sequence uint64)
	NoteTaskDelete(sandboxID, taskID, bundleDir string, identity bundle.Identity)
	// TaskBundleClosed reports that the assignment takes no further Create of
	// the bundle.
	TaskBundleClosed(sandboxID, taskID, bundleDir string, identity bundle.Identity) bool
}

// TaskServiceStarter starts one sandbox's TaskService inside the Manager. It
// returns the run's handle once the TaskService serves, or an error when the
// start's context ends or the TaskService fails. The error does not wait for
// the TaskService: a run that failed to start may still be running, marked
// stopping, in the Runner's table, where Stop or the Runner's shutdown ends it.
type TaskServiceStarter interface {
	StartTaskService(ctx context.Context, start TaskServiceStart) (*rolerun.Handle, error)
}

// TaskServiceStart is what the Manager decides about a TaskService it starts.
type TaskServiceStart struct {
	// SocketRuntimeDir holds the published TaskService socket and rootfs probe.
	SocketRuntimeDir string
	SandboxID        string
	BundleDir        string
	Debug            bool
	Dedicated        bool
}

// ContextWithOwner attaches an opaque capability returned by RegisterOwner to
// the manager-side request context. Callers cannot construct it from IDs alone.
func ContextWithOwner(ctx context.Context, owner Owner) context.Context {
	if ctx == nil || owner.cap == nil {
		return ctx
	}
	return context.WithValue(ctx, ownerContextKey{}, owner.cap)
}

// Hold is what a dependency gives out while a lock or a claim is held; Release
// gives it back. A concrete type behind it releases without waiting.
type Hold interface{ Release() }

// noHold holds nothing.
type noHold struct{}

func (noHold) Release() {}
