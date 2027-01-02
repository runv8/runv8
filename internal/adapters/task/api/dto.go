package api

import (
	"time"

	bundle "github.com/runv8/runv8/internal/adapters/oci"
)

// Generation identifies one creation of a task by one owner session of one
// runtime boot.
type Generation struct {
	BootID         string `json:"boot_id"`
	OwnerSession   string `json:"owner_session"`
	CreateSequence uint64 `json:"create_sequence"`
}

// TaskKey identifies one task generation.
type TaskKey struct {
	TaskID     string     `json:"task_id"`
	Generation Generation `json:"generation"`
}

// TaskKind distinguishes a Pod sandbox's infra task from its app tasks. It is
// a Pod/adapter concept, not one of the runtime's own.
type TaskKind string

const (
	TaskInfra TaskKind = "infra"
	TaskApp   TaskKind = "app"
)

// State is a task's lifecycle state.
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

// Exit is a task's exit. ExitedAt uses encoding/json's time.Time encoding
// (RFC 3339 with nanoseconds and the original offset).
type Exit struct {
	Code      int32     `json:"code"`
	ExitedAt  time.Time `json:"exited_at"`
	Confirmed bool      `json:"confirmed"`
	// LogSeq is the number of the task's last console record when the
	// evidence of its end gave it; nil when it did not.
	LogSeq *uint64 `json:"log_seq,omitempty"`
}

// Snapshot is the State and LookupTask result. TaskPID is the task PID the
// container runtime sees: the Manager's own PID for a task with a Front, else
// zero. AnnotationFamily names the runtime whose bundle the task was created
// from.
type Snapshot struct {
	Key              TaskKey  `json:"key"`
	State            State    `json:"state"`
	TaskKind         TaskKind `json:"task_kind"`
	BundleDir        string   `json:"bundle_dir"`
	AnnotationFamily string   `json:"annotation_family,omitempty"`
	Stdout           string   `json:"stdout,omitempty"`
	Stderr           string   `json:"stderr,omitempty"`
	Terminal         bool     `json:"terminal"`
	TaskPID          int      `json:"task_pid"`
	HostID           string   `json:"host_id,omitempty"`
	HostPID          int      `json:"host_pid,omitempty"`
	WorkerID         uint16   `json:"worker_id,omitempty"`
	Exit             *Exit    `json:"exit,omitempty"`
}

// BundleFileIdentity is the statx identity read from a pinned bundle file.
// Birth time is mandatory at the filesystem reader, including when it is zero.
type BundleFileIdentity struct {
	Device       uint64 `json:"device"`
	Inode        uint64 `json:"inode"`
	BirthSeconds int64  `json:"birth_seconds"`
	BirthNanos   uint32 `json:"birth_nanos"`
}

// BundleIdentity covers the directory and the exact config bytes parsed at Create.
// It is independent of the application module digest.
type BundleIdentity struct {
	Directory    BundleFileIdentity `json:"directory"`
	Config       BundleFileIdentity `json:"config"`
	ConfigSHA256 string             `json:"config_sha256"`
}

// Created is the result of a Create: the generation of the task and the task
// PID its runtime is told.
type Created struct {
	Generation Generation `json:"generation"`
	TaskPID    int        `json:"task_pid"`
}

// CreateRequest is the Create payload; its result is a Created.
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
	// Bindings are the volumes an app reads through env, nil when it has none.
	Bindings     *bundle.Bindings `json:"bindings,omitempty"`
	HeapBytes    uint64           `json:"heap_bytes"`
	SharingGroup string           `json:"sharing_group,omitempty"`
	Stdout       string           `json:"stdout,omitempty"`
	Stderr       string           `json:"stderr,omitempty"`
	Terminal     bool             `json:"terminal"`
	// Bundle-backed adapter tasks require both fields. An inline module Create
	// with no BundleDir retains the original runtime API representation.
	BundleIdentity   *BundleIdentity `json:"bundle_identity,omitempty"`
	AnnotationFamily string          `json:"annotation_family,omitempty"`
}

// StopRequest is the client-side Stop argument; StopTaskRequest is the
// request the Manager receives.
type StopRequest struct {
	Signal         uint32 `json:"signal"`
	DeadlineUnixMS *int64 `json:"deadline_unix_ms,omitempty"`
}

// StopTaskRequest is the Stop payload.
type StopTaskRequest struct {
	Key            TaskKey `json:"key"`
	Signal         uint32  `json:"signal"`
	DeadlineUnixMS *int64  `json:"deadline_unix_ms,omitempty"`
}

// WaitTaskRequest optionally bounds the wait at the Manager. A key-only
// request waits for exit or cancellation.
type WaitTaskRequest struct {
	Key            TaskKey `json:"key"`
	DeadlineUnixMS *int64  `json:"deadline_unix_ms,omitempty"`
}

// TaskKeyRequest is the payload of Start, State, Stats, Delete and
// FinalizeTask.
type TaskKeyRequest struct {
	Key TaskKey `json:"key"`
}

// LookupTaskRequest is the LookupTask payload.
type LookupTaskRequest struct {
	TaskID string `json:"task_id"`
}

// AbortCreateRequest is the AbortCreate payload.
type AbortCreateRequest struct {
	OwnerSession   string `json:"owner_session"`
	CreateSequence uint64 `json:"create_sequence"`
	TaskID         string `json:"task_id"`
}

// EmptyResult is the result of methods that return no value.
type EmptyResult struct{}

// LogLevel is the stream a log line belongs to.
type LogLevel string

const (
	LogStdout LogLevel = "stdout"
	LogStderr LogLevel = "stderr"
)

// Adapter DTOs: Pod and task service concepts, not the runtime's own.

// OwnerRegistration is the RegisterOwner result.
type OwnerRegistration struct {
	Session   string `json:"session"`
	BootID    string `json:"boot_id"`
	SandboxID string `json:"sandbox_id"`
}

// BootstrapEnsureTaskServiceRequest is the BootstrapEnsureTaskService payload.
type BootstrapEnsureTaskServiceRequest struct {
	SandboxID string `json:"sandbox_id"`
	BundleDir string `json:"bundle_dir"`
	// LogLevel is the launcher's log level for the managed task service it starts:
	// absent for INFO, "debug" for DEBUG.
	LogLevel string `json:"log_level,omitempty"`
	// RuntimeHandler is the containerd runtime handler that started the
	// launcher, from the launcher's executable name.
	RuntimeHandler      string `json:"runtime_handler,omitempty"`
	GatewayAssignmentID string `json:"gateway_assignment_id,omitempty"`
	GatewayGeneration   string `json:"gateway_generation,omitempty"`
}

// BootstrapEnsureTaskServiceResponse is the BootstrapEnsureTaskService result.
type BootstrapEnsureTaskServiceResponse struct {
	Address string `json:"address"`
	// LogLevel is the level of the managed task service that serves: absent for
	// INFO, "debug" for DEBUG. A task service that already runs keeps its level.
	LogLevel  string `json:"log_level,omitempty"`
	Placed    bool   `json:"placed,omitempty"`
	SocketDev uint64 `json:"socket_dev,omitempty"`
	SocketIno uint64 `json:"socket_ino,omitempty"`
}

// DeleteDeadRequest identifies a CLI delete by its pinned configuration.
// The sandbox comes from annotations; TaskID is the launcher's -id.
type DeleteDeadRequest struct {
	SandboxID           string         `json:"sandbox_id"`
	TaskID              string         `json:"task_id"`
	BundleIdentity      BundleIdentity `json:"bundle_identity"`
	GatewayAssignmentID string         `json:"gateway_assignment_id,omitempty"`
	GatewayGeneration   string         `json:"gateway_generation,omitempty"`
	// BundleDir is the launcher's bundle directory, normalized. The placement
	// Manager finds the task's claim by it; a Manager that serves tasks itself
	// refuses the Delete of a task made from another directory, and takes a
	// request without one, which an earlier release's launcher sends to it.
	BundleDir string `json:"bundle_dir,omitempty"`
}

// DeleteDeadResponse repeats an evidenced exit and the historical sandbox PID.
type DeleteDeadResponse struct {
	Exit       Exit `json:"exit"`
	SandboxPID int  `json:"sandbox_pid"`
}

// TaskServiceContactRequest reports an authenticated CRI transport. The
// sandbox and task service incarnation come from the registered capability, never a
// caller-supplied sandbox ID. StreamID is zero for connect/disconnect.
type TaskServiceContactRequest struct {
	ConnectionID string `json:"connection_id"`
	Phase        string `json:"phase"`
	StreamID     uint32 `json:"stream_id"`
}

// PublishTaskServiceSocketRequest is the PublishTaskServiceSocket payload.
type PublishTaskServiceSocketRequest struct {
	Address string `json:"address"`
	Device  uint64 `json:"device"`
	Inode   uint64 `json:"inode"`
}

// ClearTaskServiceSocketRequest is the ClearTaskServiceSocket payload.
type ClearTaskServiceSocketRequest struct {
	ExpectedIdentity RunIdentity `json:"expected_identity"`
	Device           uint64      `json:"device"`
	Inode            uint64      `json:"inode"`
}

// BeginTaskServiceSocketRetirementRequest carries the absolute time at which the
// caller stops waiting for this Begin. It only bounds the call: the Manager
// decides the retirement deadline and returns it in the record. SandboxEnding
// says that the runtime is shutting the sandbox's own ID down.
type BeginTaskServiceSocketRetirementRequest struct {
	DeadlineUnixNanos int64 `json:"deadline_unix_nanos"`
	SandboxEnding     bool  `json:"sandbox_ending,omitempty"`
}

// TaskServiceSocketRecord is the result of BeginTaskServiceSocketRetirement.
type TaskServiceSocketRecord struct {
	Identity          RunIdentity `json:"identity"`
	Address           string      `json:"address"`
	Device            uint64      `json:"device"`
	Inode             uint64      `json:"inode"`
	Retiring          bool        `json:"retiring"`
	ManagerRetires    bool        `json:"manager_retires,omitempty"` // Begin only: Manager owns the unlink after exit proof.
	DeadlineUnixNanos int64       `json:"deadline_unix_nanos,omitempty"`
	Deadline          time.Time   `json:"-"` // Preserves the accepted monotonic deadline in-process.
}

// TaskServiceRetirementOutcome retains the actual in-process Begin answer.
type TaskServiceRetirementOutcome struct {
	Record     TaskServiceSocketRecord
	Err        error
	Definitive bool
}

// Role is the in-process role of a run.
type Role string

const RoleTaskService Role = "task_service"

// RunIdentity identifies one run of a sandbox's TaskService inside the
// Manager.
type RunIdentity struct {
	RunID         string `json:"run_id"`
	Role          Role   `json:"role"`
	SubjectID     string `json:"subject_id"`
	ManagerBootID string `json:"manager_boot_id"`
}
