// Package supervisor owns verified process identity, startup gating, cgroup
// fencing, and process-exit evidence for runv8 managed children.
package supervisor

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
	"github.com/runv8/runv8/internal/adapters/records/dedicatedjournal"
)

const (
	ProcessRecordKind = "supervisor-process"
	MaxStartupTimeout = 5 * time.Second
	MaxCleanupTimeout = 5 * time.Second
	readyByte         = byte('R')
	commitByte        = byte('C')
	spawnIDLength     = 32 // 128-bit random value encoded as lowercase hex
)

// The UIDs and GIDs systemd hands to units with DynamicUser=, its default
// range: each is taken back when its unit ends.
const (
	DynamicIDMin = 61184
	DynamicIDMax = 65519
)

// IsDynamicID reports whether id is one systemd hands to dynamic users.
func IsDynamicID(id int) bool { return id >= DynamicIDMin && id <= DynamicIDMax }

var (
	ErrInvalidConfig    = errors.New("invalid supervisor configuration")
	ErrInvalidProcess   = errors.New("invalid process configuration")
	ErrIdentityMismatch = errors.New("process identity does not match durable ownership")
	ErrUnknownProcess   = errors.New("process identity is unknown")
	ErrFenced           = errors.New("process identity is fenced")
	ErrNotLive          = errors.New("matching process identity is no longer live")
	ErrUncertainSpawn   = errors.New("spawn cleanup or identity commit is uncertain")
	ErrExitUnproven     = errors.New("process exit is not proven")
	ErrUnsupported      = errors.New("process supervision is unsupported on this platform")
	// ErrNotFound: the supervisor holds no record of the spawn ID.
	ErrNotFound = errors.New("record not found")
	// ErrCorrupt: a record contradicts itself or the state around it.
	ErrCorrupt = errors.New("record is corrupt")
	// ErrLivenessUnknown: a liveness check could not tell (a read failed
	// with EMFILE or EIO, a record did not parse, an absence the pidfd does
	// not confirm). It is no evidence either way.
	ErrLivenessUnknown = errors.New("could not tell whether the process is live")
)

var subjectIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// Role identifies the manager-owned process lifecycle being supervised.
type Role string

// ExecutableConfigError identifies the rejected child role and retains its
// filesystem error without printing the configured path.
type ExecutableConfigError struct {
	Role  Role
	cause error
}

func (e *ExecutableConfigError) Error() string {
	return "invalid supervisor configuration: executable allowlist is incomplete"
}

func (e *ExecutableConfigError) Is(target error) bool { return target == ErrInvalidConfig }
func (e *ExecutableConfigError) Unwrap() error        { return e.cause }

const (
	RoleHost Role = "host"
)

func (r Role) valid() bool {
	switch r {
	case RoleHost:
		return true
	default:
		return false
	}
}

// CgroupID is the identity of one cgroup directory, which a later cgroup of the
// same name does not have.
type CgroupID struct{ Device, Inode uint64 }

// Config contains trusted manager configuration. CgroupSubtree and RuntimeDir
// must already exist and be delegated/private; New never creates or chmods them.
type Config struct {
	ManagerBootID         string            `json:"manager_boot_id"`
	CgroupSubtree         string            `json:"cgroup_subtree"`
	RuntimeDir            string            `json:"runtime_dir"`
	Executables           map[Role]string   `json:"-"`
	WorkingDirectoryRoots map[Role][]string `json:"-"`
	HostMemoryMaxBytes    uint64            `json:"host_memory_max_bytes"`
	CleanupTimeout        time.Duration     `json:"cleanup_timeout"`
	// ConfiguredCgroupPath is the name supplied to the Manager. CgroupSubtree
	// is its canonical hierarchy path. Startup verifies both still name the
	// pinned cgroup before using it.
	ConfiguredCgroupPath    string `json:"-"`
	DelegatingUnitCgroup    string `json:"-"`
	RequireEmptySubtree     bool   `json:"-"`
	RequireNoCgroupChildren bool   `json:"-"`
	// EmptyingCgroups holds, by name, cgroups directly below CgroupSubtree that
	// an earlier run left and that the Manager is still emptying.
	// RejectUnknownPopulated, which drops the list, does not count one while its name is still the
	// directory of that identity. A spawn never takes one of these names: each
	// spawn names its cgroup after a new random ID.
	EmptyingCgroups map[string]CgroupID `json:"-"`
	// Diag receives the supervisor's lifecycle records; nil records nothing.
	Diag *diaglog.Writer `json:"-"`
	// ChildStderr is the children's stderr: the Manager's log destination,
	// passed as the same *os.File so that no goroutine copies it and a child
	// keeps it when the Manager ends. nil keeps /dev/null. So the Manager's
	// exit does not close its log stream: a pipe or stream reader sees EOF
	// only when the last child holding it exits.
	ChildStderr *os.File `json:"-"`
	// DedicatedJournal records every dedicated Host's start before it is made.
	// nil means this Supervisor starts no dedicated Host: SpawnDedicated
	// refuses with ErrInvalidConfig.
	DedicatedJournal *dedicatedjournal.Journal `json:"-"`
}

// ProcessConfig is one trusted role launch request. Resource cgroups, record
// names, and readiness descriptors are deliberately not caller-selectable.
type ProcessConfig struct {
	Role           Role          `json:"role"`
	SubjectID      string        `json:"subject_id"`
	Executable     string        `json:"executable"`
	Args           []string      `json:"args,omitempty"`
	Env            []string      `json:"-"`
	WorkingDir     string        `json:"working_dir"`
	StartupTimeout time.Duration `json:"startup_timeout"`
	// HostIdentity enables managed listeners and a non-root Host when set.
	// It is Spawn's alone.
	HostIdentity *HostIdentity `json:"-"`
	// DedicatedSockets is where SpawnDedicated binds the Host's listeners. It
	// is SpawnDedicated's alone, whose Host runs as a user systemd chooses.
	DedicatedSockets HostSockets `json:"-"`
}

// HostSockets are the paths of a Host's two listening sockets, both in one
// existing private directory.
type HostSockets struct{ Control, Invoke string }

// DedicatedPod is what the start of a dedicated Host needs of the Pod it runs
// in: the sandbox and the app task it serves, the Pod's cgroup and network
// namespace (the namespace by its identity too), and the limits its cgroup
// enforces. A dedicated Host needs all three limits: a Pod without a memory
// limit or a CPU quota is not placed on one, so a zero is refused with
// ErrInvalidConfig. The memory limit is in whole pages, the value the kernel
// keeps; the caller decides what a swap limit allows.
type DedicatedPod struct {
	Sandbox string
	Task    hostproto.TaskKey
	Target  podcgroup.Target
	// CPUQuotaMicros per CPUPeriodMicros is the CPU the unit may use.
	CPUQuotaMicros, CPUPeriodMicros uint64
	// MemoryBytes is the unit's memory limit, and no swap.
	MemoryBytes uint64
}

// HostIdentity describes the Host credentials and existing private socket paths.
type HostIdentity struct {
	UID, GID                    int
	ControlSocket, InvokeSocket string
}

// ProcessIdentity is the complete authority to observe or fence a process.
// PID without the remaining incarnation and cgroup fields is never sufficient.
type ProcessIdentity struct {
	SpawnID        string `json:"spawn_id"`
	Role           Role   `json:"role"`
	SubjectID      string `json:"subject_id"`
	PID            int    `json:"pid"`
	StartTimeTicks uint64 `json:"start_time_ticks"`
	ManagerBootID  string `json:"manager_boot_id"`
	CgroupPath     string `json:"cgroup_path"`
	CgroupDevice   uint64 `json:"cgroup_device"`
	CgroupInode    uint64 `json:"cgroup_inode"`
}

func (identity ProcessIdentity) Validate() error {
	if len(identity.SpawnID) != spawnIDLength || !isLowerHex(identity.SpawnID) ||
		!identity.Role.valid() || !subjectIDPattern.MatchString(identity.SubjectID) ||
		identity.PID <= 0 || identity.StartTimeTicks == 0 || identity.ManagerBootID == "" ||
		!validRelativeCgroupPath(identity.CgroupPath) || identity.CgroupInode == 0 {
		return ErrIdentityMismatch
	}
	return nil
}

// ProcessRecord is the supervisor's intent/identity/proof record of one
// process, by SpawnID. Its dump name is ProcessRecordKind.<SpawnID>.json.
type ProcessRecord struct {
	KernelBootID   string                `json:"kernel_boot_id,omitempty"`
	CgroupIdentity *podcgroup.CGIdentity `json:"cgroup_identity,omitempty"`
	SchemaVersion  uint32                `json:"schema_version"`
	SpawnID        string                `json:"spawn_id"`
	Role           Role                  `json:"role"`
	SubjectID      string                `json:"subject_id"`
	ManagerBootID  string                `json:"manager_boot_id"`
	CgroupPath     string                `json:"cgroup_path"`
	CgroupDevice   uint64                `json:"cgroup_device"`
	CgroupInode    uint64                `json:"cgroup_inode"`
	PID            int                   `json:"pid"`
	StartTimeTicks uint64                `json:"start_time_ticks"`
	State          RecordState           `json:"state"`
	ExitProof      *ProcessExitProof     `json:"exit_proof,omitempty"`
}

// ProcessRecordSchemaVersion is a clean break: older records do not contain
// the boot and opaque cgroup handle required to establish exit after removal.
const ProcessRecordSchemaVersion uint32 = 3

func (record ProcessRecord) Identity() ProcessIdentity {
	return ProcessIdentity{
		SpawnID: record.SpawnID, Role: record.Role, SubjectID: record.SubjectID,
		PID: record.PID, StartTimeTicks: record.StartTimeTicks,
		ManagerBootID: record.ManagerBootID, CgroupPath: record.CgroupPath,
		CgroupDevice: record.CgroupDevice, CgroupInode: record.CgroupInode,
	}
}

// RecordState is the lifecycle phase of a process record.
type RecordState string

const (
	StateIntent        RecordState = "intent"
	StateCommitted     RecordState = "committed"
	StateFenced        RecordState = "fenced"
	StateFailedRetired RecordState = "failed-retired"
	StateRetired       RecordState = "retired"
)

type ExitMethod string

const (
	ExitCgroupEmpty   ExitMethod = "cgroup-empty"
	ExitRemovedCgroup ExitMethod = "removed-cgroup"
	ExitOtherBoot     ExitMethod = "other-boot"
)

// ProcessExitProof is recorded only after the recorded incarnation is proven
// gone and its cgroup is emptied and removed, or its handle is stale on the
// same device. A different kernel boot proves every incarnation of the old
// boot gone. It is distinct from a leader-exit notification.
type ProcessExitProof struct {
	Method         ExitMethod `json:"method"`
	ObservedAt     time.Time  `json:"observed_at"`
	ManagerBootID  string     `json:"manager_boot_id"`
	Role           Role       `json:"role"`
	SubjectID      string     `json:"subject_id"`
	PID            int        `json:"pid"`
	StartTimeTicks uint64     `json:"start_time_ticks"`
	CgroupPath     string     `json:"cgroup_path"`
	CgroupDevice   uint64     `json:"cgroup_device"`
	CgroupInode    uint64     `json:"cgroup_inode"`
}

// Matches reports whether this exit proof is bound to the exact process
// identity tuple. It deliberately uses the same complete predicate as
// Supervisor's internal proof checks; it does not establish that the
// corresponding process record is in a terminal state.
func (proof ProcessExitProof) Matches(identity ProcessIdentity) bool {
	return (proof.Method == ExitCgroupEmpty || proof.Method == ExitRemovedCgroup || proof.Method == ExitOtherBoot) && !proof.ObservedAt.IsZero() &&
		proof.ManagerBootID == identity.ManagerBootID && proof.Role == identity.Role &&
		proof.SubjectID == identity.SubjectID && proof.PID == identity.PID &&
		proof.StartTimeTicks == identity.StartTimeTicks && proof.CgroupPath == identity.CgroupPath &&
		proof.CgroupDevice == identity.CgroupDevice && proof.CgroupInode == identity.CgroupInode
}

// Evidence is sealed to this package. Consumers must type-switch over the
// exported evidence records and validate the complete key/assignment.
type Evidence interface {
	isSupervisorEvidence()
}

// DestroyedAckEvidence is task-scoped worker proof. Its fields are private so
// the only ordinary constructor validates the full TaskKey binding.
type DestroyedAckEvidence struct {
	key hostproto.TaskKey
	ack hostproto.DestroyAck
}

func (DestroyedAckEvidence) isSupervisorEvidence()        {}
func (e DestroyedAckEvidence) TaskKey() hostproto.TaskKey { return e.key }
func (e DestroyedAckEvidence) Ack() hostproto.DestroyAck  { return e.ack }

// ProcessExitedEvidence is a supervisor-created exit proof for one
// exact managed process incarnation, regardless of role. The manager applies
// TaskKind/assignment policy before using it to terminalize a task.
type ProcessExitedEvidence struct {
	identity ProcessIdentity
	proof    ProcessExitProof
}

func (ProcessExitedEvidence) isSupervisorEvidence()       {}
func (e ProcessExitedEvidence) Identity() ProcessIdentity { return e.identity }
func (e ProcessExitedEvidence) Proof() ProcessExitProof   { return e.proof }

// Supervisor owns cgroup/pidfd state and its table of process records. Platform-specific
// implementations keep operational state behind this opaque value.
type Supervisor struct {
	state *supervisorState
}

// NewDestroyedAckEvidence validates a complete task key and matching ack before
// sealing it as supervisor evidence. Assignment validation remains manager-owned.
func NewDestroyedAckEvidence(key hostproto.TaskKey, ack hostproto.DestroyAck) (Evidence, error) {
	if err := key.Validate(); err != nil {
		return nil, fmt.Errorf("validate DestroyAck task key: %w", err)
	}
	if err := ack.Validate(); err != nil {
		return nil, fmt.Errorf("validate DestroyAck tuple: %w", err)
	}
	if ack.Key != key {
		return nil, fmt.Errorf("DestroyAck key mismatch: %w", hostproto.ErrInvalidRequest)
	}
	return DestroyedAckEvidence{key: key, ack: ack}, nil
}

func isLowerHex(value string) bool {
	for i := 0; i < len(value); i++ {
		if !(value[i] >= '0' && value[i] <= '9' || value[i] >= 'a' && value[i] <= 'f') {
			return false
		}
	}
	return true
}

func validRelativeCgroupPath(value string) bool {
	if value == "" || filepath.IsAbs(value) || filepath.Clean(value) != value || value == "." || value == ".." {
		return false
	}
	for _, part := range strings.Split(value, string(filepath.Separator)) {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}
