package diag

import (
	"errors"
	"regexp"
	"strings"
	"time"

	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// ID names an identifier field. Only values the
// contract declares not secret go there, and only when they pass ValidID and
// the length limit; otherwise the field is "invalid" with its length.
type ID uint8

const (
	IDTask ID = iota
	IDSandbox
	IDContainer
	IDGroup
	IDReq
	IDHostReq
	IDSandboxIncarnation
	idStrings // string identifiers above, numeric below
)

// Numeric identifiers. NumCreateSeq and NumHostStart encode the full uint64
// bit pattern passed to SetNum.
type NumID uint8

const (
	NumCreateSeq NumID = iota
	NumHostPID
	NumHostStart
	NumSubjectPID
	NumSubjectStart
	NumConn
	NumSeq
	NumPeerPID
	NumPeerStart
	NumAttempt
	NumDecisionSeq
	NumPeerUID
	NumHandlerSeq
	numIDs
)

// The keys of the identifiers, in their fixed order: task, create_seq,
// sandbox, sandbox_incarnation, container, group, host_pid, host_start, subject_pid,
// subject_start, req, conn, seq, peer_pid, peer_start, attempt, host_req, decision_seq, peer_uid, handler_seq.
var idKeys = [idStrings]string{"task", "sandbox", "container", "group", "req", "host_req", "sandbox_incarnation"}
var numKeys = [numIDs]string{"create_seq", "host_pid", "host_start", "subject_pid", "subject_start", "conn", "seq",
	"peer_pid", "peer_start", "attempt", "decision_seq", "peer_uid", "handler_seq"}

type idSlot struct {
	str bool
	idx uint8
}

var idOrder = []idSlot{{true, uint8(IDTask)}, {false, uint8(NumCreateSeq)}, {true, uint8(IDSandbox)}, {true, uint8(IDSandboxIncarnation)},
	{true, uint8(IDContainer)}, {true, uint8(IDGroup)}, {false, uint8(NumHostPID)}, {false, uint8(NumHostStart)},
	{false, uint8(NumSubjectPID)}, {false, uint8(NumSubjectStart)}, {true, uint8(IDReq)}, {false, uint8(NumConn)},
	{false, uint8(NumSeq)}, {false, uint8(NumPeerPID)}, {false, uint8(NumPeerStart)}, {false, uint8(NumAttempt)},
	{true, uint8(IDHostReq)}, {false, uint8(NumDecisionSeq)}, {false, uint8(NumPeerUID)}, {false, uint8(NumHandlerSeq)}}

// Field names an event field: a number, schema vocabulary value, or bounded
// public profile-field metadata.
type Field uint8

const (
	FieldCount Field = iota + 1
	FieldLimit
	FieldExitCode
	FieldSignal
	FieldInvokeSeq
	FieldWritten
	FieldDroppedRate
	FieldDroppedQueue
	FieldDroppedWrite
	FieldQueueHighWater
	FieldLineMax
	FieldWorkers
	FieldTotal // task_service.log_dropped: the cumulative count
	FieldExitSeconds
	FieldExitNanos
	FieldDelta // task_service.log_dropped: total minus the total of the last report
	FieldLen   // the length of an invalid identifier
	// value fields (strings of a fixed vocabulary)
	FieldErrno
	FieldStage
	FieldPhase
	FieldMode
	FieldMethod
	FieldRole
	FieldClass
	FieldType
	FieldOption
	FieldCode
	FieldLevel
	FieldDest
	FieldReplayed
	FieldCallKind
	FieldWrite
	FieldCause
	FieldComplete
	FieldRunning
	FieldSource
	FieldState
	FieldTarget
	FieldResource
	FieldLifetimePresent
	FieldAbandoned
	FieldRetiring
	FieldRetirementPhase
	// A bounded public profile field name plus the fixed word "refused".
	// Names include operator-public config member/map keys, never their
	// associated values, an error message or a filesystem path.
	FieldProfileRefusal
	FieldBytes // number of bytes read or written for a frame
	FieldMatched
	FieldLogsDelivered
	FieldLogsDropped
	FieldConnectionFailures
	FieldGoroutines
	FieldOutcome
	FieldCgroupDevice
	FieldCgroupInode
	FieldBlocker
	FieldHostHeld
	// A Pod refused on its limits: the declared memory limit and, when that is
	// too small, the least one the Manager takes, in bytes, and the CPU limit
	// as a quota per period, in microseconds.
	FieldMemoryLimit
	FieldMemoryNeeded
	FieldCPUQuota
	FieldCPUPeriod
	// The sandbox annotation that does not tell a Pod's limits.
	FieldAnnotation
	// A limit the node sets on an ancestor of Pod slices: the slice and the
	// cgroup file (the value goes in limit).
	FieldSlice
	FieldCgroupFile
	// The memory of a shared Host in force, in bytes.
	FieldHostMemory
	// The settings a Manager runs with: the SHA-256, in hex, of the content of
	// its config file or of the copy it read, and the keys of the values not at
	// their defaults, comma separated.
	FieldConfigSHA256
	FieldConfigChanged
	numFields
)

var fieldKeys = [numFields]string{"", "count", "limit", "exit_code", "signal", "invoke_seq", "written", "dropped_rate",
	"dropped_queue", "dropped_write", "queue_hw", "line_max", "workers", "total", "exit_seconds", "exit_nanos", "delta", "len", "errno", "stage", "phase", "mode", "method",
	"role", "class", "type", "option", "code", "log_level", "dest", "replayed", "call_kind", "write", "cause", "complete", "running", "source", "state", "target", "resource",
	"lifetime_present", "abandoned", "retiring", "retirement_phase", "profile_refusal", "bytes", "matched",
	"logs_delivered", "logs_dropped", "connection_failures", "goroutines", "outcome", "cgroup_device", "cgroup_inode",
	"blocker", "host_held", "memory_limit", "memory_needed", "cpu_quota", "cpu_period", "annotation", "slice", "cgroup_file", "host_memory", "config_sha256", "config_changed"}

func (f Field) numeric() bool {
	return f >= FieldCount && f <= FieldLen || f == FieldBytes ||
		f >= FieldLogsDelivered && f <= FieldGoroutines || f >= FieldCgroupDevice && f <= FieldCgroupInode ||
		f >= FieldMemoryLimit && f <= FieldCPUPeriod || f == FieldHostMemory
}

// Vocabularies of the value fields. A value outside its vocabulary is written
// as "invalid".
var fieldValues = map[Field]map[string]bool{
	FieldLifetimePresent: set("true", "false"),
	FieldMatched:         set("true"),
	FieldAbandoned:       set("true", "false"),
	FieldRetiring:        set("true", "false"),
	FieldHostHeld:        set("true", "false"),
	FieldBlocker:         set("poisoned", "permanent_reason", "create_in_flight", "host_held", "sandbox_retiring", "app_unsettled", "sandbox_fencing", ""),
	FieldRetirementPhase: set("none", "cleanup", "pruning", "forgetting"),
	FieldResource: set("runtime_cgroup", "host_control_socket", "host_invoke_socket", "task_service_socket",
		// What a dedicated Host's user was kept out of (spawn.failed).
		"gate_executable", "host_executable", "host_working_directory"),
	FieldSource:  set("cli", "task_service", "abandoned", "bundle_gone", "manager", "host_pool", "supervisor", "front_registry"),
	FieldOutcome: set("failed", "unknown_outcome", "not_written", "stream_failed"),
	FieldState:   set("UNKNOWN", "CREATED", "RUNNING", "STOPPED", "PAUSED", "PAUSING"),
	FieldTarget:  set("task", "exec"),
	FieldStage: set("admitted", "dispatched", "handed", "written", "cancel_written", "intent_recorded", "confirmed", "reading",
		"bootstrap", "validate", "publish", "received", "live_check", "write", "handler_started", "handler_done", "manager_call",
		"intent", "cgroup", "exec", "commit", "ready", "config_sent", "commit_sent", "ready_received",
		"reserve", "placement", "prepare", "wait", "initialize", "queue", "execution", "cleanup",
		"fence", "record_exit_batch", "settle_exit_tasks", "complete_exit_batch", "ack_exit",
		"lock", "fence_sent", "exit_proven", "batch_decided", "acked", "sockets_cleaned", "released", "receipt_forgotten",
		"asked", "forget_sent", "exit_committed", "forgotten", "finalized",
		// An app task's end: an End written, a receipt checked, and the
		// record's states a request waits in.
		"end_sent", "receipt", "open", "preparing", "prepared", "live", "ending", "ended", "settled",
		// Where a task service's start failed (taskservice.ManagedError).
		"args", "bundle", "register", "bind", "serve",
		// Where a dedicated Host's start failed: its unit's submission and
		// commit (supervisor.SpawnDedicated); "chdir" where its working
		// directory could not be entered.
		"start", "chdir",
		// A refused Create's stages (api.Stage*) that no list above has.
		api.StageAdmission, api.StageBeforeHost, api.StageBeforePrepare, api.StageDispatch),
	FieldPhase: set("create_intent", "assigned", "prepare_issued", "start_issued", "started", "invoke_issued",
		"invoke_completed", "invoke_unknown", "invoke_nonterminal_error", "stop_intent", "terminal", "deleted", "finalized"),
	// FieldMode: "service", or the end a task.end wanted.
	FieldMode: set("service", "term", "kill"),
	FieldMethod: set("spawn", "cgroup-empty", "removed-cgroup", "other-boot", "cgroup.kill", "pidfd_send_signal", "Kill", "Delete", "State", "Wait",
		"Prepare", "Initialize", "Invoke", "End", "Forget", "Stats",
		"Create", "Start", "Stop", "Shutdown", "Pids", "Pause", "Resume", "Checkpoint", "Exec", "ResizePty", "CloseIO", "Update", "Connect"),
	FieldRole:  set("host", "front", "task_service"),
	FieldClass: classes,
	FieldOption: set("-namespace", "-id", "-address", "-publish-binary", "-bundle", "-debug", "start", "delete", "invalid",
		"--recover-only", "--debug", "--manager-ready-fd", "--runtime-dir", "--manager-socket", "--supervisor-cgroup-subtree", "--supervisor-cgroup-fd",
		"--gateway", "--placement", "--gateway-scope", "--dedicated", "--dedicated-host-user",
		"--cgroup-driver", "--cgroup-root", "--policy-file", "--host-executable", "--host-user",
		"--host-memory-max-bytes", "--worker-count", "--log", "--log-format", "--bundle-roots", "--stdio-roots", "--rootfs-roots", "--crio-exits-dir",
		"--dead-delete-timeout", "--abandoned-sandbox-after", "--host-startup-budget", "--config-file"),
	FieldCode:     nil, // api codes, checked by validCode
	FieldLevel:    set("DEBUG", "INFO"),
	FieldDest:     set("stderr", "file"),
	FieldReplayed: set("true", "false"),
	FieldCallKind: set("work", "control", "wait", "snapshot", "cancel", "event"),
	// host_call.done: what the call observed of its request's write when it
	// returned (written, not_written: definitely not written, unknown).
	FieldWrite: set("written", "not_written", "unknown"),
	// task_service.log_dropped: why console records were not written
	// (out_of_order: a number not after the last one taken; no_log: lost
	// records whose report no FIFO took); complete=false
	// on an exit report taken before every counter source stopped, with the
	// sources still running.
	// (absent, unparsable: why a sandbox annotation does not tell a Pod's
	// limits)
	FieldCause: set("no_entry", "no_sink", "sink_closed", "out_of_order", "no_log", "absent", "unparsable"),
	FieldAnnotation: set("io.kubernetes.cri.sandbox-memory", "io.kubernetes.cri.sandbox-cpu-quota",
		"io.kubernetes.cri.sandbox-cpu-period", "io.kubernetes.cri.sandbox-cpu-shares",
		"pod-linux-resources.crio.io"),
	FieldSlice:      set("pods", "burstable", "besteffort"),
	FieldCgroupFile: set("cpuset.cpus", "cpu.max", "memory.max", "memory.high"),
	FieldComplete:   set("false"),
	FieldRunning: set("manager", "forwarder", "reporter", "manager,forwarder", "manager,reporter", "forwarder,reporter",
		"manager,forwarder,reporter"),
}

var (
	errnoPattern = regexp.MustCompile(`^E[A-Z0-9]{1,15}$`)
	typePattern  = regexp.MustCompile(`^[A-Za-z0-9_.*\[\]]{1,64}$`)
	// policyKeyPattern is the form of a policy key the Manager
	// refuses by name in option; it names any other key "invalid".
	policyKeyPattern    = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	codePattern         = regexp.MustCompile(`^[A-Za-z][A-Za-z_]{1,40}$`)
	profileFieldPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]*(\[[0-9]+\])*(\.[A-Za-z_][A-Za-z0-9_-]*(\[[0-9]+\])*)*( [A-Za-z_][A-Za-z0-9_.-]*)?$`)
)

// configKey is the form of a key inside an object of the config file, named with
// the object's: in option, and in the list of config_changed.
const configKey = `(host|container|fetch|bindings|diagnostics|kubelet|request|http|manager|placement|transport)\.[a-z][a-z0-9_]{0,63}`

var (
	configKeyPattern  = regexp.MustCompile(`^` + configKey + `$`)
	configKeysPattern = regexp.MustCompile(`^` + configKey + `(,` + configKey + `)*$`)
	sha256Pattern     = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// ValidPolicyKey reports whether a policy file key has the form the Manager
// names in a refusal's option field.
func ValidPolicyKey(key string) bool {
	return policyKeyPattern.MatchString(key)
}

const maxProfileFieldBytes = 256
const genericProfileRefusal = "unsupported OCI profile field refused"

func validProfileField(field string) bool {
	return len(field) <= maxProfileFieldBytes && profileFieldPattern.MatchString(field)
}

func validValue(f Field, value string) bool {
	switch f {
	case FieldErrno:
		return errnoPattern.MatchString(value)
	case FieldType:
		return typePattern.MatchString(value)
	case FieldOption:
		return fieldValues[f][value] || policyKeyPattern.MatchString(value) || configKeyPattern.MatchString(value)
	case FieldCode:
		return codePattern.MatchString(value)
	case FieldProfileRefusal:
		return value == genericProfileRefusal || strings.HasSuffix(value, " refused") && validProfileField(strings.TrimSuffix(value, " refused"))
	case FieldConfigSHA256:
		return sha256Pattern.MatchString(value)
	case FieldConfigChanged:
		return configKeysPattern.MatchString(value)
	}
	return fieldValues[f][value]
}

// MaxFields is the number of event fields one record holds.
const MaxFields = 8

type fieldValue struct {
	key Field
	num int64
	str string
}

// Record is one log record before encoding. Build it with the setters; a
// value that the schema does not allow is replaced when it is set, so a
// Record never refers to a caller's string other than a copy of a validated
// identifier.
type Record struct {
	Level Level
	// Component overrides the writer's component, for a part of a process
	// that is a component of its own (the supervisor in the Manager).
	Component string
	Event     string
	Op        string
	Result    string
	Reason    string
	Scope     string
	Next      string
	DurUS     int64
	HasDur    bool
	Truncated bool

	ids                [idStrings]string
	idLens             [idStrings]int32
	nums               [numIDs]int64
	hasNum             [numIDs]bool
	fields             [MaxFields]fieldValue
	nfields            uint8
	ts                 time.Time
	taskServiceSummary *TaskServiceSummary
}

// New returns a record of the given level and event.
func New(level Level, event string) Record {
	return Record{Level: level, Event: event}
}

// Set sets the string identifier id. A value that is not ValidID is kept only
// as "invalid" and its length.
func (r *Record) Set(id ID, value string) *Record {
	if id >= idStrings || value == "" {
		return r
	}
	if api.ValidID(value) {
		r.ids[id] = strings.Clone(value)
		r.idLens[id] = 0
	} else {
		r.ids[id] = "invalid"
		r.idLens[id] = int32(min(len(value), 1<<30))
	}
	return r
}

// SetNum sets the numeric identifier id.
func (r *Record) SetNum(id NumID, value int64) *Record {
	if id < numIDs {
		r.nums[id], r.hasNum[id] = value, true
	}
	return r
}

// Int adds a numeric event field.
func (r *Record) Int(f Field, value int64) *Record {
	if !f.numeric() || int(r.nfields) >= MaxFields {
		return r
	}
	r.fields[r.nfields] = fieldValue{key: f, num: value}
	r.nfields++
	return r
}

// Str adds a value allowed by that field's vocabulary or structural grammar;
// a value outside it is "invalid". It never accepts arbitrary error text.
func (r *Record) Str(f Field, value string) *Record {
	if f.numeric() || f == 0 || f >= numFields || int(r.nfields) >= MaxFields {
		return r
	}
	if !validValue(f, value) {
		value = "invalid"
	} else if f == FieldErrno || f == FieldType || f == FieldCode || f == FieldProfileRefusal || f == FieldOption ||
		f == FieldConfigSHA256 || f == FieldConfigChanged {
		value = strings.Clone(value)
	}
	r.fields[r.nfields] = fieldValue{key: f, str: value}
	r.nfields++
	return r
}

// ProfileRefusalText is the refusal clause of a public profile field name, as
// ProfileRefusal writes it: the name and the fixed word "refused", or fixed
// generic text when the name is not a bounded public field name.
func ProfileRefusalText(field string) string {
	if !validProfileField(field) {
		return genericProfileRefusal
	}
	return field + " refused"
}

// ProfileRefusal preserves a typed public field name in one refusal clause.
// Callers must pass the separately extracted field, not err.Error(). Unsafe
// or overlong names use fixed text without retaining the caller's string.
func (r *Record) ProfileRefusal(field string) *Record {
	if !validProfileField(field) {
		return r.Str(FieldProfileRefusal, genericProfileRefusal)
	}
	return r.Str(FieldProfileRefusal, field+" refused")
}

// PodLimits names, for a Pod refused on its limits, the declared limits and
// their values, with the least memory limit taken when its own is too small, or
// the annotation that does not tell and why. Any other error adds nothing.
func (r *Record) PodLimits(err error) *Record {
	var declared bundle.PodLimitsDeclared
	var required bundle.PodLimitsRequired
	var unknown bundle.PodLimitsUnknown
	switch {
	case errors.As(err, &required):
		declared = bundle.PodLimitsDeclared{MemoryBytes: required.MemoryBytes, CPUQuota: required.CPUQuota, CPUPeriod: required.CPUPeriod}
		fallthrough
	case errors.As(err, &declared):
		if declared.MemoryBytes > 0 {
			r.Int(FieldMemoryLimit, declared.MemoryBytes)
		}
		if required.NeededBytes > 0 {
			r.Int(FieldMemoryNeeded, int64(required.NeededBytes))
		}
		if declared.CPUQuota > 0 {
			r.Int(FieldCPUQuota, declared.CPUQuota).Int(FieldCPUPeriod, declared.CPUPeriod)
		}
	case errors.As(err, &unknown):
		r.Str(FieldAnnotation, unknown.Annotation).Str(FieldCause, unknown.Cause)
	}
	return r
}

// Dur sets dur_us from d.
func (r *Record) Dur(d time.Duration) *Record {
	r.DurUS, r.HasDur = d.Microseconds(), true
	return r
}

// Stamp sets the record's time; the writer stamps it at emit.
func (r *Record) Stamp(t time.Time) { r.ts = t }

// Sanitize replaces the common string keys that are not in their vocabulary
// with "invalid". The writer calls it at emit, so that a queued record refers
// only to schema constants and bounded copies of validated public metadata.
func (r *Record) Sanitize() {
	if !r.Level.Valid() {
		r.Level = LevelError
	}
	if r.Component != "" && !components[r.Component] {
		r.Component = ""
	}
	if !events[r.Event] {
		r.Event = "invalid"
	}
	r.Op = vocab(r.Op, validOp)
	r.Result = vocab(r.Result, func(v string) bool { return results[v] })
	r.Reason = vocab(r.Reason, func(v string) bool { return reasons[v] })
	r.Scope = vocab(r.Scope, func(v string) bool { return scopes[v] })
	r.Next = vocab(r.Next, func(v string) bool { return nexts[v] })
}

func vocab(value string, ok func(string) bool) string {
	if value == "" || ok(value) {
		return value
	}
	return "invalid"
}

// Ops are the API and wire methods and the fixed internal operations.
// execute, connection and read are the Host's.
var internalOps = set("Invoke", "prepare", "initialize", "invoke", "end", "forget", "stats",
	"start", "delete", "ready", "stop", "spawn", "fence", "acknowledge", "retire", "bootstrap", "write",
	"exit", "execute", "connection", "read", "unknown")

func validOp(value string) bool {
	return internalOps[value] || api.CallKindForMethod(value) != 0
}

// Header is the per-process part of every record.
type Header struct {
	Component string
	Build     string
	Proc      string
	PID       int
}
