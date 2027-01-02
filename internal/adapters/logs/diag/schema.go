// Package diag is the product contract of runv8's log records: the schema value, the keys in their fixed order,
// the levels, the components, the event list, the reason codes, the error
// classes and the encoder. It has no goroutine and does no I/O; the
// per-process writer is internal/adapters/logs/diaglog.
//
// Every output is built from this fixed schema: each field is allowed by
// name and kind, there is no free-text message field, and no value of a
// secret kind can reach a field.
package diag

import "github.com/runv8/runv8/internal/adapters/task/api"

// Schema is the value of the `schema` key. A new revision is made for an
// incompatible change; a field never gets a new meaning.
const Schema = "runv8.diag/1"

// RecordSchema is the SchemaVersion of the Manager's and the Host pool's dump
// rows.
const RecordSchema = uint32(1)

// MaxLine is the bound of one record, including its newline.
const MaxLine = 4096

// Level is a record's level.
type Level uint8

const (
	LevelDebug Level = iota + 1
	LevelInfo
	LevelWarn
	LevelError
)

// String is the level's name in a record.
func (l Level) String() string {
	switch l {
	case LevelDebug:
		return "DEBUG"
	case LevelInfo:
		return "INFO"
	case LevelWarn:
		return "WARN"
	case LevelError:
		return "ERROR"
	}
	return "invalid"
}

// Valid reports whether l is one of the four levels.
func (l Level) Valid() bool { return l >= LevelDebug && l <= LevelError }

// Components.
const (
	ComponentManager     = "manager"
	ComponentSupervisor  = "supervisor"
	ComponentHost        = "host"
	ComponentLauncher    = "launcher"
	ComponentTaskService = "task_service"
)

var components = set(ComponentManager, ComponentSupervisor, ComponentHost, ComponentLauncher, ComponentTaskService)

// Results.
const (
	ResultOK      = "ok"
	ResultRefused = "refused"
	ResultFailed  = "failed"
	ResultExpired = "expired"
	ResultLost    = "lost"
	ResultUnknown = "unknown"
)

// Scopes, for WARN and ERROR.
const (
	ScopeProcess = "process"
	ScopeHost    = "host"
	ScopeGroup   = "group"
	ScopeSandbox = "sandbox"
	ScopeTask    = "task"
	// ScopeService is a whole managed task service (task_service.log_dropped).
	ScopeService = "service"
	// ScopeIdle is a group close that doubts nothing: its Host has no
	// consumer left and is retired (group.fence_set).
	ScopeIdle = "idle"
)

// Next actions, for WARN and ERROR. NextRetry says that trying again can
// succeed, not who tries: a later request, or a retry of the program's own.
const (
	NextRetry          = "retry"
	NextNone           = "none"
	NextOperator       = "operator"
	NextUnknownOutcome = "unknown_outcome"
)

var (
	results = set(ResultOK, ResultRefused, ResultFailed, ResultExpired, ResultLost, ResultUnknown)
	scopes  = set(ScopeProcess, ScopeHost, ScopeGroup, ScopeSandbox, ScopeTask, ScopeService, ScopeIdle)
	nexts   = set(NextRetry, NextNone, NextOperator, NextUnknownOutcome)
)

// Event names.
const (
	EventDiagDropped = "diag.dropped"
	EventDiagSummary = "diag.summary"
	// EventDiagProcFallback says that proc was not chosen at random.
	EventDiagProcFallback = "diag.proc_fallback"

	EventManagerStart       = "manager.start"
	EventManagerReady       = "manager.ready"
	EventManagerStopBegin   = "manager.stop_begin"
	EventManagerStopEnd     = "manager.stop_end"
	EventManagerExit        = "manager.exit"
	EventManagerLogFallback = "manager.log_fallback"
	// EventManagerOptionValueUnused: a value of option was taken but is not
	// used; reason says why.
	EventManagerOptionValueUnused = "manager.option_value_unused"
	// EventManagerAdmissionClosed: the Manager found that it can no longer
	// trust its records and takes no more work until it is restarted. Written
	// once, for the first cause: reason and class say what was wrong, stage
	// where it was found.
	EventManagerAdmissionClosed = "manager.admission_closed"

	EventTaskServiceCall    = "task_service.call"
	EventTaskServiceHandler = "task_service.handler"
	EventTaskCreated        = "task.created"
	EventTaskStartFailed    = "task.start_failed"
	EventTaskPhase          = "task.phase"
	EventTaskExitSettled    = "task.exit_settled"
	EventTaskExitFileFailed = "task.exit_file_failed"
	// EventTaskExitFileRepeated: the exit file of one container was exchanged
	// count times for the same exit.
	EventTaskExitFileRepeated  = "task.exit_file_repeated"
	EventTaskStop              = "task.stop"
	EventTaskRetired           = "task.retired"
	EventTaskDeleteRequested   = "task.delete_requested"
	EventTaskTombstoneRecorded = "task.tombstone_recorded"
	EventTaskDeleteAnswered    = "task.delete_answered"
	EventTaskDeleteStoreFailed = "task.delete_store_failed"
	EventSandboxRetired        = "sandbox.retired"
	EventTaskDeleteRefused     = "task.delete_refused"
	// EventTaskEnd: an app task's end reached a checkpoint (stage); reason is
	// its cause and mode the end wanted.
	EventTaskEnd = "task.end"
	// EventTaskEndFailed: a step of a task's end did not complete; next is
	// retry when the call was set to be asked again, none otherwise. An end
	// overdue or the Host's own end can come before that, and has its own
	// record. Logged when its failure changes.
	EventTaskEndFailed = "task.end_failed"
	// EventTaskEndWaiting: a request that waits for a task's end answered
	// before the end completed; once for each thing the end waits for.
	EventTaskEndWaiting       = "task.end_waiting"
	EventSandboxRecordsPruned = "sandbox.records_pruned"

	EventHostCallWritten  = "host_call.written"
	EventHostCallDone     = "host_call.done"
	EventHostExitRecorded = "host.exit_recorded"
	EventHostExitReturn   = "host.exit_returned"
	EventHostExitFailed   = "host.exit_failed"
	// EventHostRetired: the Host of an ended group was fenced and released.
	EventHostRetired = "host.retired"

	EventAuthRefused      = "auth.refused"
	EventAdmissionRefused = "admission.refused"
	EventGroupFenceSet    = "group.fence_set"
	EventGroupFenceClear  = "group.fence_cleared"
	// EventGroupBlocked: a closed group stays closed; field blocker names the
	// first condition of the reopen rule that holds it.
	EventGroupBlocked = "group.blocked"
	// EventSandboxRetirementBegun: a sandbox retirement row entered (it
	// leaves with sandbox.retired).
	EventSandboxRetirementBegun = "sandbox.retirement_begun"
	// EventHostLossReleased: the loss path's release of the group's pool
	// entry; result refused means the entry was not this Host's.
	EventHostLossReleased = "host.loss_released"

	EventRPCStage                     = "rpc.stage"
	EventRPCDone                      = "rpc.done"
	EventRPCCall                      = "rpc.call"
	EventRPCNotSubmitted              = "rpc.not_submitted"
	EventRPCPartialWrite              = "rpc.partial_write"
	EventRPCCallerEnded               = "rpc.caller_ended"
	EventRPCLateAnswer                = "rpc.late_answer"
	EventRPCResponseRejected          = "rpc.response_rejected"
	EventRPCWriteFailed               = "rpc.write_failed"
	EventRPCInternal                  = "rpc.internal"
	EventTaskServiceManagerRegistered = "manager.registered"
	EventTaskServiceManagerOpened     = "manager.connection_opened"
	EventTaskServiceManagerLost       = "manager.connection_lost"

	EventSpawnIntent           = "spawn.intent"
	EventSpawnStarted          = "spawn.started"
	EventSpawnCommitted        = "spawn.committed"
	EventSpawnReady            = "spawn.ready"
	EventSpawnGate             = "spawn.gate"
	EventSpawnFailed           = "spawn.failed"
	EventDeadlineExpired       = "deadline.expired"
	EventProcessExitProven     = "process.exit_proven"
	EventProcessExitAcked      = "process.exit_acked"
	EventProcessExitObserved   = "process.exit_observed"
	EventProcessExitUnexpected = "process.exit_unexpected"

	EventProcessKillSent      = "process.kill_sent"
	EventCgroupEmptyConfirmed = "cgroup.empty_confirmed"
	EventCgroupNotEmpty       = "cgroup.not_empty"
	EventExitUnconfirmed      = "exit.unconfirmed"
	EventSocketRetired        = "socket.retired"

	// A run of an in-process role (TaskService or Front) started or ended.
	EventRoleStarted = "role.started"
	EventRoleEnded   = "role.ended"
	// A Front, or the Host that accepts for it, could not accept a connection
	// for want of a file descriptor. It goes on trying. At most once a minute
	// for each; count is the failures since its previous record. A Host also
	// writes it, with reason serve_failed, for a failure that ends the socket.
	EventFrontAcceptFailed = "front.accept_failed"

	// A limit the node sets on an ancestor of Pod slices, read once: modules
	// run in shared Hosts outside the Pod slices and are not held to it.
	EventNodeLimitNotHeld = "node.limit_not_held_by_modules"
	// The parent of a Pod's slice could not be made to keep the cpuset
	// controller enabled for its Pod slices; kubelet may replace runv8 Pods
	// there while Pods come and go.
	EventNodeCpusetNotKept = "node.cpuset_not_kept"
	// The bundle of certificate authorities the node trusts cannot be read, so
	// that a new https: connection of a Host's fetch() fails; class and errno
	// say what was wrong. Once for each Host, until it is read again.
	EventNodeRootsUnreadable = "node.roots_unreadable"
	// What a Host checks the peers of its new https: connections against from now on:
	// source node or built_in; count certificate authorities of the node's
	// bundle, and left_out those left out as they could not be read as
	// certificates. Of a bundle that is not PEM all through both are 0.
	EventFetchRoots            = "fetch.roots"
	EventLauncherStart         = "launcher.start"
	EventLauncherDelete        = "launcher.delete"
	EventLauncherLevelKept     = "launcher.level_kept"
	EventLauncherStage         = "launcher.stage"
	EventTaskServiceStart      = "task_service.start"
	EventTaskServiceReady      = "task_service.ready"
	EventTaskServiceLogDropped = "task_service.log_dropped"
	EventTaskServiceSummary    = "task_service.summary"

	EventHostExit                = "host.exit"
	EventHostStart               = "host.start"
	EventHostReady               = "host.ready"
	EventHostStop                = "host.stop"
	EventHostConfigRefused       = "host.config_refused"
	EventHostConnectionClosed    = "host.connection_closed"
	EventHostConnectionLost      = "host.connection_lost"
	EventHostSummary             = "host.summary"
	EventHostCallForget          = "host_call.forget"
	EventWorkerPanic             = "worker.panic"
	EventHeapLimitReached        = "heap.limit_reached"
	EventIsolateCreated          = "isolate.created"
	EventIsolateDestroyed        = "isolate.destroyed"
	EventInvokeEntered           = "invoke.entered"
	EventInvokeExited            = "invoke.exited"
	EventInvokeRejected          = "invoke.rejected"
	EventExecutionTimeoutClaimed = "execution.timeout_claimed"
	EventExecutionKilled         = "execution.killed"
	EventWireRequest             = "wire.request"
	EventWireResponse            = "wire.response"
	EventWireViolation           = "wire.violation"

	EventTaskServiceStdioOpenFailed = "stdio.open_failed"
	EventTaskServiceWaitLimit       = "wait.limit_reached"

	// V8 refused the code cache of the Host's Workers globals, which its
	// isolates compile without one from then on. At most once for each Host.
	EventHostCodeCacheRefused = "host.code_cache_refused"
)

var events = set(EventDiagDropped, EventDiagSummary, EventDiagProcFallback, EventManagerStart, EventManagerReady,
	EventManagerStopBegin, EventManagerStopEnd, EventManagerExit, EventManagerLogFallback,
	EventTaskCreated, EventTaskStartFailed, EventTaskPhase, EventTaskExitSettled, EventTaskExitFileFailed, EventTaskExitFileRepeated,
	EventTaskServiceCall, EventTaskServiceHandler, EventTaskStop, EventTaskRetired, EventTaskDeleteRequested, EventTaskTombstoneRecorded, EventTaskDeleteAnswered, EventTaskDeleteStoreFailed, EventSandboxRetired, EventHostCallWritten, EventHostCallDone, EventHostExitRecorded, EventHostExitReturn, EventHostExitFailed, EventHostRetired,
	EventAuthRefused, EventAdmissionRefused, EventGroupFenceSet, EventGroupFenceClear, EventGroupBlocked, EventSandboxRetirementBegun, EventHostLossReleased, EventRPCStage, EventRPCDone,
	EventRPCCall, EventRPCNotSubmitted, EventRPCPartialWrite, EventRPCCallerEnded, EventRPCLateAnswer, EventRPCResponseRejected,
	EventTaskServiceManagerRegistered, EventTaskServiceManagerOpened, EventTaskServiceManagerLost,
	EventRPCWriteFailed, EventRPCInternal, EventSpawnIntent, EventSpawnStarted, EventSpawnCommitted, EventSpawnReady, EventSpawnGate,
	EventSpawnFailed, EventDeadlineExpired, EventProcessExitProven, EventProcessExitAcked, EventProcessExitObserved, EventProcessExitUnexpected,
	EventProcessKillSent, EventCgroupEmptyConfirmed, EventCgroupNotEmpty, EventExitUnconfirmed, EventSocketRetired,
	EventLauncherStart, EventLauncherDelete, EventLauncherLevelKept, EventLauncherStage, EventTaskServiceStart, EventTaskServiceReady, EventTaskServiceSummary,
	EventHostStart, EventHostReady, EventHostStop, EventHostConfigRefused, EventHostConnectionClosed, EventHostConnectionLost,
	EventHostSummary, EventHostCallForget, EventIsolateCreated, EventIsolateDestroyed, EventInvokeEntered, EventInvokeExited,
	EventInvokeRejected, EventExecutionTimeoutClaimed, EventExecutionKilled, EventWireViolation,
	EventHostExit, EventWorkerPanic, EventHeapLimitReached, EventWireRequest, EventWireResponse, EventTaskServiceLogDropped, EventTaskServiceStdioOpenFailed, EventTaskServiceWaitLimit, EventTaskDeleteRefused, EventTaskEnd, EventTaskEndFailed, EventTaskEndWaiting, EventSandboxRecordsPruned, EventRoleStarted, EventRoleEnded, EventFrontAcceptFailed, EventNodeLimitNotHeld, EventNodeCpusetNotKept, EventManagerAdmissionClosed, EventNodeRootsUnreadable, EventFetchRoots, EventManagerOptionValueUnused, EventHostCodeCacheRefused)

// Reason codes. A reason is a stable code from this fixed vocabulary.
var reasons = set(
	// writer
	"proc_fallback",
	// start and exit stages of the Manager
	"args", "config_file", "writer_lock", "policy_file", "start_empty", "boot_id", "supervisor_init", "hostpool_init", "front_init",
	"recovery", "socket_owner", "ipc_bind", "activation_bind", "serve", "log_open", "bundle_filesystems", "pod_cgroup_init",
	"runtime_lock",
	// manager.option_value_unused: dedicated Hosts run as dynamic users.
	"dynamic_user",
	// Supervisor deadlines.
	"deadline",
	// Classified Manager operation answers.
	api.CodeDeadlineExceeded, api.CodeInitializeFailed, api.CodeInitializeDeadlineExceeded,
	api.CodeInvokeQueueDeadlineExceeded, api.CodeInvokeDeadlineExceeded, api.CodeInvokeWaitExceeded,
	// admission
	"max_tasks_per_host", "rss_threshold", "group_closed", "resource_exhausted", "host_noswap_unavailable",
	"host_exited", "host_start_failed", "host_refused", "host_busy", "host_call_not_sent", "host_prepare_failed", "host_full",
	// a refused Create's closed reasons (api.Reason*) that no earlier list has
	api.ReasonHostStartAbandoned, api.ReasonMemoryBudget, api.ReasonManagerNotReady, api.ReasonProtocolError, api.ReasonInternalError,
	api.ReasonPodCgroupInvalid, api.ReasonPodCgroupConfig, api.ReasonPodCgroupOutsideRoot, api.ReasonPodCgroupInactive,
	api.ReasonPodCgroupIncomplete, api.ReasonPodCgroupUnavailable, api.ReasonHandlerNotServed, api.ReasonTaskIDReclaiming,
	// authorization
	"unknown_task", "stale_generation", "invalid_owner", "permission_denied", "owner_lease_expired",
	"not_ready", "task_finalized", "other",
	// Decision-time DeleteDead refusals, independent of RPC result codes.
	"no_lifetime", "abandoned", "target_absent", "retiring_unanswerable", "lifetime_replaced", "await_target_absent",
	// fences
	"host_lost", "host_failed", "record_corrupt",
	"task_service_lost", "rss_unavailable", "host_identity_changed", "create_failed", "start_failed",
	"invoke_failed", "exit_unproven", "front_lost",
	"cleanup_uncertain", "finalize_failed", "host_answer_impossible",
	// task.exit_file_failed: the container runtime's exits directory is on
	// another mount than the runtime directory.
	"other_mount",
	// causes of a task's end, and what a request that waited for it waits for
	"create_aborted", "create_refused", "deleted", "exited",
	"exit_unknown", "end_not_sent", "prepare_unanswered", "forget_unanswered",
	"end_unanswered", "asked_again", "end_accepted", "calls_draining", "end_overdue",
	"host_ending", "finalize_pending",
	"host_exit_settled", "host_retired", "group_settled", "infra_stop", "infra_delete",
	// Supervisor's committed exit-proof predicates
	"emptied", "removed_cgroup", "other_boot",
	"unexpected_exit",
	// in-process role runs
	"start_canceled", "stopped", "returned", "serve_failed",
	// launcher and task service
	"invalid_argument", "unsupported_option", "duplicate_option", "missing_option", "bundle_invalid",
	"bootstrap_refused", "pod_limits_declared", "pod_limits_required", "pod_limits_unknown", "modules_run_outside_pod_slices", "pod_slices_may_lose_cpuset", "delete_refused", "delete_response_invalid", "manager_unreachable", "address_mismatch", "publish_failed", "bundle", "register", "bind",
	"stdio_open", "waiter_limit", "request_write", "cancel_write",
	"frame_read", "response_envelope", "event_envelope", "event_payload", "response_identity", "response_unmatched", "response_payload",
	// node.roots_unreadable, and fetch.roots of a bundle with no authority
	"https_fetch_fails",
	// Front and Host
	"startup_failed", "unexpected_signal", "protocol_frame", "writer_stopped", "worker_panic", "heap_limit", "worker_init_failed", "watchdog_init_failed",
	// Host wire, admission, and execution.
	"allocation_failed", "deadline_exceeded", "empty_frame", "eof", "frame_too_large", "in_flight_limit",
	"invalid_json", "invalid_payload", "invalid_request", "invalid_utf8", "peer_disconnected", "queue_full", "request_id", "task_killed", "unknown_method",
	"unsupported_version",
	// the Host's io::ErrorKind classes
	"not_found", "already_exists", "address_in_use", "invalid_input", "invalid_data", "unexpected_eof",
	"broken_pipe", "connection_reset", "timed_out", "out_of_memory", "unsupported",
)

func set(values ...string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out
}
