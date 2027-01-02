package api

import (
	"context"
	"errors"
	"fmt"

	bundle "github.com/runv8/runv8/internal/adapters/oci"
)

// Sentinels shared across the management API boundary. The runtime manager
// declares each as `var ErrX = api.ErrX`, so errors.Is matches on both sides.
var (
	ErrAlreadyExists      = errors.New("task already exists")
	ErrFailedPrecondition = errors.New("operation failed precondition")
	ErrStaleGeneration    = errors.New("stale task generation")
	ErrUnknownTask        = errors.New("unknown task")
	ErrInvalidOwner       = errors.New("owner capability is invalid")
	ErrOwnerLeaseExpired  = errors.New("owner connection lease expired")
	ErrResourceExhausted  = errors.New("manager resource budget exhausted")
	ErrResultUnknown      = errors.New("invoke result is unknown and will not be replayed")
	ErrManagerNotReady    = errors.New("manager recovery barrier is incomplete")
	ErrUncertainCleanup   = errors.New("resource cleanup is uncertain")
	ErrInvalidTaskKind    = errors.New("task kind is invalid")
	ErrTaskNotStopped     = errors.New("task is not stopped")

	ErrInitializeFailed            = errors.New("task initialization failed")
	ErrInitializeDeadlineExceeded  = errors.New("task initialization exceeded its execution deadline")
	ErrInvokeQueueDeadlineExceeded = errors.New("invoke deadline expired before JavaScript entry")
	ErrInvokeDeadlineExceeded      = errors.New("invoke execution exceeded its deadline and the task was terminated")
	ErrInvokeWaitExceeded          = errors.New("invoke was not answered within the time it may wait")
	ErrInvokeJSException           = errors.New("invoke raised a JavaScript exception")
	ErrInvokeInvalidResult         = errors.New("invoke result is not a synchronous JSON value")
	ErrInvokeResultTooLarge        = errors.New("invoke result exceeds its size limit")
	ErrInvokeOutOfMemory           = errors.New("the Host could not get memory for the invoke result")
	ErrInvokeUnsupportedImport     = errors.New("invoke attempted an unsupported module import")

	ErrMaxTasksPerHost       = errors.New("sharing group host already holds its maximum task count")
	ErrRSSAdmissionThreshold = errors.New("host RSS is at or above the admission threshold")

	ErrInvalidConfig = errors.New("manager configuration is invalid")
	ErrProtocol      = errors.New("manager RPC protocol violation")
	ErrTaskFinalized = errors.New("task is finalized")

	ErrStatsBudgetExceeded  = errors.New("stats observation budget exceeded")
	ErrHostStatsUnavailable = errors.New("host stats are unavailable")
	ErrHostStatsBusy        = errors.New("host worker is busy")

	// ErrHostAdmittedNothing matches every HostRefusal.
	ErrHostAdmittedNothing = errors.New("the task's Host admitted nothing")
	// ErrTaskEnding matches every TaskEnding.
	ErrTaskEnding = errors.New("the task's end is not complete")
)

// TaskEnding answers a request that waits for its task's end, which did not
// complete within the request's time. Waits says what the end waits for.
type TaskEnding struct {
	Op    string
	Waits string
}

func (e TaskEnding) Error() string { return e.Message() }

func (e TaskEnding) Is(target error) bool { return target == ErrTaskEnding }

// Message says what happened, for the operator who reads it in kubelet's
// events or the Manager's records.
func (e TaskEnding) Message() string {
	return e.Op + " waits for the task's end: " + e.Waits + "; a retry completes once the end does"
}

// Reasons of a HostRefusal, as the Manager's records name them.
const (
	HostRefusalBusy          = "host_busy"
	HostRefusalNotSent       = "host_call_not_sent"
	HostRefusalEnding        = "host_refused"
	HostRefusalPrepareFailed = "host_prepare_failed"
	HostRefusalFull          = "host_full"
)

// HostRefusal is a task's Host call known to have admitted nothing: the Host
// holds nothing of the task because of it. HostCode is the Host's own error
// code when the Host answered.
type HostRefusal struct {
	Reason   string
	HostCode string
}

func (e HostRefusal) Error() string { return e.Message() }

func (e HostRefusal) Is(target error) bool { return target == ErrHostAdmittedNothing }

// Message says what happened, for the operator who reads it in kubelet's
// events or the Manager's records.
func (e HostRefusal) Message() string {
	switch e.Reason {
	case HostRefusalBusy:
		return "the task's Host stayed busy and started nothing for it; a retry can succeed"
	case HostRefusalNotSent:
		return "the request never reached the task's Host, so nothing was started; a retry can succeed"
	case HostRefusalEnding:
		return "the task's Host is ending, so nothing was started; a retry starts it on another Host"
	case HostRefusalFull:
		return "the task's Host already holds as many tasks as it can, so nothing was started; a retry can succeed once one of them ends"
	case HostRefusalPrepareFailed:
		return "the task's Host could not load its module (Host answer " + e.HostCode + ") and holds nothing of it"
	}
	return "the task's Host admitted nothing"
}

// Error codes the server emits (CodeInternal is its fallback).
const (
	CodeInternal                    = "INTERNAL"
	CodeMaxTasksPerHost             = "MAX_TASKS_PER_HOST"
	CodeRSSAdmissionThreshold       = "RSS_ADMISSION_THRESHOLD"
	CodeInitializeFailed            = "INITIALIZE_FAILED"
	CodeInitializeDeadlineExceeded  = "INITIALIZE_DEADLINE_EXCEEDED"
	CodeInvokeQueueDeadlineExceeded = "INVOKE_QUEUE_DEADLINE_EXCEEDED"
	CodeInvokeDeadlineExceeded      = "INVOKE_DEADLINE_EXCEEDED"
	CodeInvokeWaitExceeded          = "INVOKE_WAIT_EXCEEDED"
	CodeJSException                 = "JS_EXCEPTION"
	CodeInvalidResult               = "INVALID_RESULT"
	CodeResultTooLarge              = "RESULT_TOO_LARGE"
	CodeResultOutOfMemory           = "RESULT_OUT_OF_MEMORY"
	CodeUnsupportedImport           = "UNSUPPORTED_IMPORT"
	CodeDeadlineExceeded            = "DEADLINE_EXCEEDED"
	CodeFailedPrecondition          = "FAILED_PRECONDITION"
	CodeHostWorkerBusy              = "HOST_WORKER_BUSY"
	CodeUnavailable                 = "UNAVAILABLE"
	CodeCanceled                    = "CANCELED"
	CodePermissionDenied            = "PERMISSION_DENIED"
	CodeNotFound                    = "NOT_FOUND"
	CodeTaskFinalized               = "TASK_FINALIZED"
	CodeAlreadyExists               = "ALREADY_EXISTS"
	CodeResourceExhausted           = "RESOURCE_EXHAUSTED"
	CodeOutcomeUnknown              = "OUTCOME_UNKNOWN"
	CodeInvalidArgument             = "INVALID_ARGUMENT"
	CodeProtocol                    = "PROTOCOL"
	CodeHostAdmittedNothing         = "HOST_ADMITTED_NOTHING"
	CodeTaskEnding                  = "TASK_ENDING"
)

// Legacy codes the client still accepts; the server does not emit them.
const (
	CodeUnknownTask       = "UNKNOWN_TASK"
	CodeInvalidOwner      = "INVALID_OWNER"
	CodeUnauthenticated   = "UNAUTHENTICATED"
	CodeOwnerLeaseExpired = "OWNER_LEASE_EXPIRED"
	CodeStaleGeneration   = "STALE_GENERATION"
	CodeUncertainCleanup  = "UNCERTAIN_CLEANUP"
)

// RemoteError is a response error whose code the client does not map to a
// sentinel.
type RemoteError struct {
	Code    string
	Message string
}

func (e RemoteError) Error() string {
	if e.Message == "" {
		return "manager RPC: " + e.Code
	}
	return "manager RPC " + e.Code + ": " + e.Message
}

// ErrorFromRPC converts a response error to the client's error value. Client
// side.
func ErrorFromRPC(remote *RPCError) error {
	if remote == nil {
		return ErrProtocol
	}
	return refusalFromWire(remote, errorFromRPCCode(remote))
}

// errorFromRPCCode is the error a response error's code stands for.
func errorFromRPCCode(remote *RPCError) error {
	switch remote.Code {
	case CodeHostAdmittedNothing, CodeTaskEnding:
		return RemoteError{Code: remote.Code, Message: remote.Message}
	case CodeResourceExhausted:
		return ErrResourceExhausted
	case CodeMaxTasksPerHost:
		return fmt.Errorf("%w: %w", ErrMaxTasksPerHost, ErrResourceExhausted)
	case CodeRSSAdmissionThreshold:
		return fmt.Errorf("%w: %w", ErrRSSAdmissionThreshold, ErrResourceExhausted)
	case CodeDeadlineExceeded, CodeHostWorkerBusy:
		return RemoteError{Code: remote.Code}
	case CodeNotFound, CodeUnknownTask:
		return ErrUnknownTask
	case CodeTaskFinalized:
		return ErrTaskFinalized
	case CodeAlreadyExists:
		return ErrAlreadyExists
	case CodeFailedPrecondition:
		return ErrFailedPrecondition
	case CodeInvalidOwner, CodePermissionDenied, CodeUnauthenticated:
		return ErrInvalidOwner
	case CodeOwnerLeaseExpired:
		return ErrOwnerLeaseExpired
	case CodeStaleGeneration:
		return ErrStaleGeneration
	case CodeUncertainCleanup:
		return ErrUncertainCleanup
	case CodeOutcomeUnknown:
		return ErrResultUnknown
	case CodeInitializeFailed:
		return ErrInitializeFailed
	case CodeInitializeDeadlineExceeded:
		return ErrInitializeDeadlineExceeded
	case CodeInvokeQueueDeadlineExceeded:
		return ErrInvokeQueueDeadlineExceeded
	case CodeInvokeDeadlineExceeded:
		return ErrInvokeDeadlineExceeded
	case CodeInvokeWaitExceeded:
		return ErrInvokeWaitExceeded
	case CodeJSException:
		return ErrInvokeJSException
	case CodeInvalidResult:
		return ErrInvokeInvalidResult
	case CodeResultTooLarge:
		return ErrInvokeResultTooLarge
	case CodeResultOutOfMemory:
		return ErrInvokeOutOfMemory
	case CodeUnsupportedImport:
		return ErrInvokeUnsupportedImport
	case CodeUnavailable:
		return RemoteError{Code: remote.Code}
	case CodeCanceled:
		return RemoteError{Code: remote.Code}
	case CodeProtocol:
		return ErrProtocol
	case CodeInvalidArgument:
		return RemoteError{Code: remote.Code, Message: remote.Message}
	default:
		return RemoteError{Code: remote.Code, Message: remote.Message}
	}
}

// ErrorCodeAndMessage is the single source of truth for the error code and
// message the Manager answers an error with, and its precedence. Server side;
// the in-process task service's diagnostics use it for the same codes. An empty
// message with CodeInvalidArgument is a profile refusal whose message the
// server formats itself.
func ErrorCodeAndMessage(err error) (string, string) {
	code, message, _, _ := ErrorDetail(err)
	return code, message
}

// ErrorDetail is ErrorCodeAndMessage with the refusal's closed reason and
// stage (refusal.go), when err carries a known reason that fits the code the
// precedence below chose; otherwise both are empty (an answer that fell to
// INTERNAL carries no reason). A reason never changes the code: the
// cancellation, deadline and sentinel precedence is the one it was.
func ErrorDetail(err error) (code, message, reason, stage string) {
	code, message = errorCodeAndMessage(err)
	if reason, stage = RefusalOf(err); reason != "" {
		if info := refusals[reason]; info.code == code {
			return code, info.message, reason, stage
		}
	}
	return code, message, "", ""
}

func errorCodeAndMessage(err error) (string, string) {
	code, message := CodeInternal, "manager operation failed"
	var declared bundle.PodLimitsDeclared
	var required bundle.PodLimitsRequired
	var unknown bundle.PodLimitsUnknown
	var refusal HostRefusal
	var ending TaskEnding
	switch {
	case errors.As(err, &declared):
		// The text is built from numbers alone.
		code, message = CodeInvalidArgument, declared.Error()
	case errors.As(err, &required):
		code, message = CodeInvalidArgument, required.Error()
	case errors.As(err, &unknown):
		// The text names one of the fixed annotations and a fixed cause.
		code, message = CodeFailedPrecondition, unknown.Error()
	case errors.As(err, &refusal):
		code, message = CodeHostAdmittedNothing, refusal.Message()
	case errors.As(err, &ending):
		code, message = CodeTaskEnding, ending.Message()
	case errors.Is(err, ErrMaxTasksPerHost):
		code, message = CodeMaxTasksPerHost, "sharing group host already holds its maximum task count"
	case errors.Is(err, ErrRSSAdmissionThreshold):
		code, message = CodeRSSAdmissionThreshold, "host RSS is at or above the admission threshold"
	case errors.Is(err, ErrInitializeFailed):
		code, message = CodeInitializeFailed, "task initialization failed"
	case errors.Is(err, ErrInitializeDeadlineExceeded):
		code, message = CodeInitializeDeadlineExceeded, "task initialization exceeded its execution deadline"
	case errors.Is(err, ErrInvokeQueueDeadlineExceeded):
		code, message = CodeInvokeQueueDeadlineExceeded, "invoke deadline expired before JavaScript entry"
	case errors.Is(err, ErrInvokeDeadlineExceeded):
		code, message = CodeInvokeDeadlineExceeded, "invoke execution exceeded its deadline"
	case errors.Is(err, ErrInvokeWaitExceeded):
		code, message = CodeInvokeWaitExceeded, "invoke was not answered within the time it may wait"
	case errors.Is(err, ErrInvokeJSException):
		code, message = CodeJSException, "invoke raised a JavaScript exception"
	case errors.Is(err, ErrInvokeInvalidResult):
		code, message = CodeInvalidResult, "invoke result is not a synchronous JSON value"
	case errors.Is(err, ErrInvokeResultTooLarge):
		code, message = CodeResultTooLarge, "invoke result exceeds its size limit"
	case errors.Is(err, ErrInvokeOutOfMemory):
		code, message = CodeResultOutOfMemory, "the Host could not get memory for the invoke result"
	case errors.Is(err, ErrInvokeUnsupportedImport):
		code, message = CodeUnsupportedImport, "invoke attempted an unsupported module import"
	case errors.Is(err, ErrStatsBudgetExceeded):
		code, message = CodeDeadlineExceeded, "stats observation budget exceeded"
	case errors.Is(err, ErrHostStatsBusy):
		code, message = CodeHostWorkerBusy, "host worker is busy"
	case errors.Is(err, ErrHostStatsUnavailable):
		code, message = CodeUnavailable, "host stats are unavailable"
	case errors.Is(err, context.Canceled):
		code, message = CodeCanceled, "request canceled"
	case errors.Is(err, context.DeadlineExceeded):
		code, message = CodeDeadlineExceeded, "request deadline exceeded"
	case refusalKnown(err):
		reason, _ := RefusalOf(err)
		code, message = refusals[reason].code, refusals[reason].message
	case errors.Is(err, ErrInvalidOwner), errors.Is(err, ErrOwnerLeaseExpired):
		code, message = CodePermissionDenied, "owner connection is not authorized"
	case errors.Is(err, ErrUnknownTask):
		code, message = CodeNotFound, "task was not found"
	case errors.Is(err, ErrTaskFinalized):
		code, message = CodeTaskFinalized, "task is finalized"
	case errors.Is(err, ErrAlreadyExists):
		code, message = CodeAlreadyExists, "resource already exists"
	case errors.Is(err, ErrResourceExhausted):
		code, message = CodeResourceExhausted, "manager resource limit reached"
	case errors.Is(err, ErrResultUnknown):
		code, message = CodeOutcomeUnknown, "operation outcome is unknown and will not be replayed"
	case errors.Is(err, ErrFailedPrecondition), errors.Is(err, ErrStaleGeneration), errors.Is(err, ErrTaskNotStopped):
		code, message = CodeFailedPrecondition, "operation precondition failed"
	case errors.Is(err, ErrManagerNotReady), errors.Is(err, ErrUncertainCleanup):
		code, message = CodeUnavailable, "manager is not ready to admit this operation"
	case errors.Is(err, bundle.ErrUnsupportedProfile):
		code, message = CodeInvalidArgument, ""
	case errors.Is(err, ErrInvalidTaskKind), errors.Is(err, ErrInvalidConfig):
		code, message = CodeInvalidArgument, "request or manager configuration is invalid"
	case errors.Is(err, ErrProtocol):
		code, message = CodeProtocol, "manager RPC request is invalid"
	}
	return code, message
}
