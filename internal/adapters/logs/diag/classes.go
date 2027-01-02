package diag

import (
	"context"
	"errors"
	"os"
	"reflect"
	"syscall"

	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// Error classes: an error is written as one of these, plus allowed numbers
// and an errno name, never as its text: an error's text could carry a secret.
const (
	ClassCanceled           = "canceled"
	ClassDeadlineExceeded   = "deadline_exceeded"
	ClassNotFound           = "not_found"
	ClassAlreadyExists      = "already_exists"
	ClassPermission         = "permission"
	ClassCorrupt            = "corrupt"
	ClassInvalidConfig      = "invalid_config"
	ClassNotReady           = "not_ready"
	ClassInvalidOwner       = "invalid_owner"
	ClassFailedPrecondition = "failed_precondition"
	ClassResourceExhausted  = "resource_exhausted"
	ClassProtocol           = "protocol"
	ClassHostRPC            = "host_rpc"
	ClassHostBusy           = "host_busy"
	// A Host call's transport: its connection lost (a failed read or write,
	// or a stream ended), closed by the client, a written request not
	// answered in time, the pending limit reached, the gate's refusal, or a
	// request the client never wrote.
	ClassHostConnectionLost   = "host_connection_lost"
	ClassHostConnectionClosed = "host_connection_closed"
	ClassHostOverdue          = "host_overdue"
	ClassHostQueueFull        = "host_queue_full"
	ClassHostRefused          = "host_refused"
	ClassHostNotSent          = "host_not_sent"
	ClassIdentityMismatch     = "identity_mismatch"
	ClassUnsupported          = "unsupported"
	ClassPathError            = "path_error"
	ClassSyscall              = "syscall"
	ClassUnknownTask          = "unknown_task"
	ClassStaleGeneration      = "stale_generation"
	ClassUncertain            = "uncertain"
	ClassExitUnproven         = "exit_unproven"
	ClassUnclassified         = "unclassified"
)

var classes = set(ClassCanceled, ClassDeadlineExceeded, ClassNotFound, ClassAlreadyExists, ClassPermission,
	ClassCorrupt, ClassInvalidConfig, ClassNotReady, ClassInvalidOwner, ClassFailedPrecondition, ClassResourceExhausted,
	ClassProtocol, ClassHostRPC, ClassHostBusy, ClassHostConnectionLost, ClassHostConnectionClosed, ClassHostOverdue,
	ClassHostQueueFull, ClassHostRefused, ClassHostNotSent, ClassIdentityMismatch, ClassUnsupported, ClassPathError, ClassSyscall, ClassUnknownTask,
	ClassStaleGeneration, ClassUncertain, ClassExitUnproven, ClassUnclassified)

// Sentinel maps one product sentinel to its class. A component passes its own
// sentinels to Classify in addition to the management API's.
type Sentinel struct {
	Err   error
	Class string
}

var apiSentinels = []Sentinel{
	{context.Canceled, ClassCanceled},
	{context.DeadlineExceeded, ClassDeadlineExceeded},
	{api.ErrManagerNotReady, ClassNotReady},
	{api.ErrInvalidOwner, ClassInvalidOwner},
	{api.ErrOwnerLeaseExpired, ClassInvalidOwner},
	{api.ErrFailedPrecondition, ClassFailedPrecondition},
	{bundle.ErrPodLimitsUnknown, ClassFailedPrecondition},
	{api.ErrResourceExhausted, ClassResourceExhausted},
	{api.ErrProtocol, ClassProtocol},
	{api.ErrInvalidConfig, ClassInvalidConfig},
	{api.ErrAlreadyExists, ClassAlreadyExists},
	{api.ErrUnknownTask, ClassUnknownTask},
	{api.ErrStaleGeneration, ClassStaleGeneration},
	{api.ErrUncertainCleanup, ClassUncertain},
	{api.ErrResultUnknown, ClassUncertain},
	{os.ErrNotExist, ClassNotFound},
	{os.ErrExist, ClassAlreadyExists},
	{os.ErrPermission, ClassPermission},
}

// Classification is an error's typed class: never its text.
type Classification struct {
	Class string
	Errno string // the errno name, when the chain has a syscall.Errno
	Type  string // the Go type name, for ClassUnclassified only
}

// Classify walks err's chain. An *os.PathError gives its errno and the class
// of its cause (never the path); a component's own sentinels are checked
// first, then the management API's. A cause without a class is
// ClassUnclassified with the Go type name of its innermost error.
func Classify(err error, sentinels ...Sentinel) Classification {
	if err == nil {
		return Classification{}
	}
	var c Classification
	var errno syscall.Errno
	if errors.As(err, &errno) {
		c.Errno = ErrnoName(errno)
	}
	for _, list := range [][]Sentinel{sentinels, apiSentinels} {
		for _, s := range list {
			if s.Err != nil && errors.Is(err, s.Err) {
				c.Class = s.Class
				return c
			}
		}
	}
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		c.Class = ClassPathError
		return c
	}
	if c.Errno != "" {
		c.Class = ClassSyscall
		return c
	}
	c.Class = ClassUnclassified
	c.Type = innermostType(err)
	return c
}

// Apply adds the classification's fields to r.
func (c Classification) Apply(r *Record) {
	if c.Class == "" {
		return
	}
	r.Str(FieldClass, c.Class)
	if c.Errno != "" {
		r.Str(FieldErrno, c.Errno)
	}
	if c.Type != "" {
		r.Str(FieldType, c.Type)
	}
}

func innermostType(err error) string {
	for {
		switch unwrapped := err.(type) {
		case interface{ Unwrap() error }:
			next := unwrapped.Unwrap()
			if next == nil {
				return reflect.TypeOf(err).String()
			}
			err = next
		case interface{ Unwrap() []error }:
			list := unwrapped.Unwrap()
			if len(list) == 0 || list[0] == nil {
				return reflect.TypeOf(err).String()
			}
			err = list[0]
		default:
			return reflect.TypeOf(err).String()
		}
	}
}

var errnoNames = map[syscall.Errno]string{
	syscall.EPERM: "EPERM", syscall.ENOENT: "ENOENT", syscall.ESRCH: "ESRCH", syscall.EINTR: "EINTR",
	syscall.EIO: "EIO", syscall.ENXIO: "ENXIO", syscall.E2BIG: "E2BIG", syscall.EBADF: "EBADF",
	syscall.ECHILD: "ECHILD", syscall.EAGAIN: "EAGAIN", syscall.ENOMEM: "ENOMEM", syscall.EACCES: "EACCES",
	syscall.EFAULT: "EFAULT", syscall.EBUSY: "EBUSY", syscall.EEXIST: "EEXIST", syscall.EXDEV: "EXDEV",
	syscall.ENODEV: "ENODEV", syscall.ENOTDIR: "ENOTDIR", syscall.EISDIR: "EISDIR", syscall.EINVAL: "EINVAL",
	syscall.ENFILE: "ENFILE", syscall.EMFILE: "EMFILE", syscall.ENOTTY: "ENOTTY", syscall.EFBIG: "EFBIG",
	syscall.ENOSPC: "ENOSPC", syscall.ESPIPE: "ESPIPE", syscall.EROFS: "EROFS", syscall.EMLINK: "EMLINK",
	syscall.EPIPE: "EPIPE", syscall.ERANGE: "ERANGE", syscall.EDEADLK: "EDEADLK", syscall.ENAMETOOLONG: "ENAMETOOLONG",
	syscall.ENOSYS: "ENOSYS", syscall.ENOTEMPTY: "ENOTEMPTY", syscall.ELOOP: "ELOOP", syscall.EDQUOT: "EDQUOT",
	syscall.ECONNREFUSED: "ECONNREFUSED", syscall.ECONNRESET: "ECONNRESET", syscall.ETIMEDOUT: "ETIMEDOUT",
	syscall.ENOTCONN: "ENOTCONN", syscall.EADDRINUSE: "EADDRINUSE", syscall.ENOTSOCK: "ENOTSOCK",
	syscall.EOPNOTSUPP: "EOPNOTSUPP", syscall.ECANCELED: "ECANCELED", syscall.EOVERFLOW: "EOVERFLOW",
	syscall.ESTALE: "ESTALE",
}

// ErrnoName is the errno's symbolic name, or "EOTHER".
func ErrnoName(errno syscall.Errno) string {
	if name, ok := errnoNames[errno]; ok {
		return name
	}
	return "EOTHER"
}
