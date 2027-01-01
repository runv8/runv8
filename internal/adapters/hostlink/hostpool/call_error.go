package hostpool

import (
	"errors"
	"fmt"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostclient"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// CallError preserves only the bounded protocol method and static error
// code. Remote error messages may contain runtime data and are discarded.
type CallError struct {
	Method hostproto.Method
	Code   string
}

func (e *CallError) Error() string {
	if e == nil {
		return "host RPC failed"
	}
	return fmt.Sprintf("host %s failed with code %q", e.Method, e.Code)
}

func (e *CallError) Unwrap() error {
	if e == nil {
		return nil
	}
	switch e.Code {
	case "worker_busy":
		return api.ErrHostStatsBusy
	case "deadline_exceeded":
		return api.ErrStatsBudgetExceeded
	default:
		return api.ErrHostStatsUnavailable
	}
}

// StreamFailed reports whether a failed Host call failed because the
// connection to the Host failed, rather than the Host answering: the stream
// was lost, closed, failed a write, held a request past its due point, or
// broke the protocol, or backend's transport has already failed. That is a
// doubt about the Host. A Host's own error answer (CallError) and a caller's
// cancellation, on a stream that is still up, are not: a caller's
// cancellation never cuts a write.
// The client signals the transport failure before it wakes any caller, so a
// caller woken by the failure sees it here. An error answer the Host gave
// stays the Host's answer even when a stream fails after it, and a call
// refused with ErrHostRefused sent nothing: neither is this call's failed
// stream.
func StreamFailed(err error, backend Backend) bool {
	var answer *CallError
	if errors.As(err, &answer) || errors.Is(err, ErrHostRefused) {
		return false
	}
	if backend != nil {
		if failed := backend.TransportFailure(); failed != nil {
			select {
			case <-failed:
				return true
			default:
			}
		}
	}
	return errors.Is(err, hostclient.ErrConnectionLost) || errors.Is(err, hostclient.ErrConnectionClosed) ||
		errors.Is(err, hostclient.ErrProtocolViolation) || errors.Is(err, hostclient.ErrEventBackpressure) ||
		errors.Is(err, hostclient.ErrUnknownResponseID)
}
