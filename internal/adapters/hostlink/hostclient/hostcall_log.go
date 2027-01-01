package hostclient

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
)

// HostCallLog queues the Manager's DEBUG records for task-scoped Host calls.
// host_call.written records a complete frame write and host_call.done records
// the call's result. Both carry the Host wire request ID assigned before the
// send, even if the answer is lost.
type HostCallLog struct {
	Writer    *diaglog.Writer
	HostPID   int
	HostStart uint64
	// Correlate adds the keys of the caller's request in ctx (the Manager's
	// RPC) to a record; nil adds none.
	Correlate func(ctx context.Context, r *diag.Record)
}

// A Check is no task's call and has no record.
func (l HostCallLog) logged(method hostproto.Method) bool {
	return l.Writer.Debug() && method.Valid() && method != hostproto.MethodCheck
}

func (l HostCallLog) record(ctx context.Context, event string, method hostproto.Method, key hostproto.TaskKey, requestID string) diag.Record {
	r := diag.New(diag.LevelDebug, event)
	r.Op = strings.ToLower(string(method))
	r.Set(diag.IDTask, key.TaskID).SetNum(diag.NumCreateSeq, int64(key.Generation.CreateSequence)).
		SetNum(diag.NumHostPID, int64(l.HostPID)).SetNum(diag.NumHostStart, int64(l.HostStart)).Set(diag.IDHostReq, requestID)
	if l.Correlate != nil && ctx != nil {
		l.Correlate(ctx, &r)
	}
	return r
}

func (l HostCallLog) written(ctx context.Context, method hostproto.Method, key hostproto.TaskKey, requestID string) {
	if !l.logged(method) {
		return
	}
	r := l.record(ctx, diag.EventHostCallWritten, method, key, requestID)
	r.Result = diag.ResultOK
	l.Writer.Emit(r)
}

// done's write is what the call observed of its request's write when its
// result came (writeObservation); written and done may be queued in either
// order.
func (l HostCallLog) done(ctx context.Context, method hostproto.Method, key hostproto.TaskKey, requestID string, started time.Time, response hostproto.Response, err error, write string) {
	r := l.record(ctx, diag.EventHostCallDone, method, key, requestID)
	switch {
	case err == nil && response.Error == nil:
		r.Result = diag.ResultOK
	case err == nil:
		r.Result = diag.ResultFailed
		r.Str(diag.FieldCode, response.Error.Code)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrDeadlineBeforeWrite):
		r.Result = diag.ResultExpired
	case errors.Is(err, context.Canceled):
		r.Result = diag.ResultUnknown
	case errors.Is(err, ErrHostRefused):
		r.Result = diag.ResultRefused
	default:
		r.Result = diag.ResultLost
	}
	r.Str(diag.FieldWrite, write)
	r.Dur(time.Since(started))
	l.Writer.Emit(r)
}
