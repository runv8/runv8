package hostpool

import (
	"context"
	"time"

	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/logbuf"
	"github.com/runv8/runv8/internal/supervisor"
)

type Backend interface {
	Events() <-chan hostproto.Event
	// Logs is the Host's console records, held per task apart from Events,
	// for the tasks SetLogAdmit admits.
	Logs() *logbuf.Buffer[hostproto.TaskKey]
	SetLogAdmit(admit func(hostproto.TaskKey) (bool, error))
	// Call sends one call and hands its result to apply exactly once: the
	// Host's answer, or why it ended without one (CallOutcome). The caller's
	// ctx ends only a call not yet written.
	Call(ctx context.Context, key hostproto.TaskKey, method hostproto.Method, payload any, apply CallApplier)
	// CallBuilt is Call for a request built once (hostproto.BuildRequest, an
	// Invoke's hostproto.BuildInvoke): nothing of it is built or checked
	// again, so it costs its caller no more than queuing it.
	CallBuilt(ctx context.Context, request *hostproto.BuiltRequest, apply CallApplier)
	Close() error
	WorkerCount() uint16
	TransportFailure() <-chan struct{}
	CallGateHolder
}

// RSSSample is a fresh whole-host memory observation tied to the exact
// supervised host incarnation that was sampled.
type RSSSample struct {
	Identity   supervisor.ProcessIdentity
	RSSBytes   uint64
	ObservedAt time.Time
}

// RSSSampler measures the host process tree without relying on V8 worker
// statistics. Manager callers supply a short absolute deadline in ctx.
// Foreground admission and the observer call it without Manager state held:
// implementations must not reenter Manager methods or wait for another
// operation to acquire its lock.
type RSSSampler interface {
	SampleHostRSS(ctx context.Context, group string, identity supervisor.ProcessIdentity) (RSSSample, error)
}
