package hostpool

import (
	"context"
	"os"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/grant"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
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
	// OpenRoad makes the road, the socket between this Host and the Manager, and
	// passes the Host's end ahead of what is called after. It returns the
	// Manager's end once, then nil, and never waits.
	OpenRoad() (*os.File, error)
	// RoadLost fails the Host's client, as a lost connection does.
	RoadLost(cause error)
	// Grants is the table of words the Host reads to run the requests it accepted itself. The
	// backend bans it as its gate closes and as a stream of its client fails.
	Grants() (*grant.Table, error)
	// Banned is closed once the words are taken back for good.
	Banned() <-chan struct{}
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
