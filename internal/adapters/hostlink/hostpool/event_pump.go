package hostpool

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// EventHandler is what a Host's event pump needs from outside. The Manager
// implements it; it is handed to each pump when the pump starts.
type EventHandler interface {
	// HostRetiringOrRetired reports whether the Host's end expects its
	// transport to fail: its transport failure and late events are then
	// expected.
	HostRetiringOrRetired(identity supervisor.ProcessIdentity) bool
	// AdmitHostLog reports whether key is a task the Manager has on this
	// Host, whose console records are to be held; an error is a record for a
	// task the Manager placed elsewhere, the Host's violation.
	AdmitHostLog(identity supervisor.ProcessIdentity, key hostproto.TaskKey) (bool, error)
	// LiveHostLogKeys reports which of keys are still tasks of this Host whose
	// records are to be held.
	LiveHostLogKeys(identity supervisor.ProcessIdentity, keys []hostproto.TaskKey) map[hostproto.TaskKey]bool
	// DeliverHostLogs passes on the console records of the Host's tasks to
	// their owner sessions.
	DeliverHostLogs(identity supervisor.ProcessIdentity, items []logbuf.Item[hostproto.TaskKey])
	// ReceiveHostReceipt takes the receipt a DestroyAck event carried; an
	// error fences the Host.
	ReceiveHostReceipt(identity supervisor.ProcessIdentity, ack hostproto.DestroyAck) error
	// FenceLostHost fences a Host whose events can no longer be trusted or
	// whose transport failed. stop ends when the pumps are stopped.
	FenceLostHost(stop context.Context, identity supervisor.ProcessIdentity)
}

type hostEventWorker struct {
	identity supervisor.ProcessIdentity
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
}

// EventPumps receives the events of each Host the pool started: one pump
// goroutine per Host spawn, and the registry of running, failed and quiesced
// Hosts under its own mutex. The pumps end with the context bound by bind;
// wait joins them.
//
// Lock contract: the pumps' mu comes before the handler's and the caller's
// locks. start, quiesce and forget run the callbacks they are given with mu
// held, and those may take the Manager's mutex and then the pool's; a caller
// holds none of its own locks when it calls them.
type EventPumps struct {
	ctx context.Context
	wg  sync.WaitGroup

	mu      sync.Mutex
	pumps   map[string]bool
	workers map[string]*hostEventWorker
	failed  map[string]bool
}

func newHostEventPumps() *EventPumps {
	return &EventPumps{ctx: context.Background(), pumps: make(map[string]bool), failed: make(map[string]bool)}
}

// bind makes ctx the pumps' lifetime: each pump's context derives from it, and
// once it ends, pumps end, new ones are refused and no Host is fenced. It is
// called once, before any pump starts.
func (e *EventPumps) Bind(ctx context.Context) {
	e.mu.Lock()
	e.ctx = ctx
	e.mu.Unlock()
}

// start runs a pump for the Host unless the pumps have ended, one already ran
// for this spawn, the Host already failed, or current (called under the
// registry mutex) says the task is no longer current.
func (e *EventPumps) Start(identity supervisor.ProcessIdentity, backend Backend, current func() bool, handler EventHandler) {
	e.mu.Lock()
	if e.ctx.Err() != nil || e.pumps[identity.SpawnID] || e.failed[identity.SpawnID] {
		e.mu.Unlock()
		return
	}
	if !current() {
		e.mu.Unlock()
		return
	}
	stop := e.ctx
	workerCtx, cancel := context.WithCancel(stop)
	worker := &hostEventWorker{identity: identity, ctx: workerCtx, cancel: cancel, done: make(chan struct{})}
	if e.workers == nil {
		e.workers = make(map[string]*hostEventWorker)
	}
	e.workers[identity.SpawnID] = worker
	e.pumps[identity.SpawnID] = true
	e.wg.Add(2)
	e.mu.Unlock()
	// The Host's console records go their own way: their goroutine never
	// holds up the one that takes acknowledgments, nor waits for it.
	logs := backend.Logs()
	backend.SetLogAdmit(func(key hostproto.TaskKey) (bool, error) {
		return handler.AdmitHostLog(identity, key)
	})
	go func() {
		defer e.wg.Done()
		forwardLogs(workerCtx, identity, logs, handler)
	}()
	go func() {
		defer e.wg.Done()
		defer func() { cancel(); close(worker.done) }()
		events := backend.Events()
		transportFailure := backend.TransportFailure()
		if events == nil {
			e.fence(stop, identity, handler)
			return
		}
		for {
			select {
			case <-workerCtx.Done():
				return
			case <-transportFailure:
				if workerCtx.Err() == nil {
					e.fence(stop, identity, handler)
				}
				return
			case event, ok := <-events:
				if !ok {
					e.fence(stop, identity, handler)
					return
				}
				if hostproto.ValidateEvent(event) != nil {
					e.fence(stop, identity, handler)
					return
				}
				e.consume(stop, identity, event, worker, handler)
			}
		}
	}()
}

// logBatch is the most console records passed on at once; logSweep is how
// often the records of tasks no longer on the Host are let go.
const (
	logBatch = 64
	logSweep = time.Second
)

// forwardLogs passes on the Host's console records until ctx ends, then
// those already received, and returns.
func forwardLogs(ctx context.Context, identity supervisor.ProcessIdentity, logs *logbuf.Buffer[hostproto.TaskKey], handler EventHandler) {
	if logs == nil {
		return
	}
	sweep := time.NewTicker(logSweep)
	defer sweep.Stop()
	for {
		delivered := true
		for delivered && ctx.Err() == nil {
			delivered = deliverLogBatch(identity, logs, handler)
		}
		select {
		case <-ctx.Done():
			// What the Host client holds is passed on before the pump ends.
			for delivered = true; delivered; {
				delivered = deliverLogBatch(identity, logs, handler)
			}
			return
		case <-logs.Wait():
		case <-sweep.C:
			logs.Retain(func(keys []hostproto.TaskKey) map[hostproto.TaskKey]bool {
				return handler.LiveHostLogKeys(identity, keys)
			})
		}
	}
}

// deliverLogBatch passes on up to logBatch records, one task's at a time in
// turn; false means there were none.
func deliverLogBatch(identity supervisor.ProcessIdentity, logs *logbuf.Buffer[hostproto.TaskKey], handler EventHandler) bool {
	items := make([]logbuf.Item[hostproto.TaskKey], 0, logBatch)
	for len(items) < logBatch {
		item, ok := logs.Next()
		if !ok {
			break
		}
		items = append(items, item)
	}
	if len(items) == 0 {
		return false
	}
	handler.DeliverHostLogs(identity, items)
	return true
}

// consume handles one event; stop is the pumps' lifetime when this pump started.
func (e *EventPumps) consume(stop context.Context, identity supervisor.ProcessIdentity, event hostproto.Event, worker *hostEventWorker, handler EventHandler) {
	eventCtx := stop
	if worker != nil {
		eventCtx = worker.ctx
	}
	if eventCtx != nil && eventCtx.Err() != nil {
		return
	}
	switch event.Name {
	case hostproto.EventDestroyAck:
		var ack hostproto.DestroyAck
		if json.Unmarshal(event.Payload, &ack) != nil || ack.Validate() != nil {
			e.fence(stop, identity, handler)
			return
		}
		if handler.ReceiveHostReceipt(identity, ack) != nil {
			e.fence(stop, identity, handler)
		}
	default:
		e.fence(stop, identity, handler)
	}
}

// fence remembers that the Host failed and hands it to the handler once.
func (e *EventPumps) fence(stop context.Context, identity supervisor.ProcessIdentity, handler EventHandler) {
	if e == nil || handler == nil || identity.Role != supervisor.RoleHost || identity.Validate() != nil {
		return
	}
	if stop.Err() != nil {
		return
	}
	if handler.HostRetiringOrRetired(identity) {
		return
	}
	e.mu.Lock()
	if e.failed[identity.SpawnID] {
		e.mu.Unlock()
		return
	}
	e.failed[identity.SpawnID] = true
	e.mu.Unlock()
	handler.FenceLostHost(stop, identity)
}

// quiesce marks the Host so no pump starts for it, then cancels and joins its
// pump. check runs under the registry mutex first; its error refuses.
func (e *EventPumps) Quiesce(ctx context.Context, identity supervisor.ProcessIdentity, check func() error) error {
	e.mu.Lock()
	if err := check(); err != nil {
		e.mu.Unlock()
		return err
	}
	worker := e.workers[identity.SpawnID]
	if worker != nil && worker.identity != identity {
		e.mu.Unlock()
		return api.ErrFailedPrecondition
	}
	if e.pumps == nil {
		e.pumps = make(map[string]bool)
	}
	e.pumps[identity.SpawnID] = true // Includes a snapshot not yet registered.
	e.mu.Unlock()
	if worker == nil {
		return nil
	}
	worker.cancel()
	select {
	case <-worker.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// forget runs fn under the registry mutex. Inside fn, joined reports whether
// the Host's pump has ended, and drop removes the Host from the registry.
func (e *EventPumps) Forget(identity supervisor.ProcessIdentity, fn func(joined func() error, drop func()) error) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	joined := func() error {
		if worker := e.workers[identity.SpawnID]; worker != nil {
			if worker.identity != identity {
				return api.ErrUncertainCleanup
			}
			select {
			case <-worker.done:
			default:
				return api.ErrFailedPrecondition
			}
		}
		return nil
	}
	drop := func() {
		delete(e.workers, identity.SpawnID)
		delete(e.pumps, identity.SpawnID)
		delete(e.failed, identity.SpawnID)
	}
	return fn(joined, drop)
}

// wait joins every pump started so far.
func (e *EventPumps) Wait() { e.wg.Wait() }
