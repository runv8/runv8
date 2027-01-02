package manager

import (
	"context"
	"errors"
	"fmt"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"maps"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/runv8/runv8/internal/adapters/bootstrap/launchsvc"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// directLogLimits bound the console records a direct endpoint holds for one
// task until its task service takes them; a record past them is not passed
// on, and its number is missing at the sink.
var directLogLimits = logbuf.Limits{Lines: 256, Bytes: 256 << 10}

// The number of requests of each concurrency class (api.CallKindForMethod) one
// endpoint runs at a time. A Wait takes no slot: it runs until its task ends,
// and the task service runs one for each task that something waits on, so a
// limit would keep the exit of one task from being seen while others run.
const (
	directWorkSlots     = 8
	directControlSlots  = 8
	directSnapshotSlots = 1
)

// DirectOwner is the endpoint of a task service that runs inside the Manager's
// process. The server tracks it before it registers, and it answers each
// request through the method's owner call, in the method's concurrency class
// and with the wire's error mapping.
//
// A request runs on the session's context, with the caller's cancellation
// forwarded to it; the caller's deadline travels only in the request fields
// that carry one. A caller that ends returns at once, its request keeping its
// class slot and joined until the Manager returns; only a Wait without a
// deadline returns what the Manager does, also when it is the endpoint that
// ends. Closing or revoking the endpoint refuses new requests with
// net.ErrClosed; expiry of the Manager's capability does not.
type DirectOwner struct {
	server *IPCServer
	// id numbers the endpoint among the server's connections and requests
	// counts its requests; with peer they name a request in the diagnostics.
	id     uint64
	peer   launchsvc.PeerIdentity
	lease  *rpcLease
	ctx    context.Context
	cancel context.CancelFunc

	work, control, snapshot chan struct{}

	// registered is closed when the registration request has returned;
	// drained when the endpoint is closed and no request runs; done when it has
	// also been unregistered and has left the server's tracking.
	registered chan struct{}
	drained    chan struct{}
	done       chan struct{}
	stopOnce   sync.Once

	delivered atomic.Uint64
	logs      *logbuf.Buffer[api.TaskKey]

	mu       sync.Mutex
	sandbox  string
	owner    *Owner
	closed   bool
	inflight int
	requests uint64
}

// directOutcome is one request's result as the Manager returned it.
// cancelled marks an outcome that is the cancellation's own: the call's
// context ended and the Manager returned context.Canceled. Such an outcome is
// not the Manager's answer.
type directOutcome[Result any] struct {
	value     Result
	err       error
	cancelled bool
}

// errRevokedBeforeIndex is a registration whose lease was closed before its
// endpoint was indexed under the session: a bootstrap failure's lookup of the
// session missed it.
var errRevokedBeforeIndex = errors.New("registration revoked before its endpoint was indexed")

// directCallResult is what a caller of directCall gets: started reports that
// the request reached its owner call, answered that the Manager's answer
// reached the caller.
type directCallResult[Result any] struct {
	value    Result
	err      error
	started  bool
	answered bool
}

// RegisterDirectOwner registers the in-process task service of sandboxID as the
// sandbox's owner. The endpoint is tracked, and revocable by the server,
// before registration begins; a failed registration closes it. heldAll is
// TaskServiceIdentity.HeldAll.
func (s *IPCServer) RegisterDirectOwner(ctx context.Context, sandboxID string, run rolerun.Identity, heldAll func([]api.TaskKey) bool) (*DirectOwner, api.OwnerRegistration, error) {
	return registerDirect(ctx, s, sandboxID, api.MethodRegisterOwner, func(h *DirectOwner) (api.OwnerRegistration, error) {
		owner, err := s.registerOwner(h.ctx, h.peer, h.lease, sandboxID, run, heldAll)
		if err != nil {
			return api.OwnerRegistration{}, err
		}
		h.mu.Lock()
		h.owner = &owner
		h.mu.Unlock()
		if err := h.index(sandboxID, owner.Session); err != nil {
			return api.OwnerRegistration{}, err
		}
		return apiOwnerRegistration(owner), nil
	}, func(owner api.OwnerRegistration) bool {
		return owner.Session != "" && owner.BootID != "" && owner.SandboxID == sandboxID
	})
}

// newDirectOwner makes a tracked endpoint for sandboxID whose registration
// request is already counted as running. The peer is this process; its
// effective UID must be its real UID.
func (s *IPCServer) newDirectOwner(ctx context.Context, sandboxID string) (*DirectOwner, error) {
	pid, euid := os.Getpid(), uint32(os.Geteuid())
	start, uid, err := launchsvc.ProcessIdentityFromProc(pid)
	if err != nil || uid != euid {
		return nil, ErrInvalidOwner
	}
	session, cancel := context.WithCancel(s.ctx)
	h := &DirectOwner{
		server: s, id: s.nextConnID.Add(1), peer: launchsvc.PeerIdentity{UID: euid, PID: pid, StartTimeTicks: start},
		lease: newRPCLease(), ctx: session, cancel: cancel,
		work: make(chan struct{}, directWorkSlots), control: make(chan struct{}, directControlSlots),
		snapshot:   make(chan struct{}, directSnapshotSlots),
		registered: make(chan struct{}), drained: make(chan struct{}), done: make(chan struct{}),
		sandbox: sandboxID, inflight: 1, logs: logbuf.New[api.TaskKey](directLogLimits),
	}
	s.stopMu.Lock()
	if s.closed || s.ctx.Err() != nil {
		s.stopMu.Unlock()
		cancel()
		return nil, net.ErrClosed
	}
	s.wg.Add(1)
	s.activeConns[h] = struct{}{}
	s.stopMu.Unlock()
	return h, nil
}

// refuseRetiringSandbox refuses a registration for a sandbox whose retirement
// has begun, as indexing its endpoint would. Sandbox quiescence snapshots the
// endpoints after the retirement is marked, so an endpoint it missed is
// refused here before any Manager work.
func (s *IPCServer) refuseRetiringSandbox(sandboxID string) error {
	s.manager.mu.Lock()
	defer s.manager.mu.Unlock()
	lifetime := s.manager.sandboxLifetimes[sandboxID]
	if s.manager.sandboxRetirements[sandboxID].SandboxID != "" || lifetime != nil && lifetime.row.Retiring {
		return ErrFailedPrecondition
	}
	return nil
}

// registerDirect runs one registration on a new endpoint. The registration
// runs on the session's context: the caller's cancellation ends only the
// caller's wait, and the endpoint is closed.
func registerDirect[Registration any](ctx context.Context, s *IPCServer, sandboxID, method string,
	register func(*DirectOwner) (Registration, error), accept func(Registration) bool) (*DirectOwner, Registration, error) {
	var zero Registration
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, zero, err
	}
	h, err := s.newDirectOwner(ctx, sandboxID)
	if err != nil {
		return nil, zero, err
	}
	// The caller may have ended while the endpoint was made.
	if err := callerEnded(ctx); err != nil {
		close(h.registered)
		h.finishCall()
		h.stopEndpoint()
		return nil, zero, err
	}
	h.mu.Lock()
	h.requests++
	seq := h.requests
	h.mu.Unlock()
	result := make(chan directOutcome[Registration], 1)
	completed := make(chan struct{})
	go func() {
		defer h.finishCall()
		defer close(h.registered)
		requestCtx := withRPCDiag(h.ctx, h.rpcDiag(seq, method))
		started := time.Now()
		var value Registration
		err := s.refuseRetiringSandbox(sandboxID)
		if err == nil {
			value, err = register(h)
		}
		close(completed)
		s.manager.logRegistrationAuthRefused(requestCtx, err)
		revoked := errors.Is(err, errRevokedBeforeIndex)
		if err != nil && !revoked && launchsvc.ErrorCode(err) == api.CodeInternal {
			s.manager.logRPCInternal(h.rpcDiag(seq, method), api.CallControl, err)
		}
		recorded := err
		if revoked {
			recorded = context.Canceled
		}
		s.manager.logRPCDone(requestCtx, recorded, started)
		mapped := directError(err)
		if revoked {
			mapped = net.ErrClosed
		}
		result <- directOutcome[Registration]{value: value, err: mapped}
	}()
	var outcome directOutcome[Registration]
	var ended error
	select {
	case outcome = <-result:
	case <-ctx.Done():
		ended = ctx.Err()
	case <-h.ctx.Done():
		ended = net.ErrClosed
	}
	if ended != nil {
		select {
		case <-completed:
			outcome = <-result
		default:
			h.stopEndpoint()
			return nil, zero, ended
		}
	}
	if outcome.err == nil && !accept(outcome.value) {
		outcome.err = api.ErrProtocol
	}
	if outcome.err != nil {
		h.stopEndpoint()
		return nil, zero, outcome.err
	}
	return h, outcome.value, nil
}

// directCall runs one request on the endpoint. It waits for the method's
// class slot, if its class has slots (a snapshot call not marked to wait is
// refused busy instead), checks the caller again, and runs the owner call on
// its own goroutine. The slot is released, and a Stop or refused Create
// recorded as dispatched,
// before the answer is handed to the caller; the answer is handed before a
// contact report's reply lease is released.
func directCall[Result any](h *DirectOwner, ctx context.Context, method string, run func(context.Context, ownerEndpoint) (Result, error)) directCallResult[Result] {
	return directCallRetained(h, ctx, method, run, nil)
}

func directCallRetained[Result any](h *DirectOwner, ctx context.Context, method string, run func(context.Context, ownerEndpoint) (Result, error), retain func(Result, error, bool)) (returned directCallResult[Result]) {
	var zero Result
	dispatched := false
	defer func() {
		if retain != nil && !dispatched {
			retain(zero, returned.err, true)
		}
	}()
	if ctx == nil {
		ctx = context.Background()
	}
	kind := api.CallKindForMethod(method)
	slots := h.slots(kind)
	// Only a Wait runs without a slot: any other method without one, an
	// unknown method among them, is refused.
	if slots == nil && kind != api.CallWait {
		return directCallResult[Result]{value: zero, err: api.ErrProtocol}
	}
	release := func() {
		if slots != nil {
			<-slots
		}
	}
	if kind == api.CallSnapshot && !api.WaitsForSnapshotSlot(ctx) {
		if err := ctx.Err(); err != nil {
			return directCallResult[Result]{value: zero, err: err}
		}
		if h.ctx.Err() != nil {
			return directCallResult[Result]{value: zero, err: net.ErrClosed}
		}
		select {
		case slots <- struct{}{}:
		default:
			return directCallResult[Result]{value: zero, err: api.ErrResourceExhausted}
		}
	} else if slots != nil {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return directCallResult[Result]{value: zero, err: ctx.Err()}
		case <-h.ctx.Done():
			return directCallResult[Result]{value: zero, err: net.ErrClosed}
		}
	}
	// The caller may have ended while it waited for the slot.
	if err := callerEnded(ctx); err != nil {
		release()
		return directCallResult[Result]{value: zero, err: err}
	}
	seq, ok := h.admit()
	if !ok {
		release()
		return directCallResult[Result]{value: zero, err: net.ErrClosed}
	}
	dispatched = true
	var callCtx context.Context
	var callCancel context.CancelFunc
	if deadline, ok := ctx.Deadline(); method == api.MethodCreate && ok {
		callCtx, callCancel = context.WithDeadline(h.ctx, deadline)
	} else {
		callCtx, callCancel = context.WithCancel(h.ctx)
	}
	if method == api.MethodCreate {
		callCtx = context.WithValue(callCtx, createCallerContextKey{}, ctx)
	}
	callCtx = withRPCDiag(callCtx, h.rpcDiag(seq, method))
	// A bounded Wait ends on its own deadline, which the Manager holds; only
	// the caller's cancellation is forwarded for it.
	_, bounded := ctx.Deadline()
	ownDeadline := method == api.MethodWait && bounded
	forward := func() {
		if ownDeadline && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return
		}
		callCancel()
	}
	stopForwarding := context.AfterFunc(ctx, forward)
	result := make(chan directOutcome[Result], 1)
	completed := make(chan struct{})
	go func() {
		defer h.finishCall()
		defer callCancel()
		defer stopForwarding()
		releaseContactReply := func() {}
		if method == api.MethodTaskServiceContact {
			releaseContactReply = h.server.manager.retainTaskServiceContactReply(h.contactContext())
		}
		started := time.Now()
		value, err := run(callCtx, h)
		if retain != nil {
			definitive := h.ctx.Err() == nil && (err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
				errors.Is(directError(err), api.ErrFailedPrecondition) || errors.Is(directError(err), api.ErrUnknownTask))
			retain(value, directError(err), definitive)
		}
		close(completed)
		staged := method == api.MethodStop || method == api.MethodCreate && err != nil
		if staged {
			h.server.manager.rpcStage(callCtx, "dispatched")
		}
		h.server.manager.logRPCDone(callCtx, err, started)
		release()
		cancelled := errors.Is(err, context.Canceled) && callCtx.Err() != nil
		result <- directOutcome[Result]{value: value, err: directError(err), cancelled: cancelled}
		if staged {
			h.server.manager.rpcStage(callCtx, "handed")
		}
		releaseContactReply()
	}()
	// A success is always the answer. A refusal is the answer unless it is
	// the cancellation's own and the caller has ended (the caller's error), or
	// the session has ended by now (the closed session, whatever the refusal).
	answer := func(outcome directOutcome[Result]) directCallResult[Result] {
		if outcome.err != nil {
			if err := ctx.Err(); outcome.cancelled && err != nil {
				return directCallResult[Result]{value: zero, err: err, started: true}
			}
			if h.ctx.Err() != nil {
				return directCallResult[Result]{value: zero, err: net.ErrClosed, started: true}
			}
		}
		return directCallResult[Result]{value: outcome.value, err: outcome.err, started: true, answered: true}
	}
	// A call the Manager has completed wins over the caller's end and over the
	// endpoint's: its answer is handed over without waiting on anything else.
	ended := func(err error) directCallResult[Result] {
		if retain != nil {
			select {
			case outcome := <-result:
				return answer(outcome)
			default:
				return directCallResult[Result]{value: zero, err: err, started: true}
			}
		}
		select {
		case <-completed:
			return answer(<-result)
		default:
			return directCallResult[Result]{value: zero, err: err, started: true}
		}
	}
	var end error
	select {
	case outcome := <-result:
		return answer(outcome)
	case <-ctx.Done():
		// The cancellation reaches the call before the caller returns.
		forward()
		end = ctx.Err()
	case <-h.ctx.Done():
		// The session's end has cancelled the call's context.
		end = net.ErrClosed
	}
	if kind == api.CallWait && !bounded {
		// A Wait without a deadline is a task service's watch. It gets what the
		// Manager returns: while the owner's authorization is valid, an exit
		// confirmed before the cancellation reached the Manager is not lost (a
		// session that has ended can take the authorization with it), and the
		// watch's next Wait cannot run beside this one.
		return answer(<-result)
	}
	return ended(end)
}

// callerEnded is the caller's context error, or DeadlineExceeded once its
// deadline has passed before the context's own timer has fired.
func callerEnded(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// directError is err classified for the wire and mapped back, so that the
// caller gets the error its wire code stands for.
func directError(err error) error {
	if err == nil {
		return nil
	}
	return api.ErrorFromRPC(launchsvc.WireError(err))
}

func (h *DirectOwner) slots(lane api.CallKind) chan struct{} {
	switch lane {
	case api.CallWork:
		return h.work
	case api.CallControl:
		return h.control
	case api.CallSnapshot:
		return h.snapshot
	default:
		return nil
	}
}

// admit counts a request as running unless the endpoint is closed or its
// session already cancelled.
func (h *DirectOwner) admit() (uint64, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.ctx.Err() != nil {
		return 0, false
	}
	h.inflight++
	h.requests++
	return h.requests, true
}

// index records the registered endpoint under its session. A lease already
// closed by then was revoked by a bootstrap failure whose lookup of the
// session ran before this indexing; the registration fails. A failure that
// closes the lease later finds the endpoint indexed.
func (h *DirectOwner) index(sandboxID, session string) error {
	if err := h.server.registerOwnerConn(h, sandboxID, session); err != nil {
		return err
	}
	if h.leaseClosed() {
		return errRevokedBeforeIndex
	}
	return nil
}

func (h *DirectOwner) leaseClosed() bool {
	select {
	case <-h.lease.Done():
		return true
	default:
		return false
	}
}

func (h *DirectOwner) finishCall() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.inflight--
	if h.closed && h.inflight == 0 {
		close(h.drained)
	}
}

func (h *DirectOwner) rpcDiag(seq uint64, method string) rpcDiag {
	return rpcDiag{conn: h.id, seq: seq, req: fmt.Sprintf("inproc.%d.%d", h.id, seq), method: method, peerPID: h.peer.PID, peerStart: h.peer.StartTimeTicks}
}

// contactContext is the session context with the endpoint's capability, for
// a contact report's reply lease.
func (h *DirectOwner) contactContext() context.Context {
	ctx, err := h.capability(h.ctx)
	if err != nil {
		return h.ctx
	}
	return ctx
}

// stopEndpoint closes the endpoint to new requests and log events, cancels
// its session and running requests, and leaves the unregistration to its own
// goroutine, which the server's wait group counts: the lease is closed and
// the session disconnected once registration has returned, and the endpoint
// leaves the server's tracking once its requests have finished.
func (h *DirectOwner) stopEndpoint() {
	h.stopOnce.Do(func() {
		h.mu.Lock()
		h.closed = true
		if h.inflight == 0 {
			close(h.drained)
		}
		h.mu.Unlock()
		h.logs.Close()
		h.cancel()
		go h.unregister()
	})
}

func (h *DirectOwner) unregister() {
	s := h.server
	defer s.wg.Done()
	<-h.registered
	h.lease.close()
	h.mu.Lock()
	session := ""
	if h.owner != nil {
		session = h.owner.Session
	}
	h.mu.Unlock()
	if session != "" {
		s.manager.taskServiceManagerDisconnected(session)
		s.mu.Lock()
		if s.ownerConns[session] == h {
			delete(s.ownerConns, session)
		}
		s.mu.Unlock()
	}
	<-h.drained
	s.stopMu.Lock()
	delete(s.activeConns, h)
	s.stopMu.Unlock()
	close(h.done)
}

func (h *DirectOwner) capability(ctx context.Context) (context.Context, error) {
	h.mu.Lock()
	held := heldCapability{}
	if h.owner != nil {
		owner := *h.owner
		held.owner = &owner
	}
	h.mu.Unlock()
	return held.capability(ctx)
}

func (h *DirectOwner) ownedBy(sandbox string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sandbox == sandbox || h.owner != nil && h.owner.SandboxID == sandbox
}

// deliverLogs adds a Host's console records if the lease is live and the
// endpoint open: stopEndpoint closes the queue, which then takes nothing. The
// queue has its own lock; the endpoint's is not taken.
func (h *DirectOwner) deliverLogs(items []logbuf.Item[hostproto.TaskKey]) {
	select {
	case <-h.lease.Done():
		return
	default:
	}
	for _, item := range items {
		if ok, _ := h.logs.Push(logbuf.Item[api.TaskKey]{Key: apiTaskKey(item.Key), Stderr: item.Stderr, Seq: item.Seq, Message: item.Message}); ok {
			h.delivered.Add(1)
		}
	}
}

// stop and close are the server's revocation: Stop, sandbox quiescence and a
// failed bootstrap. Neither waits.
func (h *DirectOwner) stop()                   { h.stopEndpoint() }
func (h *DirectOwner) close()                  { h.stopEndpoint() }
func (h *DirectOwner) joined() <-chan struct{} { return h.done }

// Logs is the endpoint's console records, per task. It is closed when the
// endpoint is closed or revoked; what it holds stays to be taken.
func (h *DirectOwner) Logs() *logbuf.Buffer[api.TaskKey] { return h.logs }

// DroppedLogEvents counts the console records the endpoint did not pass on.
func (h *DirectOwner) DroppedLogEvents() uint64 { return h.logs.Dropped() }

// DeliveredLogEvents counts the console records the endpoint held.
func (h *DirectOwner) DeliveredLogEvents() uint64 { return h.delivered.Load() }

// Done is closed when the session has ended, from either side: Close, the
// server's revocation, or the server's own end.
func (h *DirectOwner) Done() <-chan struct{} { return h.ctx.Done() }

// Close ends the session from the task service's side. It starts the same steps as a
// revocation and returns without waiting for them, or for running requests.
func (h *DirectOwner) Close() error {
	h.stopEndpoint()
	return nil
}

// Create copies mutable fields: the call can outlive its caller.
func (h *DirectOwner) Create(ctx context.Context, request api.CreateRequest) (api.Created, error) {
	request.BundleIdentity = cloneBundleIdentity(request.BundleIdentity)
	request.Env = maps.Clone(request.Env)
	request.Bindings = request.Bindings.Clone()
	r := directCall(h, ctx, api.MethodCreate, func(ctx context.Context, owner ownerEndpoint) (api.Created, error) {
		return h.server.ownerCreate(ctx, owner, request)
	})
	return r.value, r.err
}

func (h *DirectOwner) Start(ctx context.Context, key api.TaskKey) error {
	return directCall(h, ctx, api.MethodStart, func(ctx context.Context, owner ownerEndpoint) (api.EmptyResult, error) {
		return h.server.ownerStart(ctx, owner, api.TaskKeyRequest{Key: key})
	}).err
}

// Stop copies the request's deadline: the call can outlive its caller.
func (h *DirectOwner) Stop(ctx context.Context, key api.TaskKey, request api.StopRequest) error {
	payload := api.StopTaskRequest{Key: key, Signal: request.Signal}
	if request.DeadlineUnixMS != nil {
		deadline := *request.DeadlineUnixMS
		payload.DeadlineUnixMS = &deadline
	}
	return directCall(h, ctx, api.MethodStop, func(ctx context.Context, owner ownerEndpoint) (api.EmptyResult, error) {
		return h.server.ownerStop(ctx, owner, payload)
	}).err
}

func (h *DirectOwner) AbortCreate(ctx context.Context, ownerSession string, sequence uint64, taskID string) error {
	payload := api.AbortCreateRequest{OwnerSession: ownerSession, CreateSequence: sequence, TaskID: taskID}
	return directCall(h, ctx, api.MethodAbortCreate, func(ctx context.Context, owner ownerEndpoint) (api.EmptyResult, error) {
		return h.server.ownerAbortCreate(ctx, owner, payload)
	}).err
}

func (h *DirectOwner) State(ctx context.Context, key api.TaskKey) (api.Snapshot, error) {
	r := directCall(h, ctx, api.MethodState, func(ctx context.Context, owner ownerEndpoint) (api.Snapshot, error) {
		return h.server.ownerState(ctx, owner, api.TaskKeyRequest{Key: key})
	})
	return r.value, r.err
}

// Wait gives the Manager the caller's deadline, if any; the Manager's deadline
// answer is the caller's context.DeadlineExceeded.
func (h *DirectOwner) Wait(ctx context.Context, key api.TaskKey) (api.Exit, error) {
	payload := api.WaitTaskRequest{Key: key}
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			deadlineMS := deadline.UnixMilli()
			payload.DeadlineUnixMS = &deadlineMS
		}
	}
	r := directCall(h, ctx, api.MethodWait, func(ctx context.Context, owner ownerEndpoint) (api.Exit, error) {
		return h.server.ownerWait(ctx, owner, payload)
	})
	var remote api.RemoteError
	if errors.As(r.err, &remote) && remote.Code == api.CodeDeadlineExceeded {
		r.err = context.DeadlineExceeded
	}
	return r.value, r.err
}

// AwaitTaskGone waits until the Manager has ended the task's record; see
// Manager.AwaitTaskGone.
func (h *DirectOwner) AwaitTaskGone(ctx context.Context, key api.TaskKey) error {
	return directCall(h, ctx, api.MethodAwaitTaskGone, func(ctx context.Context, owner ownerEndpoint) (api.EmptyResult, error) {
		return h.server.ownerAwaitTaskGone(ctx, owner, api.TaskKeyRequest{Key: key})
	}).err
}

func (h *DirectOwner) Delete(ctx context.Context, key api.TaskKey) error {
	return directCall(h, ctx, api.MethodDelete, func(ctx context.Context, owner ownerEndpoint) (api.EmptyResult, error) {
		return h.server.ownerDelete(ctx, owner, api.TaskKeyRequest{Key: key})
	}).err
}

func (h *DirectOwner) FinalizeTask(ctx context.Context, key api.TaskKey) error {
	return directCall(h, ctx, api.MethodFinalizeTask, func(ctx context.Context, owner ownerEndpoint) (api.EmptyResult, error) {
		return h.server.ownerFinalizeTask(ctx, owner, api.TaskKeyRequest{Key: key})
	}).err
}

func (h *DirectOwner) LookupTask(ctx context.Context, taskID string) (api.Snapshot, error) {
	r := directCall(h, ctx, api.MethodLookupTask, func(ctx context.Context, owner ownerEndpoint) (api.Snapshot, error) {
		return h.server.ownerLookupTask(ctx, owner, api.LookupTaskRequest{TaskID: taskID})
	})
	return r.value, r.err
}

func (h *DirectOwner) ReadPodCgroup(ctx context.Context, key api.TaskKey, operation string) (api.PodCgroupResult, error) {
	r := directCall(h, ctx, api.MethodReadPodCgroup, func(ctx context.Context, owner ownerEndpoint) (api.PodCgroupResult, error) {
		return h.server.ownerReadPodCgroup(ctx, owner, api.PodCgroupRequest{Key: key, Operation: operation})
	})
	return r.value, r.err
}

// Stats is the measurement of an app task's isolate; see Manager.Stats.
func (h *DirectOwner) Stats(ctx context.Context, key api.TaskKey) (api.AppStats, error) {
	r := directCall(h, ctx, api.MethodStats, func(ctx context.Context, owner ownerEndpoint) (api.AppStats, error) {
		return h.server.ownerStats(ctx, owner, api.TaskKeyRequest{Key: key})
	})
	return r.value, r.err
}

// PublishTaskServiceSocket joins api.ErrResultUnknown to the error of a publication
// that started and whose answer did not reach the caller: the Manager may
// have saved the pin, so the error cannot authorize unlinking the socket.
func (h *DirectOwner) PublishTaskServiceSocket(ctx context.Context, address string, device, inode uint64) error {
	payload := api.PublishTaskServiceSocketRequest{Address: address, Device: device, Inode: inode}
	r := directCall(h, ctx, api.MethodPublishTaskServiceSocket, func(ctx context.Context, owner ownerEndpoint) (api.EmptyResult, error) {
		return h.server.ownerPublishTaskServiceSocket(ctx, owner, payload)
	})
	if r.err != nil && r.started && !r.answered {
		return errors.Join(api.ErrResultUnknown, r.err)
	}
	return r.err
}

// BeginTaskServiceSocketRetirement requires a bounded context, whose deadline it
// gives the Manager as the call's bound; the record carries the retirement
// deadline the Manager decided.
func (h *DirectOwner) BeginTaskServiceSocketRetirement(ctx context.Context) (api.TaskServiceSocketRecord, error) {
	if ctx == nil {
		return api.TaskServiceSocketRecord{}, errors.New("task service: BeginTaskServiceSocketRetirement requires a bounded context")
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return api.TaskServiceSocketRecord{}, errors.New("task service: BeginTaskServiceSocketRetirement requires a bounded context")
	}
	if err := ctx.Err(); err != nil {
		return api.TaskServiceSocketRecord{}, err
	}
	payload := api.BeginTaskServiceSocketRetirementRequest{DeadlineUnixNanos: deadline.UnixNano()}
	r := directCall(h, ctx, api.MethodBeginTaskServiceSocketRetirement, func(ctx context.Context, owner ownerEndpoint) (api.TaskServiceSocketRecord, error) {
		return h.server.ownerBeginTaskServiceSocketRetirement(ctx, owner, payload)
	})
	return r.value, r.err
}

// BeginTaskServiceSocketRetirementRetained delivers the Manager's actual
// answer even if the initiating caller stops waiting after dispatch.
// sandboxEnding says that the runtime is shutting the sandbox's own ID down.
func (h *DirectOwner) BeginTaskServiceSocketRetirementRetained(ctx context.Context, sandboxEnding bool) <-chan api.TaskServiceRetirementOutcome {
	out := make(chan api.TaskServiceRetirementOutcome, 1)
	if ctx == nil {
		out <- api.TaskServiceRetirementOutcome{Err: api.ErrFailedPrecondition, Definitive: true}
		return out
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		out <- api.TaskServiceRetirementOutcome{Err: api.ErrFailedPrecondition, Definitive: true}
		return out
	}
	payload := api.BeginTaskServiceSocketRetirementRequest{DeadlineUnixNanos: deadline.UnixNano(), SandboxEnding: sandboxEnding}
	go directCallRetained(h, ctx, api.MethodBeginTaskServiceSocketRetirement, func(callCtx context.Context, owner ownerEndpoint) (api.TaskServiceSocketRecord, error) {
		return h.server.ownerBeginTaskServiceSocketRetirement(callCtx, owner, payload)
	}, func(record api.TaskServiceSocketRecord, err error, definitive bool) {
		out <- api.TaskServiceRetirementOutcome{Record: record, Err: err, Definitive: definitive}
	})
	return out
}

func (h *DirectOwner) ClearTaskServiceSocket(ctx context.Context, record api.TaskServiceSocketRecord) error {
	payload := api.ClearTaskServiceSocketRequest{ExpectedIdentity: record.Identity, Device: record.Device, Inode: record.Inode}
	return directCall(h, ctx, api.MethodClearTaskServiceSocket, func(ctx context.Context, owner ownerEndpoint) (api.EmptyResult, error) {
		return h.server.ownerClearTaskServiceSocket(ctx, owner, payload)
	}).err
}

// TaskServiceContact waits for the snapshot slot, which a cancelled earlier
// call holds until the Manager answers it: a disconnect cannot overtake a late
// connect.
func (h *DirectOwner) TaskServiceContact(ctx context.Context, request api.TaskServiceContactRequest) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return directCall(h, api.WithSnapshotSlotWait(ctx), api.MethodTaskServiceContact, func(ctx context.Context, owner ownerEndpoint) (api.EmptyResult, error) {
		return h.server.ownerTaskServiceContact(ctx, owner, request)
	}).err
}
