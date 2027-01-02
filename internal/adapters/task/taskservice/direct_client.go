package taskservice

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// ManagerRegistrar registers a task service running inside the Manager with it, as the
// sandbox's owner. The client it returns calls the Manager directly; its
// errors are the Manager's, unwrapped. heldAll is what the Manager asks the
// task service: that each task of keys has a client's Wait under way on a
// connection that has not been hung up. The Manager calls it under its lock.
type ManagerRegistrar interface {
	RegisterOwner(ctx context.Context, sandboxID string, run rolerun.Identity, heldAll func(keys []api.TaskKey) bool) (ManagerClient, api.OwnerRegistration, error)
}

// registerManaged registers the Service's sandbox through registrar and
// returns the client wrapped for the task service's diagnostics. The sandbox
// identifier is checked first, as a dial checks it.
func registerManaged(ctx context.Context, registrar ManagerRegistrar, diagnostics managerRPCDiagnostics, sandboxID string, run rolerun.Identity, heldAll func([]api.TaskKey) bool) (ManagerClient, api.OwnerRegistration, error) {
	if err := validateSandboxID(sandboxID); err != nil {
		return nil, api.OwnerRegistration{}, err
	}
	if registrar == nil {
		return nil, api.OwnerRegistration{}, errors.New("manager is not serving")
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, api.OwnerRegistration{}, fmt.Errorf("create manager request nonce: %w", err)
	}
	if diagnostics.writer != nil {
		diagnostics.conn = nextTaskServiceDiagConnection()
	}
	client := &observedManagerClient{diag: diagnostics, nonce: hex.EncodeToString(nonce[:])}
	call := client.begin(ctx, api.MethodRegisterOwner, nil)
	inner, owner, err := registrar.RegisterOwner(ctx, sandboxID, run, heldAll)
	client.end(ctx, call, err, false)
	if err != nil {
		return nil, api.OwnerRegistration{}, err
	}
	client.ManagerClient = inner
	client.logRegistration(call, sandboxID)
	return client, owner, nil
}

// observedManagerClient wraps the Manager's direct client with the task service's
// records of each call: rpc.call and rpc.done at DEBUG, the task
// handler's manager_call, rpc.caller_ended, and rpc.response_rejected for a
// result the task service will refuse. Errors pass through unchanged.
type observedManagerClient struct {
	ManagerClient
	diag     managerRPCDiagnostics
	nonce    string
	sequence atomic.Uint64
	// closed is set by the task service's own Close; lost once the Manager is known
	// to have ended the session first.
	closed atomic.Bool
	lost   atomic.Bool
}

type observedCall struct {
	id        string
	method    string
	attempt   int64
	createSeq uint64
	started   time.Time
	trace     bool
}

func (c *observedManagerClient) begin(ctx context.Context, method string, payload any) *observedCall {
	if ctx == nil {
		ctx = context.Background()
	}
	call := &observedCall{trace: method != api.MethodTaskServiceContact}
	call.id = fmt.Sprintf("task-service.%s.%d", c.nonce, c.sequence.Add(1))
	call.method = method
	call.attempt = 1
	if attempt, ok := ctx.Value(managerRPCAttemptKey{}).(int64); ok && attempt > 1 {
		call.attempt = attempt
	}
	switch request := payload.(type) {
	case api.CreateRequest:
		call.createSeq = request.CreateSequence
	case api.AbortCreateRequest:
		call.createSeq = request.CreateSequence
	}
	if c.diag.writer.Debug() {
		call.started = time.Now()
		if call.trace {
			c.diag.writer.Emit(c.record(call, diag.LevelDebug, diag.EventRPCCall))
		}
		if record, ok := ctx.Value(taskHandlerKey{}).(*diag.Record); ok {
			r := *record
			r.Op = method
			r.Str(diag.FieldStage, "manager_call")
			r.Set(diag.IDReq, call.id).SetNum(diag.NumAttempt, call.attempt).SetNum(diag.NumConn, c.diag.conn)
			c.diag.writer.Emit(r)
		}
	}
	return call
}

// end records the call's outcome: rpc.caller_ended when the caller stopped
// waiting, otherwise rpc.done (always for a failure, for a success unless the
// call is a contact report), and rpc.response_rejected for a result that
// fails the task service's own check.
func (c *observedManagerClient) end(ctx context.Context, call *observedCall, err error, rejected bool) {
	if errors.Is(err, net.ErrClosed) && !c.closed.Load() {
		c.noteLost()
	}
	if c.diag.writer == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if rejected {
		r := c.record(call, diag.LevelWarn, diag.EventRPCResponseRejected)
		r.Result, r.Reason, r.Scope, r.Next = diag.ResultFailed, "response_payload", diag.ScopeService, diag.NextNone
		r.Str(diag.FieldClass, diag.ClassProtocol)
		c.diag.writer.Emit(r)
	}
	if !c.diag.writer.Debug() {
		return
	}
	if err != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		r := c.record(call, diag.LevelDebug, diag.EventRPCCallerEnded)
		r.Result = diag.ResultUnknown
		if errors.Is(err, context.DeadlineExceeded) {
			r.Result = diag.ResultExpired
		}
		c.diag.writer.Emit(r)
		return
	}
	if err == nil && !rejected && !call.trace {
		return
	}
	r := c.record(call, diag.LevelDebug, diag.EventRPCDone)
	switch {
	case rejected:
		r.Result, r.Reason = diag.ResultFailed, "protocol_frame"
	case err != nil:
		r.Result = diag.ResultFailed
		// The code the Manager would answer this error with on the wire; an
		// error the Manager does not map keeps its class instead.
		var remote api.RemoteError
		if errors.As(err, &remote) && publicManagerErrorCode(remote.Code) {
			r.Str(diag.FieldCode, remote.Code)
		} else if code, _ := api.ErrorCodeAndMessage(err); code != api.CodeInternal {
			r.Str(diag.FieldCode, code)
		} else {
			diag.Classify(err).Apply(&r)
		}
	default:
		r.Result = diag.ResultOK
		r.Str(diag.FieldCode, "OK")
	}
	r.Dur(time.Since(call.started))
	c.diag.writer.Emit(r)
}

func (c *observedManagerClient) record(call *observedCall, level diag.Level, event string) diag.Record {
	r := diag.New(level, event)
	r.Set(diag.IDSandbox, c.diag.sandbox)
	if c.diag.conn > 0 {
		r.SetNum(diag.NumConn, c.diag.conn)
	}
	if call != nil {
		r.Op = call.method
		r.Set(diag.IDReq, call.id).SetNum(diag.NumAttempt, call.attempt)
		if call.method == api.MethodCreate || call.method == api.MethodAbortCreate {
			r.SetNum(diag.NumCreateSeq, int64(call.createSeq))
		}
	}
	return r
}

func (c *observedManagerClient) logRegistration(call *observedCall, sandboxID string) {
	if c.diag.writer == nil {
		return
	}
	r := c.record(call, diag.LevelInfo, diag.EventTaskServiceManagerRegistered)
	r.Result = diag.ResultOK
	r.Set(diag.IDSandbox, sandboxID)
	c.diag.writer.Emit(r)
}

func (c *observedManagerClient) logEndpoint(level diag.Level, event, result, reason string) {
	if c.diag.writer == nil {
		return
	}
	r := c.record(nil, level, event)
	r.Result, r.Reason = result, reason
	if level == diag.LevelWarn {
		r.Scope, r.Next = diag.ScopeService, diag.NextNone
	}
	c.diag.writer.Emit(r)
}

// endpointClosed is called when the client's log queue has closed while
// the Service still runs; unless the task service closed the client, the Manager ended
// the session.
func (c *observedManagerClient) endpointClosed() {
	if !c.closed.Load() {
		c.noteLost()
	}
}

// noteLost counts the Manager's end of the session for the summary and
// records it, once, wherever it is first known: a call refused with
// net.ErrClosed, the log queue's close, or the session found ended when
// the task service closes the client.
func (c *observedManagerClient) noteLost() {
	if !c.lost.CompareAndSwap(false, true) {
		return
	}
	if c.diag.summary != nil {
		c.diag.summary.connectionsLost.Add(1)
	}
	c.logEndpoint(diag.LevelWarn, diag.EventTaskServiceManagerLost, diag.ResultLost, "peer_disconnected")
}

// sessionDone is the Manager client's own end of session, when it has one.
type sessionDone interface{ Done() <-chan struct{} }

func (c *observedManagerClient) Close() error {
	if !c.closed.Swap(true) {
		if session, ok := c.ManagerClient.(sessionDone); ok {
			select {
			case <-session.Done():
				c.noteLost()
			default:
			}
		}
	}
	return c.ManagerClient.Close()
}

func observe(c *observedManagerClient, ctx context.Context, method string, payload any, run func() error) error {
	call := c.begin(ctx, method, payload)
	err := run()
	c.end(ctx, call, err, false)
	return err
}

func (c *observedManagerClient) Create(ctx context.Context, request api.CreateRequest) (api.Created, error) {
	call := c.begin(ctx, api.MethodCreate, request)
	created, err := c.ManagerClient.Create(ctx, request)
	c.end(ctx, call, err, err == nil && c.diag.writer != nil && created.Generation.Validate() != nil)
	return created, err
}

func (c *observedManagerClient) Start(ctx context.Context, key api.TaskKey) error {
	return observe(c, ctx, api.MethodStart, nil, func() error { return c.ManagerClient.Start(ctx, key) })
}

func (c *observedManagerClient) Stop(ctx context.Context, key api.TaskKey, request api.StopRequest) error {
	return observe(c, ctx, api.MethodStop, nil, func() error { return c.ManagerClient.Stop(ctx, key, request) })
}

func (c *observedManagerClient) AbortCreate(ctx context.Context, ownerSession string, sequence uint64, taskID string) error {
	return observe(c, ctx, api.MethodAbortCreate, api.AbortCreateRequest{CreateSequence: sequence}, func() error {
		return c.ManagerClient.AbortCreate(ctx, ownerSession, sequence, taskID)
	})
}

func (c *observedManagerClient) State(ctx context.Context, key api.TaskKey) (api.Snapshot, error) {
	var snapshot api.Snapshot
	err := observe(c, ctx, api.MethodState, nil, func() (err error) { snapshot, err = c.ManagerClient.State(ctx, key); return })
	return snapshot, err
}

func (c *observedManagerClient) Wait(ctx context.Context, key api.TaskKey) (api.Exit, error) {
	call := c.begin(ctx, api.MethodWait, nil)
	exit, err := c.ManagerClient.Wait(ctx, key)
	c.end(ctx, call, err, err == nil && c.diag.writer != nil && !hasConfirmedExit(exit))
	return exit, err
}

func (c *observedManagerClient) AwaitTaskGone(ctx context.Context, key api.TaskKey) error {
	return observe(c, ctx, api.MethodAwaitTaskGone, nil, func() error { return c.ManagerClient.AwaitTaskGone(ctx, key) })
}

func (c *observedManagerClient) Delete(ctx context.Context, key api.TaskKey) error {
	return observe(c, ctx, api.MethodDelete, nil, func() error { return c.ManagerClient.Delete(ctx, key) })
}

func (c *observedManagerClient) FinalizeTask(ctx context.Context, key api.TaskKey) error {
	return observe(c, ctx, api.MethodFinalizeTask, nil, func() error { return c.ManagerClient.FinalizeTask(ctx, key) })
}

func (c *observedManagerClient) LookupTask(ctx context.Context, taskID string) (api.Snapshot, error) {
	var snapshot api.Snapshot
	err := observe(c, ctx, api.MethodLookupTask, nil, func() (err error) { snapshot, err = c.ManagerClient.LookupTask(ctx, taskID); return })
	return snapshot, err
}

func (c *observedManagerClient) Stats(ctx context.Context, key api.TaskKey) (api.AppStats, error) {
	var stats api.AppStats
	err := observe(c, ctx, api.MethodStats, nil, func() (err error) { stats, err = c.ManagerClient.Stats(ctx, key); return })
	return stats, err
}

func (c *observedManagerClient) PublishTaskServiceSocket(ctx context.Context, address string, device, inode uint64) error {
	return observe(c, ctx, api.MethodPublishTaskServiceSocket, nil, func() error {
		return c.ManagerClient.PublishTaskServiceSocket(ctx, address, device, inode)
	})
}

func (c *observedManagerClient) BeginTaskServiceSocketRetirement(ctx context.Context) (api.TaskServiceSocketRecord, error) {
	call := c.begin(ctx, api.MethodBeginTaskServiceSocketRetirement, nil)
	record, err := c.ManagerClient.BeginTaskServiceSocketRetirement(ctx)
	c.end(ctx, call, err, err == nil && c.socketRejected(ctx, record))
	return record, err
}

func (c *observedManagerClient) BeginTaskServiceSocketRetirementRetained(ctx context.Context, sandboxEnding bool) <-chan api.TaskServiceRetirementOutcome {
	call := c.begin(ctx, api.MethodBeginTaskServiceSocketRetirement, nil)
	retained := c.ManagerClient.BeginTaskServiceSocketRetirementRetained(ctx, sandboxEnding)
	out := make(chan api.TaskServiceRetirementOutcome, 1)
	go func() {
		result := <-retained
		c.end(ctx, call, result.Err, result.Err == nil && c.socketRejected(ctx, result.Record))
		out <- result
	}()
	return out
}

func (c *observedManagerClient) socketRejected(ctx context.Context, record api.TaskServiceSocketRecord) bool {
	if ctx == nil {
		return false
	}
	check, ok := ctx.Value(managerRPCSocketCheckKey{}).(func(api.TaskServiceSocketRecord) bool)
	return c.diag.writer != nil && ok && !check(record)
}

func (c *observedManagerClient) ClearTaskServiceSocket(ctx context.Context, record api.TaskServiceSocketRecord) error {
	return observe(c, ctx, api.MethodClearTaskServiceSocket, nil, func() error { return c.ManagerClient.ClearTaskServiceSocket(ctx, record) })
}

func (c *observedManagerClient) TaskServiceContact(ctx context.Context, request api.TaskServiceContactRequest) error {
	return observe(c, ctx, api.MethodTaskServiceContact, nil, func() error { return c.ManagerClient.TaskServiceContact(ctx, request) })
}

func (c *observedManagerClient) ReadPodCgroup(ctx context.Context, key api.TaskKey, operation string) (api.PodCgroupResult, error) {
	var result api.PodCgroupResult
	err := observe(c, ctx, api.MethodReadPodCgroup, nil, func() (err error) {
		result, err = c.ManagerClient.ReadPodCgroup(ctx, key, operation)
		return
	})
	return result, err
}

// The wire decoder accepts unknown error codes for compatibility. The log
// projects only the fixed public Manager codes, including legacy replies.
func publicManagerErrorCode(code string) bool {
	switch code {
	case api.CodeInternal, api.CodeMaxTasksPerHost, api.CodeRSSAdmissionThreshold, api.CodeInitializeFailed,
		api.CodeInitializeDeadlineExceeded, api.CodeInvokeQueueDeadlineExceeded, api.CodeInvokeDeadlineExceeded,
		api.CodeJSException, api.CodeInvalidResult, api.CodeResultTooLarge, api.CodeResultOutOfMemory, api.CodeUnsupportedImport,
		api.CodeInvokeWaitExceeded,
		api.CodeDeadlineExceeded, api.CodeFailedPrecondition, api.CodeHostWorkerBusy, api.CodeUnavailable,
		api.CodeCanceled, api.CodePermissionDenied, api.CodeNotFound, api.CodeTaskFinalized, api.CodeAlreadyExists,
		api.CodeResourceExhausted, api.CodeOutcomeUnknown, api.CodeInvalidArgument, api.CodeProtocol,
		api.CodeUnknownTask, api.CodeInvalidOwner, api.CodeUnauthenticated, api.CodeOwnerLeaseExpired,
		api.CodeStaleGeneration, api.CodeUncertainCleanup, api.CodeHostAdmittedNothing, api.CodeTaskEnding:
		return true
	}
	return false
}
