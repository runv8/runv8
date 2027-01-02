package manager

import (
	"context"
	"time"

	"github.com/runv8/runv8/internal/adapters/bootstrap/launchsvc"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// ipcEndpoint is one endpoint the IPC server tracks for server shutdown and
// sandbox quiescence: a socket connection or an in-process task service.
type ipcEndpoint interface {
	// ownedBy reports whether the endpoint is in the sandbox's IPC scope.
	ownedBy(sandbox string) bool
	// stop begins closing the endpoint.
	stop()
	// joined is closed once the endpoint's work has finished.
	joined() <-chan struct{}
}

// ownerEndpoint is an in-process task service's endpoint: its owner capability once
// registered, and its log delivery.
type ownerEndpoint interface {
	ipcEndpoint
	// capability adds the endpoint's owner capability to ctx; an endpoint
	// without one is refused.
	capability(ctx context.Context) (context.Context, error)
	// deliverLogs adds a Host's console records if the endpoint's lease is
	// live; a record its queue cannot hold is not passed on.
	deliverLogs(items []logbuf.Item[hostproto.TaskKey])
	// close revokes the endpoint after a failed bootstrap; it does not wait.
	close()
}

// The owner calls below run one registered request for an endpoint: they take
// the endpoint's capability, convert the API request, apply the checks that
// reject a request value, call the Manager and record a refused or internal
// outcome. ctx carries the request's diagnostic keys.

func (s *IPCServer) ownerCreate(ctx context.Context, owner ownerEndpoint, payload api.CreateRequest) (_ api.Created, err error) {
	defer s.recordOwnerCall(ctx, api.MethodCreate, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.Created{}, err
	}
	return s.manager.Create(ctx, createRequestFromAPI(payload))
}

func (s *IPCServer) ownerStart(ctx context.Context, owner ownerEndpoint, payload api.TaskKeyRequest) (_ api.EmptyResult, err error) {
	defer s.recordOwnerCall(ctx, api.MethodStart, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.EmptyResult{}, err
	}
	request := taskKeyRequestFromAPI(payload)
	return api.EmptyResult{}, s.manager.Start(ctx, request.Key)
}

func (s *IPCServer) ownerStop(ctx context.Context, owner ownerEndpoint, payload api.StopTaskRequest) (_ api.EmptyResult, err error) {
	defer s.recordOwnerCall(ctx, api.MethodStop, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.EmptyResult{}, err
	}
	request := stopTaskRequestFromAPI(payload)
	stopRequest := StopRequest{Signal: request.Signal, DeadlineUnixMS: request.DeadlineUnixMS}
	return api.EmptyResult{}, s.manager.Stop(ctx, request.Key, stopRequest)
}

func (s *IPCServer) ownerAbortCreate(ctx context.Context, owner ownerEndpoint, request api.AbortCreateRequest) (_ api.EmptyResult, err error) {
	defer s.recordOwnerCall(ctx, api.MethodAbortCreate, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.EmptyResult{}, err
	}
	return api.EmptyResult{}, s.manager.AbortCreate(ctx, request.OwnerSession, request.CreateSequence, request.TaskID)
}

func (s *IPCServer) ownerState(ctx context.Context, owner ownerEndpoint, payload api.TaskKeyRequest) (_ api.Snapshot, err error) {
	defer s.recordOwnerCall(ctx, api.MethodState, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.Snapshot{}, err
	}
	request := taskKeyRequestFromAPI(payload)
	snapshot, err := s.manager.State(ctx, request.Key)
	return apiSnapshot(snapshot), err
}

func (s *IPCServer) ownerLookupTask(ctx context.Context, owner ownerEndpoint, request api.LookupTaskRequest) (_ api.Snapshot, err error) {
	defer s.recordOwnerCall(ctx, api.MethodLookupTask, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.Snapshot{}, err
	}
	snapshot, err := s.manager.LookupTask(ctx, request.TaskID)
	return apiSnapshot(snapshot), err
}

func (s *IPCServer) ownerReadPodCgroup(ctx context.Context, owner ownerEndpoint, payload api.PodCgroupRequest) (_ api.PodCgroupResult, err error) {
	defer s.recordOwnerCall(ctx, api.MethodReadPodCgroup, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.PodCgroupResult{}, err
	}
	return s.manager.ReadPodCgroup(ctx, taskKeyFromAPI(payload.Key), payload.Operation)
}

func (s *IPCServer) ownerStats(ctx context.Context, owner ownerEndpoint, request api.TaskKeyRequest) (_ api.AppStats, err error) {
	defer s.recordOwnerCall(ctx, api.MethodStats, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.AppStats{}, err
	}
	return s.manager.Stats(ctx, taskKeyFromAPI(request.Key))
}

// ownerWait bounds the wait by the request's absolute deadline, if it has one;
// a deadline that is not positive is refused.
func (s *IPCServer) ownerWait(ctx context.Context, owner ownerEndpoint, payload api.WaitTaskRequest) (_ api.Exit, err error) {
	defer s.recordOwnerCall(ctx, api.MethodWait, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.Exit{}, err
	}
	if payload.DeadlineUnixMS != nil {
		if *payload.DeadlineUnixMS <= 0 {
			return api.Exit{}, ErrFailedPrecondition
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.UnixMilli(*payload.DeadlineUnixMS))
		defer cancel()
	}
	exit, err := s.manager.Wait(ctx, taskKeyFromAPI(payload.Key))
	return apiExit(exit), err
}

func (s *IPCServer) ownerAwaitTaskGone(ctx context.Context, owner ownerEndpoint, payload api.TaskKeyRequest) (api.EmptyResult, error) {
	ctx, err := owner.capability(ctx)
	if err == nil {
		err = s.manager.AwaitTaskGone(ctx, taskKeyFromAPI(payload.Key))
	}
	s.recordOwnerCall(ctx, api.MethodAwaitTaskGone, &err)
	return api.EmptyResult{}, err
}

func (s *IPCServer) ownerDelete(ctx context.Context, owner ownerEndpoint, payload api.TaskKeyRequest) (_ api.EmptyResult, err error) {
	defer s.recordOwnerCall(ctx, api.MethodDelete, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.EmptyResult{}, err
	}
	request := taskKeyRequestFromAPI(payload)
	return api.EmptyResult{}, s.manager.Delete(ctx, request.Key)
}

func (s *IPCServer) ownerFinalizeTask(ctx context.Context, owner ownerEndpoint, payload api.TaskKeyRequest) (_ api.EmptyResult, err error) {
	defer s.recordOwnerCall(ctx, api.MethodFinalizeTask, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.EmptyResult{}, err
	}
	request := taskKeyRequestFromAPI(payload)
	return api.EmptyResult{}, s.manager.FinalizeTask(ctx, request.Key)
}

func (s *IPCServer) ownerTaskServiceContact(ctx context.Context, owner ownerEndpoint, payload api.TaskServiceContactRequest) (_ api.EmptyResult, err error) {
	defer s.recordOwnerCall(ctx, api.MethodTaskServiceContact, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.EmptyResult{}, err
	}
	return api.EmptyResult{}, s.manager.TaskServiceContact(ctx, payload)
}

func (s *IPCServer) ownerPublishTaskServiceSocket(ctx context.Context, owner ownerEndpoint, payload api.PublishTaskServiceSocketRequest) (_ api.EmptyResult, err error) {
	defer s.recordOwnerCall(ctx, api.MethodPublishTaskServiceSocket, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.EmptyResult{}, err
	}
	return api.EmptyResult{}, s.publishTaskServiceSocket(ctx, publishTaskServiceSocketRequestFromAPI(payload))
}

// ownerBeginTaskServiceSocketRetirement bounds the call by the request's
// absolute deadline, which must be in the future. The retirement deadline is not
// the request's: the Manager decides it when the Begin commits.
func (s *IPCServer) ownerBeginTaskServiceSocketRetirement(ctx context.Context, owner ownerEndpoint, request api.BeginTaskServiceSocketRetirementRequest) (_ api.TaskServiceSocketRecord, err error) {
	defer s.recordOwnerCall(ctx, api.MethodBeginTaskServiceSocketRetirement, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.TaskServiceSocketRecord{}, err
	}
	deadline, err := managerRetirementDeadline(request.DeadlineUnixNanos)
	if err != nil {
		return api.TaskServiceSocketRecord{}, err
	}
	beginCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	createWaitOver := ""
	record, err := s.beginTaskServiceSocketRetirement(beginCtx, request.SandboxEnding, &createWaitOver)
	if createWaitOver != "" {
		s.beginOrphanSandboxRetirement(createWaitOver)
	}
	return apiTaskServiceSocketRecord(record), err
}

func (s *IPCServer) ownerClearTaskServiceSocket(ctx context.Context, owner ownerEndpoint, payload api.ClearTaskServiceSocketRequest) (_ api.EmptyResult, err error) {
	defer s.recordOwnerCall(ctx, api.MethodClearTaskServiceSocket, &err)
	if ctx, err = owner.capability(ctx); err != nil {
		return api.EmptyResult{}, err
	}
	return api.EmptyResult{}, s.clearTaskServiceSocket(ctx, clearTaskServiceSocketRequestFromAPI(payload))
}

// recordOwnerCall records a refused owner request and an outcome answered as
// INTERNAL, under the request's diagnostic keys.
func (s *IPCServer) recordOwnerCall(ctx context.Context, method string, errp *error) {
	s.recordCallError(ctx, api.CallKindForMethod(method), method, *errp)
}

func (s *IPCServer) recordCallError(ctx context.Context, lane api.CallKind, method string, err error) {
	s.manager.logRPCAuthRefused(ctx, method, err)
	if err != nil && launchsvc.ErrorCode(err) == api.CodeInternal {
		d, _ := rpcDiagFrom(ctx)
		s.manager.logRPCInternal(d, lane, err)
	}
}

// heldCapability is an endpoint's owner capability, copied once under the
// endpoint's lock.
type heldCapability struct {
	owner *Owner
}

func (h heldCapability) capability(ctx context.Context) (context.Context, error) {
	if h.owner != nil {
		return ContextWithOwner(ctx, *h.owner), nil
	}
	return ctx, ErrInvalidOwner
}

// ownedBy: a connection is in the scope of the sandbox its bootstrap names.
func (c *rpcConn) ownedBy(sandbox string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sandbox == sandbox
}

func (c *rpcConn) joined() <-chan struct{} { return c.serveDone }
