package manager

import (
	"context"
	"fmt"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/node/domain/routing"
	"github.com/runv8/runv8/internal/node/usecase/invoke"
)

// FrontInvoke runs one call of handle for a Pod's Front (the caller is the
// sandbox's committed Front, inside this process). The call goes
// to the sandbox's one running app task, with the task's next invoke sequence.
// The caller owns the returned reservation on success.
func (m *Manager) FrontInvoke(ctx context.Context, sandboxID, requestID, inputJSON string) (hostproto.InvokeResult, func(), error) {
	// The answer may come long after the call has to have entered.
	entry := min(time.Now().Add(m.cfg.Times.EntryDeadline()).UnixMilli(), m.deadlineUnixMS(ctx))
	request := InvokeRequest{RequestID: requestID, InputJSON: inputJSON, DeadlineUnixMS: entry}
	return m.invoke(ctx, request, func() (*taskRecord, error) {
		return m.frontTaskLocked(sandboxID)
	})
}

// frontTaskLocked is the task a Pod's request goes to: the sandbox's one app task whose Start
// published, that is live and whose Front has not ended. FrontInvoke and the publication of a
// Pod's word ask it.
func (m *Manager) frontTaskLocked(sandboxID string) (*taskRecord, error) {
	if !routing.FrontAvailable(m.ready, m.poisoned) {
		return nil, ErrManagerNotReady
	}
	var selected routing.Selection[taskRecord]
	for _, task := range m.sandboxTasks[sandboxID] {
		if !routing.RequestCandidate(task.Kind == TaskApp, task.Finalized,
			func() bool { return startPublished(task) },
			func() bool { return task.settle == settleLive }) ||
			m.endedFronts[sandboxID][task.Front] {
			continue
		}
		if !selected.Add(task) {
			return nil, fmt.Errorf("%w: more than one running app container in the Pod", ErrFailedPrecondition)
		}
	}
	if selected.Target == nil {
		return nil, fmt.Errorf("%w: no running app container in the Pod", ErrFailedPrecondition)
	}
	return selected.Target, nil
}

// invoke runs one call on the task resolve returns; resolve runs under m.mu,
// once to choose the task its request is built for, and again in the hold
// that writes it, which writes only if resolve still returns the same task.
// A zero InvokeSequence takes the task's next sequence in that hold.
func (m *Manager) invoke(ctx context.Context, request InvokeRequest, resolve func() (*taskRecord, error)) (_ hostproto.InvokeResult, _ func(), resultErr error) {
	if ctx == nil || request.RequestID == "" || len(request.RequestID) > 128 {
		return hostproto.InvokeResult{}, nil, ErrFailedPrecondition
	}
	input, valid := hostproto.CheckInvokeInput(request.InputJSON)
	if !valid {
		return hostproto.InvokeResult{}, nil, ErrFailedPrecondition
	}
	stage := "validate"
	if m.cfg.Diag != nil {
		defer func() { m.logOperationDeadline(ctx, api.MethodInvoke, stage, resultErr) }()
	}
	if limit := time.Now().Add(m.cfg.Times.MaxWireDeadline).UnixMilli(); request.DeadlineUnixMS <= 0 {
		request.DeadlineUnixMS = m.deadlineUnixMS(ctx)
	} else if request.DeadlineUnixMS > limit {
		request.DeadlineUnixMS = limit
	}
	if time.Now().UnixMilli() >= request.DeadlineUnixMS {
		return hostproto.InvokeResult{}, nil, context.DeadlineExceeded
	}
	outcome, err := invoke.Dispatch(invoke.DispatchOperations[*taskRecord, hostproto.TaskKey, *hostproto.InvokeBuild, invokeOutcome]{
		Lock:    func() { m.lockRPC(ctx) },
		Unlock:  m.unlockRPC,
		Resolve: resolve,
		Key:     func(task *taskRecord) hostproto.TaskKey { return task.Key },
		Build: func(key hostproto.TaskKey) (*hostproto.InvokeBuild, error) {
			built, err := hostproto.BuildInvoke(key, input, request.DeadlineUnixMS)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", ErrFailedPrecondition, err)
			}
			return built, nil
		},
		TargetChanged: func() error {
			return fmt.Errorf("%w: the Pod's running app container changed", ErrFailedPrecondition)
		},
		Write: func(task *taskRecord, built *hostproto.InvokeBuild) (chan invokeOutcome, error) {
			return m.writeTaskInvokeLocked(ctx, task, request, built)
		},
	})
	if err != nil {
		return hostproto.InvokeResult{}, nil, err
	}
	stage = "dispatched"
	result, received := invoke.Wait(ctx, outcome)
	if !received {
		return hostproto.InvokeResult{}, nil, fmt.Errorf("%w: %v", ErrResultUnknown, ctx.Err())
	}
	return result.output, result.release, result.err
}

// deadlineUnixMS is the wire deadline of an Initialize or an Invoke asked with
// ctx: that of ctx, and at most manager.max_wire_deadline ahead, so its answer
// is due within a bounded time of its write (the Host client fails a
// connection whose request is still unanswered its time past the deadline, or
// past the end of the write if that came later).
func (m *Manager) deadlineUnixMS(ctx context.Context) int64 {
	limit := time.Now().Add(m.cfg.Times.MaxWireDeadline)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(limit) {
		return deadline.UnixMilli()
	}
	return limit.UnixMilli()
}
