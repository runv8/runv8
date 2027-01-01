package manager

import (
	"context"
	"errors"
	"fmt"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"github.com/runv8/runv8/internal/node/usecase/observe"
)

// Stats reads what an app task's isolate uses, from the Host that runs it. It
// is an observation, and only that: it asks the Host once, counts the call in
// the Host's record like any other call so that the Host's end waits for it,
// and changes nothing else. Whatever goes wrong with the call (the Host
// refusing, gone or late) is the answer ErrHostStatsUnavailable or
// ErrStatsBudgetExceeded, and Stats itself raises no doubt about the Host. A
// call the Host never answers is like any other control call it never
// answers: the host connection fails host.control_answer_timeout after the call
// was written, and what a failed connection means for the Host is decided where
// it is for every call. The budget here bounds only how long the caller waits.
//
// The answer by the task's and the Host's state (rows are tried in order):
//
//	the owner is not the task's, or the key is unknown     the usual refusals
//	the task is not an app task                            ErrFailedPrecondition
//	its Start has not published, or its end has begun      ErrFailedPrecondition
//	no Host life, one ending or gone, or no backend        ErrHostStatsUnavailable
//	the Host's gate or transport refuses the call          ErrHostStatsUnavailable
//	the Host has nothing published for the task (its       ErrHostStatsUnavailable
//	  Initialize has not completed, or it is destroyed)
//	the Host answers after the budget, or not at all       ErrStatsBudgetExceeded
//	the Host answers with its numbers                      AppStats
func (m *Manager) Stats(ctx context.Context, key hostproto.TaskKey) (api.AppStats, error) {
	if ctx == nil {
		return api.AppStats{}, ErrInvalidOwner
	}
	stats, err := observe.ReadStats(ctx, statsObservationBudget,
		func(caller, read context.Context) (<-chan observe.StatsAnswer, error) {
			return m.beginStatsRead(caller, read, key)
		}, statsContextError)
	return api.AppStats(stats), err
}

// beginStatsRead authorizes the current task and issues the observation in
// the same hold, so Host retirement sees every observation it must wait for.
func (m *Manager) beginStatsRead(ctx, readCtx context.Context, key hostproto.TaskKey) (<-chan observe.StatsAnswer, error) {
	if err := m.lockForStats(ctx, readCtx); err != nil {
		return nil, err
	}
	task, _, err := m.authorizeKeyLocked(readCtx, key)
	if err != nil {
		m.mu.Unlock()
		return nil, err
	}
	if task.Kind != TaskApp || !startPublished(task) || task.settle != settleLive {
		m.mu.Unlock()
		return nil, ErrFailedPrecondition
	}
	life := m.hostLifeOfLocked(task.Host)
	if life == nil || life.state != hostLive || life.step >= hostStepExitProven || task.backend == nil {
		m.mu.Unlock()
		return nil, ErrHostStatsUnavailable
	}
	answered := make(chan observe.StatsAnswer, 1)
	m.takeHostCallLocked(life)
	task.backend.Call(readCtx, task.Key, hostproto.MethodStats, hostproto.EmptyPayload{}, func(result hostpool.CallResult) {
		m.mu.Lock()
		m.returnHostCallLocked(life)
		m.mu.Unlock()
		answered <- func() (observe.AppStats, error) { return appStatsOf(result) }
	})
	m.mu.Unlock()
	return answered, nil
}

// appStatsOf is a Stats call's result as the caller's answer.
func appStatsOf(result hostpool.CallResult) (observe.AppStats, error) {
	var zero observe.AppStats
	if result.Outcome != hostpool.CallAnswered {
		return zero, ErrHostStatsUnavailable
	}
	if answer := result.Response.Error; answer != nil {
		return zero, &hostpool.CallError{Method: hostproto.MethodStats, Code: answer.Code}
	}
	decoded, err := hostproto.DecodeResult(hostproto.MethodStats, result.Response.Result)
	stats, ok := decoded.(hostproto.StatsResult)
	if err != nil || !ok {
		return zero, errors.Join(ErrHostStatsUnavailable, fmt.Errorf("invalid Stats answer: %v", err))
	}
	return observe.AppStats{
		HeapUsedBytes:  stats.HeapUsedBytes,
		HeapLimitBytes: stats.HeapLimitBytes,
		ExternalBytes:  stats.ExternalBytes,
		CPUNS:          stats.CPUNS,
	}, nil
}
