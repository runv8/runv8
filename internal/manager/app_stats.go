package manager

import (
	"context"
	"errors"
	"fmt"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/hostproto"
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
	var zero api.AppStats
	if ctx == nil {
		return zero, ErrInvalidOwner
	}
	readCtx, cancel := context.WithTimeout(ctx, statsObservationBudget)
	defer cancel()
	if err := m.lockForStats(ctx, readCtx); err != nil {
		return zero, err
	}
	task, _, err := m.authorizeKeyLocked(readCtx, key)
	if err != nil {
		m.mu.Unlock()
		return zero, err
	}
	if task.Kind != TaskApp || !startPublished(task) || task.settle != settleLive {
		m.mu.Unlock()
		return zero, ErrFailedPrecondition
	}
	life := m.hostLifeOfLocked(task.Host)
	if life == nil || life.state != hostLive || life.step >= hostStepExitProven || task.backend == nil {
		m.mu.Unlock()
		return zero, ErrHostStatsUnavailable
	}
	answered := make(chan hostpool.CallResult, 1)
	m.takeHostCallLocked(life)
	task.backend.Call(readCtx, task.Key, hostproto.MethodStats, hostproto.EmptyPayload{}, func(result hostpool.CallResult) {
		m.mu.Lock()
		m.returnHostCallLocked(life)
		m.mu.Unlock()
		answered <- result
	})
	m.mu.Unlock()
	select {
	case result := <-answered:
		return statsOutcome(ctx, readCtx, result)
	case <-readCtx.Done():
		return zero, statsContextError(ctx, readCtx)
	}
}

// statsOutcome is a returned call's result as the caller's answer. The budget
// or the caller ending first is that end, whatever the call came back with: a
// refusal of a call withdrawn for it, or an answer that arrived as it ended,
// which the select in Stats may have preferred to the end.
func statsOutcome(ctx, readCtx context.Context, result hostpool.CallResult) (api.AppStats, error) {
	if err := statsContextError(ctx, readCtx); err != nil {
		return api.AppStats{}, err
	}
	return appStatsOf(result)
}

// appStatsOf is a Stats call's result as the caller's answer.
func appStatsOf(result hostpool.CallResult) (api.AppStats, error) {
	var zero api.AppStats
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
	return api.AppStats{
		HeapUsedBytes:  stats.HeapUsedBytes,
		HeapLimitBytes: stats.HeapLimitBytes,
		ExternalBytes:  stats.ExternalBytes,
		CPUNS:          stats.CPUNS,
	}, nil
}
