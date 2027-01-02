package manager

import (
	"context"
	"errors"
	"time"

	"github.com/runv8/runv8/internal/adapters/task/api"
)

var (
	ErrStatsBudgetExceeded  = api.ErrStatsBudgetExceeded
	ErrHostStatsUnavailable = api.ErrHostStatsUnavailable
)

const statsObservationBudget = 250 * time.Millisecond

func (m *Manager) lockForStats(ctx, statsCtx context.Context) error {
	for {
		if err := statsContextError(ctx, statsCtx); err != nil {
			return err
		}
		if m.mu.TryLock() {
			if err := statsContextError(ctx, statsCtx); err != nil {
				m.mu.Unlock()
				return err
			}
			return nil
		}

		deadline, ok := statsCtx.Deadline()
		if !ok {
			return ErrStatsBudgetExceeded
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return ErrStatsBudgetExceeded
		}
		pause := time.Millisecond
		if remaining < pause {
			pause = remaining
		}
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
		case <-statsCtx.Done():
		case <-timer.C:
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}
}

func statsContextError(ctx, statsCtx context.Context) error {
	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(statsCtx.Err(), context.Canceled) {
		return context.Canceled
	}
	if ctx.Err() != nil || statsCtx.Err() != nil {
		return ErrStatsBudgetExceeded
	}
	deadline, ok := statsCtx.Deadline()
	if ok && !time.Now().Before(deadline) {
		return ErrStatsBudgetExceeded
	}
	return nil
}
