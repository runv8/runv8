package observe

import (
	"context"
	"time"
)

// AppStats is the isolate's measured memory and CPU use.
type AppStats struct {
	HeapUsedBytes  uint64
	HeapLimitBytes uint64
	ExternalBytes  uint64
	CPUNS          uint64
}

// StatsAnswer translates the received result only if it is still in budget.
type StatsAnswer func() (AppStats, error)

// ReadStats issues one observation. An expired budget or an ended caller
// takes precedence over an answer, even if the select received it first.
func ReadStats(ctx context.Context, budget time.Duration,
	begin func(caller, read context.Context) (<-chan StatsAnswer, error),
	contextError func(caller, read context.Context) error,
) (AppStats, error) {
	readCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	answered, err := begin(ctx, readCtx)
	if err != nil {
		return AppStats{}, err
	}
	select {
	case answer := <-answered:
		if err := contextError(ctx, readCtx); err != nil {
			return AppStats{}, err
		}
		return answer()
	case <-readCtx.Done():
		return AppStats{}, contextError(ctx, readCtx)
	}
}
