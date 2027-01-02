package recover

import (
	"context"
	"time"
)

// OwnerLoss recovers the original owner lifetime. A dead owner channel alone
// does not prove that its task service exited.
type OwnerLoss[P any] struct {
	Current        func() bool
	WatcherContext func() context.Context
	AttemptTimeout time.Duration
	RetryDelay     time.Duration
	Stop           func(context.Context) (P, error)
	Matches        func(P) bool
	Retire         func(P) error
	Fence          func(context.Context) error
}

func FinishLostOwner[P any](ops OwnerLoss[P]) {
	for {
		if !ops.Current() || ops.WatcherContext().Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(ops.WatcherContext(), ops.AttemptTimeout)
		proof, err := ops.Stop(ctx)
		completed := err == nil && ops.Matches(proof) && ops.Retire(proof) == nil && ops.Fence(ctx) == nil
		cancel()
		if completed {
			return
		}
		timer := time.NewTimer(ops.RetryDelay)
		select {
		case <-ops.WatcherContext().Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
