package c

import (
	"context"
	"time"
)

func f(ctx context.Context, d time.Time, has bool) {
	var cancel context.CancelFunc
	if has {
		ctx, cancel = context.WithDeadline(ctx, d)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	defer cancel()
	_ = ctx
}
