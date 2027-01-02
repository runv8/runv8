package api

import "context"

type snapshotSlotWaitKey struct{}

// WithSnapshotSlotWait marks a snapshot call that waits for the connection's
// snapshot slot, bounded by its context, instead of failing busy. The queue
// forwards its calls with this mark: a cancelled call returns while its slot
// stays held until the Manager answers, and the next queued call must wait
// for that slot rather than fail.
func WithSnapshotSlotWait(ctx context.Context) context.Context {
	return context.WithValue(ctx, snapshotSlotWaitKey{}, true)
}

// WaitsForSnapshotSlot reports whether ctx carries the snapshot-wait mark.
func WaitsForSnapshotSlot(ctx context.Context) bool {
	wait, _ := ctx.Value(snapshotSlotWaitKey{}).(bool)
	return wait
}
