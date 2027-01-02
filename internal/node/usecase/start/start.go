package start

import (
	"context"

	"github.com/runv8/runv8/internal/node/domain/instance"
)

// Operations are called with the caller's state lock held, except for Lock.
// Admit reports whether an Initialize was written. Check applies any failure
// and returns its outcome, or signals that Start must wait or can publish.
type Operations struct {
	Admit     func() (bool, error)
	Lifecycle func() context.Context
	Check     func() (instance.StartDecision, error)
	Publish   func()
	Changed   func() <-chan struct{}
	Unlock    func()
	Lock      func()
	WaitDone  func(error)
}

// Run admits the start and waits for a written Initialize to be decided.
// The caller holds the lock on entry and Run releases it before returning.
func Run(ctx context.Context, ops Operations) error {
	written, err := ops.Admit()
	if written {
		err = await(ctx, ops.Lifecycle(), ops)
		ops.WaitDone(err)
	}
	ops.Unlock()
	return err
}

func await(ctx, lifecycle context.Context, ops Operations) error {
	for {
		decision, err := ops.Check()
		switch decision {
		case instance.StartWait:
			changed := ops.Changed()
			ops.Unlock()
			select {
			case <-changed:
			case <-ctx.Done():
			case <-lifecycle.Done():
			}
			ops.Lock()
		case instance.StartPublish:
			ops.Publish()
			return nil
		default:
			return err
		}
	}
}
