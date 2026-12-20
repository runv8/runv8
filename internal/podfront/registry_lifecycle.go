package podfront

import (
	"context"
	"fmt"
)

// BeginShutdown prevents new Registry-owned workers from starting and cancels
// the lifetime shared by in-flight Ensure operations and exit observers. It
// does not wait for those workers; callers must keep the runtime lock until
// WaitStopped succeeds.
func (r *Registry) BeginShutdown() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if !r.closing {
		r.closing = true
		// Complete cancellation before releasing the admission gate. That way
		// every concurrent caller that observes shutdown has crossed the same
		// cancellation boundary before it can begin a join.
		if r.cancelLife != nil {
			r.cancelLife()
		}
		go func() {
			r.workers.Wait()
			close(r.stopped)
		}()
	}
	r.mu.Unlock()
}

// WaitStopped waits for all Registry-owned Ensure and observer workers after
// initiating shutdown. The caller's absolute teardown deadline bounds this
// wait; a timeout leaves the Registry and its backing resources owned by the
// caller.
func (r *Registry) WaitStopped(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		return fmt.Errorf("%w: nil Registry shutdown context", ErrInvalidRegistryConfig)
	}
	r.BeginShutdown()
	select {
	case <-r.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
