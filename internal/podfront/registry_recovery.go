package podfront

import (
	"context"
	"fmt"
	"time"
)

// lockSandboxContext takes the sandbox's lock, which all Registry writers of the
// sandbox share, within the caller's finite deadline and the Registry's
// lifetime. It returns the function that gives the lock back.
func (r *Registry) lockSandboxContext(ctx context.Context, sandboxID string) (func(), error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return nil, fmt.Errorf("%w: Registry lock requires a finite caller deadline", ErrInvalidRegistryConfig)
	}
	if err := recoveryOperationContextErrorAt(ctx, r.lifetime, deadline, time.Now()); err != nil {
		return nil, err
	}
	unlock, locked := r.sandboxLocks.LockUnless(sandboxID, ctx.Done(), r.lifetime.Done())
	err := recoveryOperationContextErrorAt(ctx, r.lifetime, deadline, time.Now())
	if !locked {
		return nil, err // one of the two ended, so err says which
	}
	if err != nil {
		unlock()
		return nil, err
	}
	return unlock, nil
}

func (r *Registry) lockRegistryMuContext(ctx context.Context, deadline time.Time) error {
	for {
		if err := recoveryOperationContextErrorAt(ctx, r.lifetime, deadline, time.Now()); err != nil {
			return err
		}
		if r.mu.TryLock() {
			if err := recoveryOperationContextErrorAt(ctx, r.lifetime, deadline, time.Now()); err != nil {
				r.mu.Unlock()
				return err
			}
			return nil
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return context.DeadlineExceeded
		}
		delay := time.Millisecond
		if remaining < delay {
			delay = remaining
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return recoveryOperationContextErrorAt(ctx, r.lifetime, deadline, time.Now())
		case <-r.lifetime.Done():
			timer.Stop()
			return ErrRegistryStopping
		}
	}
}

func recoveryOperationContextErrorAt(ctx, lifetime context.Context, deadline, now time.Time) error {
	if lifetime == nil || lifetime.Err() != nil {
		return ErrRegistryStopping
	}
	if ctx == nil {
		return fmt.Errorf("%w: nil recovered retirement context", ErrInvalidRegistryConfig)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !now.Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}
