package podfront

import (
	"context"
	"fmt"
	"time"
)

// sandboxLock is a stable per-sandbox semaphore shared by all Registry writers.
// Its token is initialized once and is never closed or replaced.
type sandboxLock struct {
	token chan struct{}
}

func newSandboxLock() *sandboxLock {
	lock := &sandboxLock{token: make(chan struct{}, 1)}
	lock.token <- struct{}{}
	return lock
}

func (l *sandboxLock) Lock() {
	<-l.token
}

func (l *sandboxLock) Unlock() {
	select {
	case l.token <- struct{}{}:
	default:
		panic("sync: unlock of unlocked front sandbox lock")
	}
}

// LockContext acquires the same exclusion as Lock while respecting the
// caller's original finite deadline and the Registry lifetime cancellation.
func (l *sandboxLock) LockContext(ctx, lifetime context.Context) error {
	return l.lockContextWithClock(ctx, lifetime, time.Now)
}

func (l *sandboxLock) lockContextWithClock(ctx, lifetime context.Context, now func() time.Time) error {
	if l == nil || ctx == nil || lifetime == nil || now == nil {
		return fmt.Errorf("%w: nil Registry lock input", ErrInvalidRegistryConfig)
	}
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		return fmt.Errorf("%w: Registry lock requires a finite caller deadline", ErrInvalidRegistryConfig)
	}
	if err := sandboxLockContextError(ctx, lifetime, deadline, now()); err != nil {
		return err
	}

	remaining := time.Until(deadline)
	if remaining <= 0 {
		return context.DeadlineExceeded
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-l.token:
		if err := sandboxLockContextError(ctx, lifetime, deadline, now()); err != nil {
			l.Unlock()
			return err
		}
		return nil
	case <-ctx.Done():
		return sandboxLockContextError(ctx, lifetime, deadline, now())
	case <-lifetime.Done():
		return ErrRegistryStopping
	case <-timer.C:
		return context.DeadlineExceeded
	}
}

func sandboxLockContextError(ctx, lifetime context.Context, deadline, now time.Time) error {
	if lifetime.Err() != nil {
		return ErrRegistryStopping
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !now.Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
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
