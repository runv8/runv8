package podfront

import (
	"context"
	"fmt"
	"time"

	"github.com/runv8/runv8/internal/rolerun"
	"github.com/runv8/runv8/internal/supervisor"
)

// ForgetRetired drains this identity's observer before removing its retired
// record. The caller must already have released the Front and retired all
// consumers.
// This also cancels any outstanding failure callback. The caller must release
// locks that callback may need, and finish synchronous Resolve calls first.
// A still-pending Ensure worker is refused until its observer step has finished.
// A finite caller deadline bounds sandbox-lock waits and observer joining.
func (r *Registry) ForgetRetired(ctx context.Context, identity FrontIdentity) error {
	if r == nil || ctx == nil {
		return ErrInvalidRegistryConfig
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return fmt.Errorf("%w: forgetting requires a finite deadline", ErrInvalidRegistryConfig)
	}
	if identity.Validate() != nil || identity.Role != rolerun.RoleFront {
		return supervisor.ErrIdentityMismatch
	}
	if err := r.lockRegistryMuContext(ctx, deadline); err != nil {
		return err
	}
	if r.closing || r.lifetime.Err() != nil {
		r.mu.Unlock()
		return ErrRegistryStopping
	}
	lock := r.sandboxLocks[identity.SubjectID]
	if lock == nil {
		lock = newSandboxLock()
		r.sandboxLocks[identity.SubjectID] = lock
	}
	r.workers.Add(1)
	r.mu.Unlock()
	defer r.workers.Done()
	if err := lock.LockContext(ctx, r.lifetime); err != nil {
		return err
	}
	if err := r.checkForgetTargetLocked(identity); err != nil {
		lock.Unlock()
		return err
	}
	r.mu.Lock()
	if r.pendingEnsure[identity.SubjectID] != nil {
		r.mu.Unlock()
		lock.Unlock()
		return ErrFrontUncertain
	}
	observer := r.observers[identity.RunID]
	if observer != nil && observer.identity != identity {
		r.mu.Unlock()
		lock.Unlock()
		return supervisor.ErrIdentityMismatch
	}
	if observer != nil {
		observer.cancel()
	}
	r.mu.Unlock()
	// The observer may be taking this same sandbox lock or calling Manager.
	// Join without either Registry lock, then recheck the exact target.
	lock.Unlock()
	if observer != nil {
		select {
		case <-observer.done:
		case <-ctx.Done():
			return ctx.Err()
		case <-r.lifetime.Done():
			return ErrRegistryStopping
		}
	}
	if err := lock.LockContext(ctx, r.lifetime); err != nil {
		return err
	}
	defer lock.Unlock()
	if err := recoveryOperationContextErrorAt(ctx, r.lifetime, deadline, time.Now()); err != nil {
		return err
	}
	if err := r.checkForgetTargetLocked(identity); err != nil {
		return err
	}
	r.mu.Lock()
	pendingEnsure := r.pendingEnsure[identity.SubjectID] != nil
	r.mu.Unlock()
	if pendingEnsure {
		return ErrFrontUncertain
	}
	r.mu.Lock()
	delete(r.retired, identity.SubjectID)
	if r.observers[identity.RunID] == observer {
		delete(r.observers, identity.RunID)
	}
	r.mu.Unlock()
	return nil
}

// Called with the stable per-sandbox writer lock. An active or unresolved
// successor prevents forgetting, even when an older retired record still exists.
func (r *Registry) checkForgetTargetLocked(identity FrontIdentity) error {
	if _, found := r.loadFront(identity.SubjectID); found {
		return ErrFrontUncertain
	}
	if _, found := r.getBlocked(identity.SubjectID); found {
		return ErrFrontUncertain
	}
	if retired, found := r.loadRetired(identity.SubjectID); found && retired.Identity != identity {
		return supervisor.ErrIdentityMismatch
	}
	return nil
}
