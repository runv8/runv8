package manager

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
)

var errHostNoSwapUnavailable = errors.New("managed Host NoSwap admission unavailable")

const hostNoSwapObservationAttempts = 3

// checkHostNoSwapAdmission observes only the originally captured READY pair.
// It never starts/replaces a Host or uses refusal as exit/cleanup authority.
// A Host found gone or replaced closes the group as a Host doubt.
func (m *Manager) checkHostNoSwapAdmission(ctx context.Context, group string, id supervisor.ProcessIdentity, backend hostpool.Backend) error {
	for range hostNoSwapObservationAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		checkCtx, cancel := context.WithTimeout(ctx, statsObservationBudget)
		err := m.observeHostNoSwap(checkCtx, group, id, backend)
		if err == nil {
			cancel()
			return nil
		}
		if errors.Is(err, hostpool.ErrHostProcessGone) {
			// The Host was found gone or replaced: evidence about the Host,
			// as wherever else it is observed (rss_admission.go).
			cancel()
			m.mu.Lock()
			m.raiseHostDoubtLocked(id, group, "host_lost")
			m.mu.Unlock()
			return fmt.Errorf("%w: %w", ErrFailedPrecondition, errHostNoSwapUnavailable)
		}
		stepTimedOut := errors.Is(err, context.DeadlineExceeded)
		deadline, _ := checkCtx.Deadline()
		if stepTimedOut && !time.Now().Before(deadline) {
			// A binding check can observe the absolute deadline before the context timer runs.
			<-checkCtx.Done()
		}
		localTimedOut := errors.Is(checkCtx.Err(), context.DeadlineExceeded)
		cancel()
		if !stepTimedOut || !localTimedOut {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Underlying /proc/cgroup/backend errors can contain private paths
	// and identifiers. Neither callers nor the task's Exit get that text.
	return fmt.Errorf("%w: %w", ErrFailedPrecondition, errHostNoSwapUnavailable)
}

func (m *Manager) observeHostNoSwap(checkCtx context.Context, group string, id supervisor.ProcessIdentity, backend hostpool.Backend) error {
	for phase := 0; phase < 2; phase++ {
		binding, err := m.deps.Hosts.CheckReadyBinding(checkCtx, group, id, backend)
		if errors.Is(err, hostpool.ErrHostProcessGone) {
			return err
		}
		if binding.Status == hostpool.ReadyBindingUnknown && err != nil {
			return err
		}
		if err != nil || binding.Status != hostpool.ReadyBindingExactReadyLive || binding.Identity != id {
			return errHostNoSwapUnavailable
		}
		if phase == 0 {
			if err := m.deps.Supervisor.CheckHostNoSwap(checkCtx, id); err != nil {
				// Of the Supervisor's three answers only two are evidence
				// about the Host: proven not live, and a record or cgroup that
				// names another process. "Could not tell" (an EMFILE, a parse
				// error, an absence no pidfd confirms) is an ordinary refusal.
				if errors.Is(err, supervisor.ErrNotLive) || errors.Is(err, supervisor.ErrIdentityMismatch) {
					return fmt.Errorf("%w: %v", hostpool.ErrHostProcessGone, err)
				}
				return err
			}
		}
	}
	return checkCtx.Err()
}
