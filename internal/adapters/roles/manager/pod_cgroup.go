package manager

import (
	"context"
	"errors"
	"fmt"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// podCgroupRefusal is the answer to a Pod cgroup lookup that failed: the
// resolver's closed reason as the API's refusal at the bootstrap, whose fixed
// text is all a caller is given (the path, slice or systemd error behind it
// stays in the error chain); an error of no closed reason, such as the
// caller's own end, is wrapped as it was and keeps its own answer.
func podCgroupRefusal(err error) error {
	wrapped := fmt.Errorf("sandbox Pod cgroup: %w", err)
	var failure *podcgroup.Failure
	if errors.As(err, &failure) && api.KnownRefusalReason(failure.Reason) {
		return api.NewRefusal(failure.Reason, api.StageBootstrap, wrapped)
	}
	return wrapped
}

func (m *Manager) ReadPodCgroup(ctx context.Context, key hostproto.TaskKey, operation string) (api.PodCgroupResult, error) {
	var result api.PodCgroupResult
	if ctx == nil {
		return result, ErrInvalidOwner
	}
	readCtx, cancel := context.WithTimeout(ctx, statsObservationBudget)
	defer cancel()
	if err := m.lockForStats(ctx, readCtx); err != nil {
		return result, err
	}
	task, _, err := m.authorizeKeyLocked(readCtx, key)
	if err != nil {
		m.mu.Unlock()
		return result, err
	}
	if task.Kind != TaskInfra || (operation != api.PodCgroupMetrics && operation != api.PodCgroupLimits) ||
		!podReadEligible(task) {
		m.mu.Unlock()
		return result, ErrFailedPrecondition
	}
	m.mu.Unlock()
	// The sandbox's Front runs inside the Manager, in no Pod cgroup: there is
	// nothing of it to read there.
	return result, ErrHostStatsUnavailable
}

func podReadEligible(task *taskRecord) bool {
	// Infra Create already committed a live Front, so the request is admitted
	// before TaskService Start; terminal/fencing tasks confer no read.
	switch task.State {
	case StateCreated, StateStarting, StateRunning, StateStopping:
		return true
	default:
		return false
	}
}
