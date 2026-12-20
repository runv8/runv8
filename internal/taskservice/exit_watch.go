package taskservice

import (
	"context"

	tasktypes "github.com/containerd/containerd/api/types/task"
	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/diag"
)

// maxExitWaitersPerTask bounds the waiters of one task's exit watch.
const maxExitWaitersPerTask = 64

func hasConfirmedExit(exit api.Exit) bool {
	return exit.Confirmed && !exit.ExitedAt.IsZero()
}

// exitWatch shares one Manager Wait among every waiter of one task: the
// TaskService Waits of containerd and of other clients, and any internal
// subscriber. The Manager Wait runs on the service lifetime, never on a
// waiter's context, so one waiter's cancellation does not end it for the
// others.
type exitWatch struct {
	done    chan struct{}
	exit    api.Exit
	err     error
	waiters int
	cancel  context.CancelFunc
}

// waitExit returns the result of the task's Manager Wait. The first waiter of
// a key starts the watch; every waiter present when the Manager answers gets
// the same result. A waiter whose context ends returns its context error and
// leaves; when the last waiter leaves before the answer, the Manager Wait is
// cancelled. The result is not kept: a later call asks the Manager again.
func (s *Service) waitExit(ctx context.Context, key api.TaskKey) (api.Exit, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.exitWatches == nil {
		s.exitWatches = make(map[api.TaskKey]*exitWatch)
	}
	watch := s.exitWatches[key]
	if watch == nil {
		lifetime := s.ctx
		if lifetime == nil {
			lifetime = context.Background()
		}
		watchCtx, cancel := context.WithCancel(withTaskHandler(lifetime, ctx))
		watch = &exitWatch{done: make(chan struct{}), cancel: cancel}
		s.exitWatches[key] = watch
		go s.runExitWatch(watchCtx, key, watch)
	}
	if watch.waiters >= maxExitWaitersPerTask {
		s.mu.Unlock()
		r := diag.New(diag.LevelWarn, diag.EventTaskServiceWaitLimit)
		r.Set(diag.IDSandbox, s.sandboxID).Set(diag.IDTask, key.TaskID).Int(diag.FieldLimit, maxExitWaitersPerTask)
		r.Op, r.Result, r.Reason = api.MethodWait, diag.ResultRefused, "waiter_limit"
		r.Scope, r.Next = diag.ScopeTask, diag.NextNone
		s.diag.Emit(r)
		return api.Exit{}, api.ErrResourceExhausted
	}
	watch.waiters++
	s.mu.Unlock()

	select {
	case <-watch.done:
		return watch.exit, watch.err
	case <-ctx.Done():
	}
	s.mu.Lock()
	watch.waiters--
	select {
	case <-watch.done:
	default:
		if watch.waiters == 0 {
			if s.exitWatches[key] == watch {
				delete(s.exitWatches, key)
			}
			watch.cancel()
		}
	}
	s.mu.Unlock()
	return api.Exit{}, ctx.Err()
}

func (s *Service) runExitWatch(ctx context.Context, key api.TaskKey, watch *exitWatch) {
	exit, err := s.manager.Wait(ctx, key)
	s.mu.Lock()
	if err == nil && hasConfirmedExit(exit) {
		if entry := s.byKey[key]; entry != nil {
			entry.observedState = tasktypes.Status_STOPPED
		}
	}
	watch.exit, watch.err = exit, err
	if s.exitWatches[key] == watch {
		delete(s.exitWatches, key)
	}
	close(watch.done)
	s.mu.Unlock()
	watch.cancel()
}
