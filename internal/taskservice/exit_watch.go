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
// others. A task has one watch, and one Manager Wait, at a time.
type exitWatch struct {
	done    chan struct{}
	exit    api.Exit
	err     error
	waiters int
	cancel  context.CancelFunc // of the Manager Wait now running
}

// waitExit returns the result of the task's Manager Wait. The first waiter of
// a key starts the watch; every waiter present when the Manager answers gets
// the same result. A waiter whose context ends returns its context error and
// leaves; when the last waiter leaves before the answer, the Manager Wait is
// cancelled, and for a waiter that comes before it has ended the watch asks
// again once it has. The result is not kept: a later call asks the Manager
// again.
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
		base := withTaskHandler(lifetime, ctx)
		watchCtx, cancel := context.WithCancel(base)
		watch = &exitWatch{done: make(chan struct{}), cancel: cancel}
		s.exitWatches[key] = watch
		go s.runExitWatch(base, watchCtx, key, watch)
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
	if watch.waiters == 0 {
		watch.cancel()
	}
	s.mu.Unlock()
	return api.Exit{}, ctx.Err()
}

// runExitWatch asks the Manager, on ctx, and answers the watch's waiters. The
// context of a further Manager Wait is made from base.
func (s *Service) runExitWatch(base, ctx context.Context, key api.TaskKey, watch *exitWatch) {
	for {
		exit, err := s.manager.Wait(ctx, key)
		s.mu.Lock()
		confirmed := err == nil && hasConfirmedExit(exit)
		// Cancelled because every waiter left, and others have come since.
		if !confirmed && ctx.Err() != nil && base.Err() == nil && watch.waiters > 0 {
			ctx, watch.cancel = context.WithCancel(base)
			s.mu.Unlock()
			continue
		}
		if confirmed {
			if entry := s.entryLocked(key); entry != nil {
				entry.observedState = tasktypes.Status_STOPPED
			}
			// The outputs end after the exit, not at Delete: containerd waits
			// for their EOF before it deletes the task. The end begins before
			// any waiter is answered, whether or not one is still there.
			s.endOutputLocked(key, s.outputs[key], &exit)
		}
		watch.exit, watch.err = exit, err
		delete(s.exitWatches, key)
		close(watch.done)
		watch.cancel()
		s.mu.Unlock()
		return
	}
}
