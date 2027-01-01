package recover

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// SandboxTasks collects terminal evidence after the caller has fenced the
// sandbox and asked every app to end under the same hold.
type SandboxTasks[K any] struct {
	Settled, Apps, Infra []K
	AppWorkers           int
	TaskID               func(K) string
	RecordProof          func(K) error
	WaitApp              func(context.Context, K) error
	AppSettled           func(K) bool
	StopInfra            func(context.Context, K) error
	CloseGroups          func()
	ReopenIfSettled      func() error
	UncertainCleanup     error
}

func SettleSandbox[K any](ctx context.Context, tasks SandboxTasks[K]) error {
	for _, key := range tasks.Settled {
		if err := tasks.RecordProof(key); err != nil {
			return err
		}
	}
	if err := tasks.collectProof(ctx); err != nil {
		tasks.CloseGroups()
		return err
	}
	return tasks.ReopenIfSettled()
}

func (tasks SandboxTasks[K]) collectProof(ctx context.Context) error {
	// Each app obtains its own proof independently. Join all workers before
	// rechecking app settlement and stopping any infra task.
	errs := make([]error, len(tasks.Apps))
	jobs := make(chan int)
	var workers sync.WaitGroup
	for n := 0; n < len(tasks.Apps) && n < tasks.AppWorkers; n++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := range jobs {
				key := tasks.Apps[i]
				err := tasks.WaitApp(ctx, key)
				if err == nil {
					err = tasks.RecordProof(key)
				}
				if err != nil {
					errs[i] = fmt.Errorf("fence app task %s after task service loss: %w", tasks.TaskID(key), err)
				}
			}
		}()
	}
	for i := range tasks.Apps {
		jobs <- i
	}
	close(jobs)
	workers.Wait()
	if err := errors.Join(errs...); err != nil {
		return err
	}
	for _, key := range tasks.Apps {
		if !tasks.AppSettled(key) {
			return fmt.Errorf("app task %s has no terminal evidence after task service loss: %w", tasks.TaskID(key), tasks.UncertainCleanup)
		}
	}
	for _, key := range tasks.Infra {
		if err := tasks.StopInfra(ctx, key); err != nil {
			return fmt.Errorf("fence infra task %s after task service loss: %w", tasks.TaskID(key), err)
		}
		if err := tasks.RecordProof(key); err != nil {
			return err
		}
	}
	return nil
}
