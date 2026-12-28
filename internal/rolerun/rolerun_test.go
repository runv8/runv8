package rolerun

import (
	"context"
	"errors"
	"testing"
	"time"
)

// The Runner's shutdown stops and joins a run that reached Ready as it does
// one that did not: it returns only once every run's goroutine has returned.
func TestWaitStoppedJoinsReadyRuns(t *testing.T) {
	runs, err := New("boot", nil)
	if err != nil {
		t.Fatal(err)
	}
	ignored := make(chan struct{})
	release := make(chan struct{})
	start := func(subject string, serve Serve) *Handle {
		handle, err := runs.Start(context.Background(), RoleFront, subject, serve)
		if err != nil {
			t.Fatal(err)
		}
		return handle
	}
	stopping := start("stops", func(ctx context.Context, _ Identity, ready func()) error {
		ready()
		<-ctx.Done()
		return nil
	})
	slow := start("slow", func(ctx context.Context, _ Identity, ready func()) error {
		ready()
		<-ctx.Done()
		close(ignored)
		<-release
		return nil
	})

	// The grace ends the wait for it, not the context.
	if err := runs.WaitStopped(context.Background(), time.Millisecond); !errors.Is(err, ErrServingUnended) || errors.Is(err, ErrStopUnended) {
		t.Fatalf("shutdown with a Ready run that has not returned = %v, want %v", err, ErrServingUnended)
	}
	select {
	case <-ignored:
	case <-time.After(5 * time.Second):
		t.Fatal("the Ready run was not asked to stop")
	}

	close(release)
	if err := runs.WaitStopped(context.Background(), time.Hour); err != nil {
		t.Fatal(err)
	}
	for _, handle := range []*Handle{stopping, slow} {
		if _, ended := runs.Ended(handle.Identity()); !ended {
			t.Fatalf("run %s has not ended", handle.Identity().SubjectID)
		}
	}
}

// A run that never reached Ready and has not returned fails the shutdown's wait,
// whatever other runs there are.
func TestWaitStoppedFailsForARunStillStarting(t *testing.T) {
	runs, err := New("boot", nil)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	if _, err := runs.Start(context.Background(), RoleFront, "serves", func(_ context.Context, _ Identity, ready func()) error {
		ready()
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := runs.Launch(context.Background(), RoleFront, "starts", func(context.Context, Identity, func()) error {
		<-release
		return nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runs.WaitStopped(expired, time.Hour); !errors.Is(err, ErrStopUnended) || errors.Is(err, ErrServingUnended) {
		t.Fatalf("shutdown with a run still starting = %v, want %v", err, ErrStopUnended)
	}
}
