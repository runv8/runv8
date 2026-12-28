//go:build linux && amd64

package main

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/rolerun"
)

// A role run that served and does not return within the teardown keeps the
// writer lock until the process exits, and only that: it is waited for after
// everything else, and the stop has not failed.
func TestCleanupKeepsOnlyTheWriterLockForAServingRunThatHasNotEnded(t *testing.T) {
	runs, err := rolerun.New("boot", nil)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	handle, err := runs.Start(context.Background(), rolerun.RoleFront, "sandbox", func(_ context.Context, _ rolerun.Identity, ready func()) error {
		ready()
		<-release
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		close(release)
		<-handle.Done()
	})
	var done []string
	step := func(name string) func() error {
		return func() error { done = append(done, name); return nil }
	}
	cleanup := managerRunCleanup{
		waitServer: func(context.Context) error { return nil },
		cleanupOwnedSocket: func(context.Context) error {
			done = append(done, "socket")
			return nil
		},
		waitRunner: func(ctx context.Context) error {
			done = append(done, "runs")
			// The run cannot end before the test does, so the wait for it expires.
			return runs.WaitStopped(ctx, time.Millisecond)
		},
		closeDedicatedJournal: step("journal"),
		closeWriterLock:       step("writer lock"),
	}
	if err := cleanup.finish(nil); err != nil {
		t.Fatalf("finish = %v", err)
	}
	if want := []string{"socket", "journal", "runs"}; !slices.Equal(done, want) {
		t.Fatalf("done = %q, want %q", done, want)
	}
}
