//go:build linux && amd64

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"
)

// A stop while a dump is being written: the wait lasts until that dump is in
// the directory, and the signal queued behind it writes nothing.
func TestDumpStopJoinsTheDumpBeingWritten(t *testing.T) {
	dir := t.TempDir()
	entered, release := make(chan struct{}, 2), make(chan struct{})
	stop, wait := dumpOnSignal(dir, func() (map[string][]byte, []string, bool) {
		entered <- struct{}{}
		<-release
		return map[string][]byte{"row": []byte("{}")}, nil, false
	})
	t.Cleanup(stop)
	signalSelf := func() {
		t.Helper()
		if err := syscall.Kill(os.Getpid(), syscall.SIGUSR1); err != nil {
			t.Fatal(err)
		}
	}
	signalSelf()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("SIGUSR1 began no dump")
	}
	signalSelf()
	stop()

	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if err := wait(expired); !errors.Is(err, context.Canceled) {
		t.Fatalf("wait during a dump = %v", err)
	}
	close(release)
	ctx, cancelWait := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelWait()
	if err := wait(ctx); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "rows.list")); err != nil || string(data) != "row\n" {
		t.Fatalf("rows.list after the wait = %q, %v", data, err)
	}
	if len(entered) != 0 {
		t.Fatal("a dump began after the stop")
	}
	if err := wait(expired); err != nil {
		t.Fatalf("wait for an ended dump = %v", err)
	}
	// Nothing is notified any more; the signal is discarded, not fatal.
	signalSelf()
}

// A dump that is not joined keeps the writer lock, and nothing else, for the
// rest of the process. It is waited for a second at most.
func TestCleanupKeepsOnlyTheWriterLockWhileADumpIsBeingWritten(t *testing.T) {
	var done []string
	step := func(name string) func() error {
		return func() error { done = append(done, name); return nil }
	}
	var allowed time.Duration
	cleanup := managerRunCleanup{
		beginDumpStop: func() { done = append(done, "stop dump") },
		waitServer:    func(context.Context) error { return nil },
		cleanupOwnedSocket: func(context.Context) error {
			done = append(done, "socket")
			return nil
		},
		closeDedicatedJournal: step("journal"),
		closeWriterLock:       step("writer lock"),
		waitDump: func(ctx context.Context) error {
			if deadline, ok := ctx.Deadline(); ok {
				allowed = time.Until(deadline)
			}
			return context.DeadlineExceeded
		},
	}
	if err := cleanup.finish(nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("finish = %v", err)
	}
	if want := []string{"stop dump", "socket", "journal"}; !slices.Equal(done, want) {
		t.Fatalf("done = %q, want %q", done, want)
	}
	if allowed <= 0 || allowed > time.Second {
		t.Fatalf("the dump was allowed %v", allowed)
	}
	done, cleanup.waitDump = nil, func(context.Context) error { return nil }
	if err := cleanup.finish(nil); err != nil {
		t.Fatal(err)
	}
	if want := []string{"stop dump", "socket", "journal", "writer lock"}; !slices.Equal(done, want) {
		t.Fatalf("done with the dump joined = %q, want %q", done, want)
	}
}
