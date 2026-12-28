package taskservice

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/diaglog"
	"github.com/runv8/runv8/internal/rolerun"
)

type runLines chan string

func (c runLines) Write(p []byte) (int, error) {
	c <- string(p)
	return len(p), nil
}

// The end record of a task service that failed to start names the stage it
// failed in; another role's failure and a canceled start name none.
func TestFailedStartRecordNamesTheStage(t *testing.T) {
	lines := make(runLines, diaglog.QueueCap)
	writer := diaglog.New(diaglog.Config{Component: diag.ComponentManager, Sink: lines, Rates: diaglog.ManagerRates})
	t.Cleanup(func() { writer.Close(diaglog.CloseBound) })
	runs, err := rolerun.New("boot", writer)
	if err != nil {
		t.Fatal(err)
	}
	wantRecord := func(reason, stage string) {
		t.Helper()
		select {
		case line := <-lines:
			if !strings.Contains(line, `"event":"role.ended"`) || !strings.Contains(line, `"reason":"`+reason+`"`) {
				t.Fatalf("record %s, want role.ended with reason %s", line, reason)
			}
			if stage == "" && strings.Contains(line, `"stage"`) || stage != "" && !strings.Contains(line, `"stage":"`+stage+`"`) {
				t.Fatalf("record %s, want stage %q", line, stage)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no record of the failed start")
		}
	}
	want := func(stage string) {
		t.Helper()
		wantRecord("start_failed", stage)
	}
	if _, err := StartTaskService(context.Background(), TaskServiceConfig{Runner: runs, SandboxID: "sandbox", BundleDir: "relative"}); err == nil {
		t.Fatal("a start with a relative bundle directory succeeded")
	}
	want("bundle")
	if _, err := runs.Start(context.Background(), rolerun.RoleFront, "sandbox", func(context.Context, rolerun.Identity, func()) error {
		return errors.New("failed")
	}); err == nil {
		t.Fatal("a failing start succeeded")
	}
	want("")
	// Stopped before Ready, the run's error still names the step it was about
	// to take, which did not fail.
	canceled, err := runs.Launch(context.Background(), rolerun.RoleTaskService, "canceled", func(ctx context.Context, _ rolerun.Identity, _ func()) error {
		<-ctx.Done()
		return managedError("bind", ctx.Err())
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := canceled.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	wantRecord("start_canceled", "")
}
