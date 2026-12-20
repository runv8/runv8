package manager

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/bundle"
)

type newTestHosts struct{ HostPool }
type newTestSandboxes struct{ SandboxResolver }
type newTestSupervisor struct{ ProcessSupervisor }
type newTestAssignments struct{ GatewayAssignments }

func (newTestSandboxes) SetFailureHandler(func(context.Context, FrontIdentity) error) error {
	return nil
}

func (newTestSandboxes) SetInvoke(func(ctx context.Context, sandboxID, requestID, inputJSON string) (json.RawMessage, string, string)) error {
	return nil
}

func (newTestSupervisor) RejectUnknownPopulated() error { return nil }

// A Manager that serves Gateway assignments takes the shared handler alone: a
// dedicated Pod is never placed behind a Gateway (a Gateway's Manager is the
// shared side). Without assignments any role is built.
func TestNewRefusesHandlersBehindAGateway(t *testing.T) {
	cases := []struct {
		name     string
		handlers Handlers
		gateway  bool
		refused  bool
	}{
		{"shared, no Gateway", HandlersShared, false, false},
		{"dedicated, no Gateway", HandlersDedicated, false, false},
		{"both, no Gateway", HandlersBoth, false, false},
		{"shared behind a Gateway", HandlersShared, true, false},
		{"dedicated behind a Gateway", HandlersDedicated, true, true},
		{"both behind a Gateway", HandlersBoth, true, true},
	}
	for _, c := range cases {
		dependencies := Dependencies{Hosts: newTestHosts{}, Sandboxes: newTestSandboxes{}, Supervisor: newTestSupervisor{}}
		if c.gateway {
			dependencies.GatewayAssignments = newTestAssignments{}
		}
		config := Config{
			Handlers:   c.handlers,
			RuntimeDir: t.TempDir(),
			Limits: BudgetLimits{
				CommonHostCostBytes: bundle.HostCostBytes, TaskReservationBytes: 64 << 20, TaskHeapLimitBytes: bundle.TaskHeapBytes,
				MaxTasksPerHost: 512, RSSAdmissionThresholdBytes: 5 << 30,
			},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		m, err := NewManagerWithStartupContext(ctx, config, dependencies)
		if m != nil {
			_ = m.Close()
		}
		cancel()
		if c.refused {
			if !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("%s: err = %v, want ErrInvalidConfig", c.name, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}
