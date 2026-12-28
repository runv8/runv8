package manager

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/hostpool"
)

// A late RSS measurement and a failed one are refused for the same reason;
// only the record of the late one says that a deadline passed.
func TestLateRSSRefusalIsToldApartInTheRecordOnly(t *testing.T) {
	for _, test := range []struct {
		name  string
		err   error
		class string
	}{
		{"late", hostpool.RSSLateError(context.Background(), "sample"), diag.ClassDeadlineExceeded},
		{"failed", fmt.Errorf("sample: %w", hostpool.ErrRSSUnavailable), ""},
	} {
		typed, decision, decided := (&createCall{}).classify(rssRefusal(test.err))
		if reason, _ := api.RefusalOf(typed); !decided || reason != api.ReasonRSSUnavailable || decision.reason != reason {
			t.Fatalf("%s: decided=%v reason=%q record reason=%q", test.name, decided, reason, decision.reason)
		}
		if decision.class != test.class {
			t.Errorf("%s: class %q, want %q", test.name, decision.class, test.class)
		}
	}
}

// An attempt and the loop around it both add the caller's end; the error says
// it once.
func TestLateRSSCarriesTheCallersEndOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	late := fmt.Errorf("sample: %w", hostpool.ErrRSSLate)
	err := hostRSSLateForCaller(ctx, hostRSSLateForCaller(ctx, late))
	if !errors.Is(err, context.Canceled) || !errors.Is(err, hostpool.ErrRSSLate) {
		t.Fatalf("error %v lost a cause", err)
	}
	if n := strings.Count(err.Error(), context.Canceled.Error()); n != 1 {
		t.Fatalf("error says the cancellation %d times: %v", n, err)
	}
}
