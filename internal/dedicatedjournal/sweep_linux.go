//go:build linux

package dedicatedjournal

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"
)

const (
	// DefaultSweepInterval is the pause between the end of one pass and the
	// start of the next.
	DefaultSweepInterval = 30 * time.Second
	// sweepBudget bounds one pass, whatever it waits on.
	sweepBudget = 30 * time.Second
)

// Sweeper runs Recover over the journal: once when it starts, so what an
// earlier Manager left is resolved, and then again after every interval, so a
// generation whose unit ended later (a Host that was stopped, a unit that
// failed) is removed too. The passes run one after another in one goroutine,
// each with its own clock. A pass never blocks or fails the Manager: what it
// cannot prove over stays in the journal and is tried again. Teardown ends it
// with Begin and joins it with Wait, before the journal and the writer lock are
// closed.
type Sweeper struct {
	journal  *Journal
	observer Observer
	killer   Killer
	log      io.Writer
	interval time.Duration
	done     chan struct{}

	mu              sync.Mutex
	started, closed bool
	cancel          context.CancelFunc
}

// NewSweeper makes a Sweeper that is not started. A zero interval selects
// DefaultSweepInterval. With a killer its passes end the generations an earlier
// Manager left running (see Recover); without one they only resolve.
func NewSweeper(journal *Journal, observer Observer, killer Killer, log io.Writer, interval time.Duration) *Sweeper {
	if interval <= 0 {
		interval = DefaultSweepInterval
	}
	return &Sweeper{journal: journal, observer: observer, killer: killer, log: log, interval: interval, done: make(chan struct{})}
}

// Start begins the passes in the background; a nil receiver does nothing, and
// nothing starts after Begin.
func (s *Sweeper) Start() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.closed {
		return
	}
	s.started = true
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	go func() {
		defer close(s.done)
		defer cancel()
		var last string
		for first := true; ; first = false {
			passCtx, passCancel := context.WithTimeout(ctx, sweepBudget)
			report, err := s.journal.Recover(passCtx, s.observer, s.killer)
			passCancel()
			// The first pass always reports; later ones only when the outcome changed.
			if line := reportLine(report, err); first || line != last {
				s.write(report, err)
				last = line
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(s.interval):
			}
		}
	}()
}

func reportLine(report RecoverReport, err error) string {
	return fmt.Sprintf("%d %d %d %d %d %v", report.Examined, report.Forgotten, report.Kept, report.Live, len(report.Failures), err)
}

func (s *Sweeper) write(report RecoverReport, err error) {
	if s.log == nil {
		return
	}
	fmt.Fprintf(s.log, "runv8-manager: dedicated journal recovery: %d examined, %d forgotten, %d kept, %d live\n",
		report.Examined, report.Forgotten, report.Kept, report.Live)
	for _, failure := range report.Failures {
		fmt.Fprintf(s.log, "runv8-manager: dedicated journal recovery: kept: %v\n", failure)
	}
	if err != nil {
		fmt.Fprintf(s.log, "runv8-manager: dedicated journal recovery stopped: %v\n", err)
	}
}

// Begin ends the passes: a pass that runs is cancelled and none starts later.
func (s *Sweeper) Begin() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.cancel != nil {
		s.cancel()
	}
}

// Wait joins the passes if they started, until ctx ends.
func (s *Sweeper) Wait(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	started := s.started
	s.mu.Unlock()
	if !started {
		return nil
	}
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
