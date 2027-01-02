//go:build linux

package dedicatedjournal

import (
	"context"
	"fmt"
	"io"
	"strings"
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
// cannot prove over stays in the journal and is tried again, and so is a
// journal that could not be opened. Teardown ends it with Begin and joins it
// with Wait, before the journal and the writer lock are closed. One made with
// NewPassSweeper runs the pass it was given the same way.
type Sweeper struct {
	// journal, when set, is opened before each pass, which waits until it is.
	journal  *Journal
	pass     func(context.Context) (RecoverReport, error)
	log      io.Writer
	name     string // what the lines in log call the passes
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
	pass := func(ctx context.Context) (RecoverReport, error) { return journal.Recover(ctx, observer, killer) }
	return &Sweeper{journal: journal, pass: pass, log: log, name: "dedicated journal recovery", interval: interval, done: make(chan struct{})}
}

// NewPassSweeper makes a Sweeper that is not started and whose passes are calls
// of pass, DefaultSweepInterval apart; place is the directory they recover, for
// the log. A pass that finds nothing and fails in nothing is not logged unless
// the pass before it did.
func NewPassSweeper(place string, pass func(context.Context) (RecoverReport, error), log io.Writer) *Sweeper {
	return &Sweeper{pass: pass, log: log, name: "dedicated journal recovery of " + place, interval: DefaultSweepInterval, done: make(chan struct{})}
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
		said := logged{failures: make(map[string]string)}
		if s.journal == nil {
			said.news(RecoverReport{}, nil) // an empty pass is nothing new
		}
		for ctx.Err() == nil {
			// A journal that is not open yet is tried again here, and has its pass
			// as soon as it is.
			if s.journal == nil || s.journal.Open(s.log) {
				passCtx, passCancel := context.WithTimeout(ctx, sweepBudget)
				report, err := s.pass(passCtx)
				passCancel()
				// The first pass over a journal always reports; later ones only when the
				// outcome changed.
				if said.news(report, err) {
					s.write(report, err)
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(s.interval):
			}
		}
	}()
}

// logged is what the passes have logged so far.
type logged struct {
	outcome string
	// failures has the last failure of a generation, by its SpawnID, since a pass
	// last got through every generation.
	failures map[string]string
}

// news says whether a pass has something to log that the passes before it did
// not, and takes it as logged: its outcome, or the failure of a generation. A
// pass that did not get through every generation and removed none starts where
// the turn has moved to, so its counts differ though nothing changed: its outcome
// is only the number of generations and the error.
func (l *logged) news(report RecoverReport, err error) bool {
	total := report.Examined + report.Unexamined
	var outcome string
	if report.Unexamined > 0 && report.Forgotten == 0 {
		outcome = fmt.Sprintf("partial %d %v", total, err)
	} else {
		outcome = fmt.Sprintf("%d %d %d %d %d %d %v", report.Examined, report.Forgotten, report.Kept, report.Live, report.Unexamined, len(report.Failures), err)
	}
	news := outcome != l.outcome
	before := l.failures
	if report.Unexamined == 0 {
		l.failures = make(map[string]string)
	}
	for _, failure := range report.Failures {
		text := failure.Error()
		id, _, _ := strings.Cut(text, ":")
		last, known := before[id]
		news = news || text != last
		// With twice the generations there are, half or more are of ones long gone.
		if !known && len(l.failures) >= 2*total {
			clear(l.failures)
		}
		l.failures[id] = text
	}
	l.outcome = outcome
	return news
}

func (s *Sweeper) write(report RecoverReport, err error) {
	if s.log == nil {
		return
	}
	fmt.Fprintf(s.log, "runv8-manager: %s: %d examined, %d forgotten, %d kept, %d live, %d not fully examined\n",
		s.name, report.Examined, report.Forgotten, report.Kept, report.Live, report.Unexamined)
	for _, failure := range report.Failures {
		fmt.Fprintf(s.log, "runv8-manager: %s: kept: %v\n", s.name, failure)
	}
	if err != nil {
		fmt.Fprintf(s.log, "runv8-manager: %s stopped: %v\n", s.name, err)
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
