package taskservice

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/diag"
)

// The causes of console records the task service did not write
// (task_service.log_dropped). The Pod's log reports the records lost on the
// way by their missing numbers; these records say where the task service lost
// some, and what no FIFO took.
type logDropCause int

const (
	dropNoEntry    logDropCause = iota // no task entry for the record's key
	dropNoSink                         // an entry without a sink
	dropSinkClosed                     // Sink.Write returned stdio.ErrClosed
	dropOutOfOrder                     // Sink.Write returned stdio.ErrSequence: the Host's violation
	dropNoLog                          // lost records whose report no FIFO took
	numLogDropCauses
)

var logDropCauseNames = [numLogDropCauses]string{"no_entry", "no_sink", "sink_closed", "out_of_order", "no_log"}

func (c logDropCause) String() string { return logDropCauseNames[c] }

const (
	// logDropReportInterval bounds the periodic report: at most once per
	// interval while a delta is not zero.
	logDropReportInterval = time.Minute
	// closeSourcesBudget is the one shared exit budget for stopping the counter
	// sources (the Manager client, the forwarder, the reporter).
	closeSourcesBudget = time.Second
)

// logDropSource is the Manager client's side: the records it did not pass
// on (their numbers are missing at the sink) and the records it held.
type logDropSource interface {
	DroppedLogEvents() uint64
	DeliveredLogEvents() uint64
}

// entryDrops is a task entry's own breakdown of its no_sink, sink_closed,
// out_of_order and no_log drops. Each drop is also added once to the Service
// total; removing the entry adds nothing.
type entryDrops struct {
	counts [numLogDropCauses]atomic.Uint64
}

type dropReportKey struct {
	entry *taskEntry // nil: the Service scope
	cause logDropCause
}

// logDrops is the Service's counters and its report state.
type logDrops struct {
	counts [numLogDropCauses]atomic.Uint64 // the Service totals
	wake   chan struct{}                   // a first drop wakes the reporter
	stop   chan struct{}
	done   chan struct{} // closed by the reporter when it returns; nil when none runs

	mu    sync.Mutex
	last  map[dropReportKey]uint64 // the total of the last report per scope and cause
	final bool                     // the exit report was made: no later report
}

func newLogDrops() *logDrops {
	return &logDrops{wake: make(chan struct{}, 1), stop: make(chan struct{}), last: map[dropReportKey]uint64{}}
}

func (d *logDrops) poke() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// countLogDrop adds n drops of cause, once to the Service total and, for an
// entry, to the entry's breakdown. The first drops of the Service and of an
// entry wake the reporter.
func (s *Service) countLogDrop(cause logDropCause, entry *taskEntry, n uint64) {
	d := s.logDrops
	if d == nil || n == 0 {
		return
	}
	first := d.counts[cause].Add(n) == n
	if entry != nil && entry.drops != nil && entry.drops.counts[cause].Add(n) == n {
		first = true
	}
	if first {
		d.poke()
	}
}

func (s *Service) clientDrops() uint64 {
	return s.manager.DroppedLogEvents()
}

// startLogDropReporter runs the reporter until close stops it: a first drop
// (it wakes the reporter) is reported at once, later ones at most once per
// interval while a delta is not zero.
func (s *Service) startLogDropReporter() {
	d := s.logDrops
	d.done = make(chan struct{})
	go func() {
		defer close(d.done)
		ticker := time.NewTicker(logDropReportInterval)
		defer ticker.Stop()
		for {
			select {
			case <-d.stop:
				return
			case <-d.wake:
				s.reportFirstDrops()
			case <-ticker.C:
				s.reportLogDrops(nil)
				s.reportTaskServiceSummary()
			}
		}
	}()
}

// reportFirstDrops reports every scope and cause not reported yet that has a
// drop (its first drop), whatever the interval.
func (s *Service) reportFirstDrops() {
	s.reportLogDropsWhere(nil, func(key dropReportKey, last uint64) bool { return last == 0 })
}

// reportLogDrops emits a record for every scope and cause whose delta is not
// zero; at the exit (final not nil) it emits the four Service causes whatever
// their delta, with complete=false and the running sources when final names
// any. It returns the number of records emitted.
func (s *Service) reportLogDrops(final []string) int {
	return s.reportLogDropsWhere(final, func(dropReportKey, uint64) bool { return true })
}

func (s *Service) reportLogDropsWhere(final []string, want func(dropReportKey, uint64) bool) int {
	d := s.logDrops
	if d == nil || s.diag == nil {
		return 0
	}
	exit := final != nil
	// d.mu is held while totals are read, compared and records queued (Emit
	// never waits), never across another lock, so a reporter
	// stopped anywhere cannot hold the final report; totals are read under it,
	// so no report queues an older total than the last one, and none follows
	// the exit report.
	emit := func(key dropReportKey, total uint64, taskKey *api.TaskKey) int {
		last := d.last[key]
		if total < last || (total == last && !(exit && key.entry == nil)) {
			return 0
		}
		if !exit && !want(key, last) {
			return 0
		}
		level := diag.LevelWarn
		if total == 0 {
			level = diag.LevelInfo
		}
		r := diag.New(level, diag.EventTaskServiceLogDropped)
		r.Scope = diag.ScopeService
		r.Set(diag.IDSandbox, s.sandboxID)
		if taskKey != nil {
			r.Scope = diag.ScopeTask
			r.Set(diag.IDTask, taskKey.TaskID).SetNum(diag.NumCreateSeq, int64(taskKey.Generation.CreateSequence))
		}
		r.Str(diag.FieldCause, key.cause.String()).Int(diag.FieldTotal, int64(total)).Int(diag.FieldDelta, int64(total-last))
		if exit && len(final) > 0 {
			r.Str(diag.FieldComplete, "false").Str(diag.FieldRunning, strings.Join(final, ","))
		}
		s.diag.Emit(r)
		d.last[key] = total
		return 1
	}
	emitted := 0
	d.mu.Lock()
	if d.final {
		d.mu.Unlock()
		return 0
	}
	for cause := logDropCause(0); cause < numLogDropCauses; cause++ {
		total := d.counts[cause].Load()
		emitted += emit(dropReportKey{cause: cause}, total, nil)
	}
	d.final = d.final || exit
	d.mu.Unlock()
	if exit {
		return emitted
	}
	s.mu.Lock()
	entries := make([]*taskEntry, 0, len(s.byKey))
	for _, entry := range s.byKey {
		entries = append(entries, entry)
	}
	s.mu.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.final {
		return emitted
	}
	live := make(map[*taskEntry]bool, len(entries))
	for _, entry := range entries {
		live[entry] = true
		if entry.drops == nil {
			continue
		}
		for _, cause := range []logDropCause{dropNoSink, dropSinkClosed, dropOutOfOrder, dropNoLog} {
			key := entry.key
			emitted += emit(dropReportKey{entry: entry, cause: cause}, entry.drops.counts[cause].Load(), &key)
		}
	}
	// A removed entry's breakdown is not kept (its drops are in the Service totals).
	for key := range d.last {
		if key.entry != nil && !live[key.entry] {
			delete(d.last, key)
		}
	}
	return emitted
}

// awaitForwarder waits for the forwarder to return until the budget ends; it
// reports whether it returned.
func (s *Service) awaitForwarder(budgetEnd <-chan struct{}) bool {
	return stoppedWithin(s.forwardDone, budgetEnd)
}

// stoppedWithin waits for done until the budget ends; a source that has
// stopped is never reported running, also when the budget has ended too.
func stoppedWithin(done, budgetEnd <-chan struct{}) bool {
	if done == nil {
		return true
	}
	select {
	case <-done:
		return true
	default:
	}
	select {
	case <-done:
		return true
	case <-budgetEnd:
		select {
		case <-done:
			return true
		default:
			return false
		}
	}
}

// stopCounterSources stops the Manager client, the forwarder and the reporter
// against one shared budget (close's steps 3 and 4), and returns the names of
// the sources still running when the budget ended, and the Manager client's
// Close error when it returned.
func (s *Service) stopCounterSources() ([]string, error) {
	expired := time.After(closeSourcesBudget)
	// The budget's end, as a channel that stays ready once it fired.
	budgetEnd, stopWatch := make(chan struct{}), make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-expired:
			close(budgetEnd)
		case <-stopWatch:
		}
	}()
	var running []string
	var managerErr error
	// The Manager client's Close runs in a goroutine of its own, which keeps
	// the client and its counters until it returns.
	if s.manager != nil {
		managerDone := make(chan error, 1)
		closed := make(chan struct{})
		go func() {
			managerDone <- s.manager.Close()
			close(closed)
		}()
		if stoppedWithin(closed, budgetEnd) {
			managerErr = <-managerDone
		} else {
			running = append(running, "manager")
		}
	}
	if !s.awaitForwarder(budgetEnd) {
		running = append(running, "forwarder")
	}
	if d := s.logDrops; d != nil && d.done != nil {
		close(d.stop)
		if !stoppedWithin(d.done, budgetEnd) {
			running = append(running, "reporter")
		}
	}
	return running, managerErr
}

func sourcesStillRunning(running []string) error {
	if len(running) == 0 {
		return nil
	}
	return errors.New("task service close: counter sources still running at the exit budget: " + strings.Join(running, ", "))
}
