package criruntime

// CRI-O sees an exit file only while it watches its exits directory, which a
// CRI-O that starts does a while after it has restored its containers. So a told
// exit is told again, with the second file of the marker: it is exchanged with
// the file that has the container's ID in the exits directory, which is an event
// CRI-O sees once more, for as long as that file is there. CRI-O removes it once
// it has handled the exit or removed the container, and the second file is then
// removed too. The waits double: the exchanges of one exit are few however long
// it lasts.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// exchangeFirst is the wait before the first exchange; each passed one
	// doubles the next.
	exchangeFirst = 5 * time.Second
	// repeatedExchanges is how many passed exchanges of one exit are recorded
	// as a warning.
	repeatedExchanges = 5
	// endedRunsPeriod separates two looks of a teller at the runs that ended,
	// while there is one.
	endedRunsPeriod = 30 * time.Second
)

// RepeatedExit is the warning that the exit file of one container has been
// exchanged repeatedExchanges times for the same exit.
type RepeatedExit struct{ ID string }

func (e RepeatedExit) Error() string {
	return fmt.Sprintf("the exit file of %s has been exchanged %d times for the same exit", e.ID, repeatedExchanges)
}

// waitAfter is the wait before the exchange that follows passed ones.
func waitAfter(passed int) time.Duration {
	wait := exchangeFirst
	for range passed {
		if wait > math.MaxInt64/2 {
			return math.MaxInt64
		}
		wait *= 2
	}
	return wait
}

// failure is that the last attempt at one file failed, the zero one that it did
// not: the error, and the time of the pass since which every attempt has.
type failure struct {
	err   error
	since time.Time
}

// note takes the outcome of an attempt in the pass of now.
func (f *failure) note(err error, now time.Time) {
	switch {
	case err == nil:
		*f = failure{}
	case f.err == nil:
		*f = failure{err: err, since: now}
	default:
		f.err = err
	}
}

// failures sums up the files that fail at the end of a pass: how many, whether
// one of them did before the pass, and the error of one.
type failures struct {
	count int
	old   bool
	err   error
}

func (s *failures) add(f failure, now time.Time) {
	if f.err != nil {
		s.count, s.old, s.err = s.count+1, s.old || f.since.Before(now), f.err
	}
}

// with is both sums, with s's error first.
func (s failures) with(other failures) failures {
	sum := failures{count: s.count + other.count, old: s.old || other.old, err: s.err}
	if sum.err == nil {
		sum.err = other.err
	}
	return sum
}

// pendingExchange is what a teller remembers of one second file: when it is due,
// how many exchanges have passed, and whether it fails.
type pendingExchange struct {
	due     time.Time
	passed  int
	failure failure
}

// exitRounds is what one teller remembers of the second files it exchanges, by
// run and name, and of the runs whose repeated exchange it has recorded. It is
// used by one goroutine.
type exitRounds struct {
	again    map[string]map[string]*pendingExchange
	repeated map[string]bool
	warn     func(error, int)
}

func newExitRounds(warn func(error, int)) exitRounds {
	return exitRounds{again: make(map[string]map[string]*pendingExchange), repeated: make(map[string]bool), warn: warn}
}

// keep remembers the second file name of run, due the first wait after from; one
// that is remembered keeps its time.
func (r *exitRounds) keep(run, name string, from time.Time) {
	if r.again[run] == nil {
		r.again[run] = make(map[string]*pendingExchange)
	}
	if r.again[run][name] == nil {
		r.again[run][name] = &pendingExchange{due: from.Add(waitAfter(0))}
	}
}

func (r *exitRounds) drop(run, name string) { delete(r.again[run], name) }

// forget drops all that is remembered of run, which is no more.
func (r *exitRounds) forget(run string) {
	delete(r.again, run)
	delete(r.repeated, run)
}

// next is when the first second file of run is due, the zero time with none.
func (r *exitRounds) next(run string) time.Time {
	var next time.Time
	for _, pending := range r.again[run] {
		next = earlier(next, pending.due)
	}
	return next
}

// due reports whether a second file of run is due at now.
func (r *exitRounds) due(run string, now time.Time) bool {
	next := r.next(run)
	return !next.IsZero() && !now.Before(next)
}

// failing sums up the second files of run that fail, at the end of the pass of
// now.
func (r *exitRounds) failing(run string, now time.Time) (sum failures) {
	for _, pending := range r.again[run] {
		sum.add(pending.failure, now)
	}
	return sum
}

// earlier is the earlier of two times, of which the zero one is none.
func earlier(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

// exchange exchanges the second files of run, open as runFD, that are due at
// now, the time of the pass, and removes those with nothing to exchange with.
// The next wait of each counts from its attempt.
func (r *exitRounds) exchange(run string, runFD int, exits exitsDirectory, now time.Time) {
	for name, pending := range r.again[run] {
		if now.Before(pending.due) {
			continue
		}
		done, passed, err := exchangeMarker(runFD, name, exits)
		tried := time.Now()
		if done {
			delete(r.again[run], name)
			continue
		}
		pending.failure.note(err, now)
		if passed {
			pending.passed++
		}
		pending.due = tried.Add(waitAfter(pending.passed))
		if passed && pending.passed == repeatedExchanges && !r.repeated[run] {
			r.repeated[run] = true
			id, _, _ := againID(name)
			r.warn(RepeatedExit{ID: id}, repeatedExchanges)
		}
	}
}

// exchangeMarker exchanges the second file name of the run open as runFD with
// the file that has its container's ID in exits. passed is an exchange done.
// done is a second file that is removed, or was, as there is nothing to exchange
// it with. Neither is a failure, which err says.
func exchangeMarker(runFD int, name string, exits exitsDirectory) (done, passed bool, err error) {
	id, _, ok := againID(name)
	if !ok {
		return false, false, fmt.Errorf("%q: %w", name, ErrNotMarker)
	}
	// The second file can be one CRI-O wrote, taken in an earlier exchange: only
	// its name and its type are judged. One which is not there is done with,
	// whatever the exits directory is.
	var st unix.Stat_t
	err = unix.Fstatat(runFD, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	switch {
	case errors.Is(err, unix.ENOENT):
		return true, false, nil
	case err != nil:
		return false, false, &os.PathError{Op: "stat", Path: name, Err: err}
	case st.Mode&unix.S_IFMT != unix.S_IFREG:
		return false, false, fmt.Errorf("%q: %w", name, ErrNotMarker)
	case exits.err != nil:
		return false, false, exits.err
	}
	err = unix.Fstatat(exits.fd, id, &st, unix.AT_SYMLINK_NOFOLLOW)
	switch {
	case errors.Is(err, unix.ENOENT):
	case err != nil:
		return false, false, &os.PathError{Op: "stat", Path: exits.path + "/" + id, Err: err}
	case st.Mode&unix.S_IFMT != unix.S_IFREG:
		return false, false, &os.PathError{Op: "stat", Path: exits.path + "/" + id, Err: errors.New("not a regular file")}
	default:
		err = unix.Renameat2(runFD, name, exits.fd, id, unix.RENAME_EXCHANGE)
		if err == nil {
			return false, true, nil
		}
		// Either of the two is missing: the exit file, or the second file,
		// which its Create's Forget removed.
		if !errors.Is(err, unix.ENOENT) {
			return false, false, &os.LinkError{Op: "exchange", Old: name, New: exits.path + "/" + id, Err: err}
		}
	}
	if err := removeMarker(runFD, name); err != nil {
		return false, false, err
	}
	return true, false, nil
}

// EndedRuns tells, for one teller, the exits that runs which have ended left in
// their directories. It is used by one goroutine.
type EndedRuns struct {
	markers *ExitMarkers
	skip    string // the teller's own run
	rounds  exitRounds
	// warned names the runs whose failure is recorded, until a pass finds none.
	// The run "" is the listing of the runs.
	warned map[string]bool
}

// EndedRuns is the telling of the runs other than skip. warn records a failure
// once while it lasts for a run, and a RepeatedExit once for a run.
func (s *ExitMarkers) EndedRuns(skip string, warn func(err error, count int)) *EndedRuns {
	return &EndedRuns{markers: s, skip: skip, rounds: newExitRounds(warn), warned: make(map[string]bool)}
}

// Pass looks at every run that is not going: it tells the markers at once, and
// exchanges the second files that are due, the first time a while after it first
// saw them. next is when to pass again, the zero time with no run to look at;
// untold counts the markers that could not be told.
func (e *EndedRuns) Pass(ctx context.Context, exitsDir string) (next time.Time, untold int) {
	now := time.Now()
	runs, err := e.markers.Runs()
	if err != nil {
		e.record("", err, 1)
		return time.Now().Add(endedRunsPeriod), 0
	}
	e.record("", nil, 0)
	runs = slices.DeleteFunc(runs, func(run string) bool { return run == e.skip })
	there := make(map[string]bool, len(runs))
	for _, run := range runs {
		there[run] = true
	}
	for run := range e.rounds.again {
		if !there[run] {
			e.rounds.forget(run)
		}
	}
	for run := range e.warned {
		if run != "" && !there[run] {
			delete(e.warned, run)
		}
	}
	if len(runs) == 0 {
		return time.Time{}, 0
	}
	exits := openExitsDirectory(exitsDir)
	defer exits.close()
	kept := false // a run which is still there
	for _, run := range runs {
		if ctx.Err() != nil {
			break
		}
		left := 0
		busy, gone, err := e.markers.visit(run, func(runFD int) (err error) {
			left, err = e.tellRun(run, runFD, exits, now)
			return err
		})
		untold += left
		switch {
		case busy:
			// What is remembered of it stays.
		case gone && err == nil:
			e.rounds.forget(run)
			delete(e.warned, run)
			continue
		default:
			all := failures{count: left, err: err}.with(e.rounds.failing(run, now))
			e.record(run, all.err, all.count)
		}
		kept = true
		// An exchange that is due and was not tried, as the run could not be
		// looked at, waits for the next look.
		if due := e.rounds.next(run); due.After(now) {
			next = earlier(next, due)
		}
	}
	// The period is counted from the end of the pass.
	if kept {
		next = earlier(next, time.Now().Add(endedRunsPeriod))
	}
	return next, untold
}

// record keeps the one warning of run while its failure lasts.
func (e *EndedRuns) record(run string, err error, count int) {
	switch {
	case err == nil:
		delete(e.warned, run)
	case !e.warned[run]:
		e.warned[run] = true
		e.rounds.warn(err, max(count, 1))
	}
}

// tellRun is Pass for the run open as runFD, whose lock is held. untold counts
// the markers that could not be told, and err is the first failure but those of
// the second files, which rounds has.
func (e *EndedRuns) tellRun(run string, runFD int, exits exitsDirectory, now time.Time) (untold int, err error) {
	names, err := listAt(runFD)
	if err != nil {
		return 0, err
	}
	listed := make(map[string]bool, len(names))
	for _, name := range names {
		listed[name] = true
	}
	for name := range e.rounds.again[run] {
		if !listed[name] {
			e.rounds.drop(run, name)
		}
	}
	seen := time.Now()
	for _, name := range names {
		// Never exchanged while its marker is there.
		if _, marker, second := againID(name); second && !listed[marker] {
			e.rounds.keep(run, name, seen)
		}
	}
	untold, err = tellMarkers(runFD, names, exits, func(name string) {
		if listed[name+againSuffix] {
			e.rounds.keep(run, name+againSuffix, time.Now())
		}
	})
	e.rounds.exchange(run, runFD, exits, now)
	return untold, err
}
