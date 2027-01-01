package crio

// CRI-O learns that a container ended as it does from conmon: by an empty file
// renamed into its exits directory under the container's ID. Two empty files are
// made before the container's Create is published, in this run's directory of
// MarkerDirectory: the marker, which telling renames, and a second one, with
// which a told exit is told again (crio_exit_rounds.go). A Create CRI-O has to
// be told nothing about has both removed. The kernel lets one of the telling and
// the removing happen.
//
// A marker is named by its Create, <id>@<owner session>.<create sequence>, and
// only its own Create removes it while its run is going. The markers of a run
// that ended are told by whoever takes the run's lock: all that run's containers
// have ended. A marker told late, and an exit told again, reach the container
// they are of, as a container ID is never used for a second container, while its
// Pod lives or after.

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/runv8/runv8/internal/adapters/task/criruntime/contract"
)

// UnendedExitStatus is a failure because CRI-O keeps the last state it was
// answered when it loses the task service. A zero would report a container
// lost while it ran as completed.
const UnendedExitStatus uint32 = 255

// CheckExitsDir restricts, by its spelling alone, where an exits directory may
// be: in /run, and not below a directory of runv8, which a service empties when
// it starts. It does not look at what is there.
func CheckExitsDir(dir string) error {
	path, ok := strings.CutPrefix(strings.TrimPrefix(dir, "/var"), "/run/")
	if !ok || filepath.Clean(dir) != dir || strings.HasPrefix(path, "runv8") {
		return errors.New("CRI-O's exits directory must be a clean path in /run, outside the directories of runv8")
	}
	return nil
}

type crioExits struct {
	markers  *ExitMarkers
	name     string // this run's
	run      int    // the directory of this run's markers, locked until the process ends
	exitsDir string
	others   bool // Run also tells the other runs of markers that ended

	mu sync.Mutex
	// own has this run's Create of each container ID, until it is told or
	// forgotten: a second Create of the ID is refused meanwhile.
	own map[string]*ownMarker
	// What Run has not yet seen: the markers TellNow told, whose second files
	// Run now keeps, and those forgotten.
	told    []toldExit
	dropped []string
	wake    chan struct{}
}

// toldExit is a marker TellNow told, and when: the wait before its first
// exchange counts from then, however late Run takes it.
type toldExit struct {
	name string
	at   time.Time
}

// ownMarker is the marker of one Create of this run.
type ownMarker struct {
	name    string
	ended   bool    // its exit is confirmed: it is to be told, whoever tries
	failure failure // of Run to tell it
}

// OpenExitNotices is the ExitNotices of CRI-O with its exits directory, for
// the run of this process, which it locks. With others, Run also tells what the
// other runs of markers left once they ended.
func OpenExitNotices(markers *ExitMarkers, run, exitsDir string, others bool) (contract.ExitNotices, error) {
	fd, err := markers.lockOwnRun(run)
	if err != nil {
		return nil, err
	}
	return &crioExits{markers: markers, name: run, run: fd, exitsDir: exitsDir, others: others, own: make(map[string]*ownMarker), wake: make(chan struct{}, 1)}, nil
}

// markerName is the name of the marker of one Create.
func markerName(c contract.Container) string {
	return c.ID + "@" + c.Owner + "." + strconv.FormatUint(c.Sequence, 10)
}

// Prepare makes the two files of the marker: a container whose end could not be
// told is not created. When it fails it tries to remove what it made, and
// nothing that was there before. Its caller holds a lock: it makes files in this
// run's own directory and nothing more.
func (n *crioExits) Prepare(c contract.Container) (err error) {
	name := markerName(c)
	// A marker whose name is not read back would never be told.
	if _, ok := markerID(name); !ok {
		return fmt.Errorf("%q: %w", name, ErrNotMarker)
	}
	n.mu.Lock()
	_, taken := n.own[c.ID]
	if !taken {
		n.own[c.ID] = &ownMarker{name: name}
	}
	n.mu.Unlock()
	if taken {
		return fmt.Errorf("the exit of an earlier container %s is still to be told", c.ID)
	}
	defer func() {
		if err != nil {
			n.mu.Lock()
			n.dropLocked(name)
			n.mu.Unlock()
		}
	}()
	// The second file first: the marker of a Create that goes on has both.
	if err := createMarker(n.run, name+againSuffix); err != nil {
		return err
	}
	if err := createMarker(n.run, name); err != nil {
		return errors.Join(err, removeMarker(n.run, name+againSuffix))
	}
	return nil
}

// ownLocked is this run's marker of this name, with its container's ID, nil when
// it has none to tell.
func (n *crioExits) ownLocked(name string) (id string, _ *ownMarker) {
	id, _ = markerID(name)
	if own := n.own[id]; own != nil && own.name == name {
		return id, own
	}
	return id, nil
}

// dropLocked forgets that this run has a marker of this name to tell.
func (n *crioExits) dropLocked(name string) {
	if id, own := n.ownLocked(name); own != nil {
		delete(n.own, id)
	}
}

func (n *crioExits) signal() {
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

func (n *crioExits) Ended(c contract.Container) {
	n.mu.Lock()
	if _, own := n.ownLocked(markerName(c)); own != nil {
		own.ended = true
	}
	n.mu.Unlock()
	n.signal()
}

// TellNow tells c at once if its exit is confirmed and it is still to be told,
// also while Run tries it: the rename happens once. A failure leaves it for Run.
func (n *crioExits) TellNow(c contract.Container) error {
	name := markerName(c)
	n.mu.Lock()
	_, own := n.ownLocked(name)
	pending := own != nil && own.ended
	n.mu.Unlock()
	if !pending {
		return nil
	}
	exits := openExitsDirectory(n.exitsDir)
	defer exits.close()
	told, err := tellMarker(n.run, name, exits)
	if err != nil {
		return err
	}
	at := time.Now()
	n.mu.Lock()
	if told {
		n.told = append(n.told, toldExit{name, at})
	}
	n.dropLocked(name)
	n.mu.Unlock()
	n.signal()
	return nil
}

// Forget removes the marker, then its second file, which stays where the marker
// could not be removed. With the marker gone there is nothing more to tell, also
// when the second file could not be removed, which is a failure.
func (n *crioExits) Forget(c contract.Container) error {
	name := markerName(c)
	if err := removeMarker(n.run, name); err != nil {
		return err
	}
	err := removeMarker(n.run, name+againSuffix)
	n.mu.Lock()
	n.dropLocked(name)
	if err == nil {
		n.dropped = append(n.dropped, name)
	}
	n.mu.Unlock()
	n.signal()
	return err
}

// settleLocked hands again the second files of what TellNow told, and what Forget
// removed.
func (n *crioExits) settleLocked(again *exitRounds) {
	for _, exit := range n.told {
		again.keep(n.name, exit.name+againSuffix, exit.at)
	}
	for _, name := range n.dropped {
		again.drop(n.name, name+againSuffix)
	}
	n.told, n.dropped = nil, nil
}

// take returns the names of the markers Run is to try: of those whose exits are
// confirmed, the ones it has not tried, and with retry also those that fail.
func (n *crioExits) take(again *exitRounds, retry bool) (names []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.settleLocked(again)
	for _, own := range n.own {
		if own.ended && (retry || own.failure.err == nil) {
			names = append(names, own.name)
		}
	}
	return names
}

// tried notes the outcome of an attempt of Run. A marker that TellNow or Forget
// ended meanwhile is no longer there to fail.
func (n *crioExits) tried(name string, err error) {
	n.mu.Lock()
	if err == nil {
		n.dropLocked(name)
	} else if _, own := n.ownLocked(name); own != nil {
		own.failure.note(err)
	}
	n.mu.Unlock()
}

// failing sums up what fails at the end of a pass: the markers still to be told,
// and the second files.
func (n *crioExits) failing(again *exitRounds) (markers, second failures) {
	n.mu.Lock()
	n.settleLocked(again)
	for _, own := range n.own {
		markers.add(&own.failure)
	}
	n.mu.Unlock()
	return markers, again.failing(n.name)
}

// Run renames the markers of the Creates that ended into the exits directory,
// trying those that failed again, exchanges their second files when due, and
// with others looks after the runs that ended.
func (n *crioExits) Run(ctx context.Context, warn func(error, int)) {
	again := newExitRounds(warn)
	var retryAt, othersAt time.Time
	delay, otherDelay := tellFirstRetry, tellFirstRetry
	var others *EndedRuns
	if n.others {
		others, othersAt = n.markers.EndedRuns(n.name, warn), time.Now()
	}
	for {
		var timer <-chan time.Time
		if at := earlier(earlier(retryAt, othersAt), again.next(n.name)); !at.IsZero() {
			timer = time.After(time.Until(at))
		}
		select {
		case <-ctx.Done():
			return
		case <-n.wake:
		case <-timer:
		}
		now := time.Now()
		retry := !retryAt.IsZero() && !now.Before(retryAt)
		if retry {
			retryAt, delay = time.Time{}, min(2*delay, tellLastRetry)
		}
		if names := n.take(&again, retry); len(names) > 0 || again.due(n.name, now) {
			exits := openExitsDirectory(n.exitsDir)
			for _, name := range names {
				if ctx.Err() != nil {
					exits.close()
					return
				}
				told, err := tellMarker(n.run, name, exits)
				if told {
					again.keep(n.name, name+againSuffix, time.Now())
				}
				n.tried(name, err)
			}
			again.exchange(n.name, n.run, exits, now)
			exits.close()
		}
		// Where all the markers that fail began to in this pass, whatever failed
		// before has ended, and their waits begin anew. Where the second files
		// that fail did so too, the failure is recorded.
		markers, second := n.failing(&again)
		switch {
		case markers.count == 0:
			retryAt = time.Time{}
		case !markers.old:
			retryAt, delay = time.Now().Add(tellFirstRetry), tellFirstRetry
		case retryAt.IsZero():
			retryAt = time.Now().Add(delay)
		}
		if all := markers.with(second); all.count > 0 && !all.old {
			warn(all.err, all.count)
		}
		if others != nil && !othersAt.IsZero() && !now.Before(othersAt) && ctx.Err() == nil {
			next, untold := others.Pass(ctx, n.exitsDir)
			// What could not be told is tried sooner than the next look.
			if untold > 0 {
				next, otherDelay = earlier(next, time.Now().Add(otherDelay)), min(2*otherDelay, tellLastRetry)
			} else {
				otherDelay = tellFirstRetry
			}
			othersAt = next
		}
	}
}
