package dedicatedjournal

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Observer reports what is proven about a generation that may have ended. A
// fact it cannot establish is false, and an error means nothing is proven:
// either way the generation is kept.
type Observer interface {
	Observe(ctx context.Context, r Record) (Retirement, error)
}

// UnitProbe answers the two facts only the system manager can give. It is the
// seam for the D-Bus route: the default has none, so these stay unproven.
type UnitProbe interface {
	// UnitAbsent: no unit of this name is loaded.
	UnitAbsent(ctx context.Context, unit string) (bool, error)
	// InvocationAbsent: no unit runs under this invocation ID.
	InvocationAbsent(ctx context.Context, invocation string) (bool, error)
}

// Killer ends the processes of a generation by killing its leaf cgroup, which
// it opens by the identity the generation's attestation recorded. A leaf that is
// already gone is no error. The journal decides whether a generation may be
// killed (mayKill); the implementation, which holds the cgroup mount, does the
// kill. Recover and Reclaim take one as an argument; Settle never does.
type Killer interface {
	Kill(ctx context.Context, r Record) error
}

// LocalObserver proves the facts the kernel's own files give (the leaf cgroup
// is gone, the recorded process is gone) and leaves the unit facts to Units;
// with no Units they stay unproven.
type LocalObserver struct {
	Units UnitProbe
}

const (
	cgroupRoot = "/sys/fs/cgroup"
	procRoot   = "/proc"
)

func (o LocalObserver) Observe(ctx context.Context, r Record) (Retirement, error) {
	var e Retirement
	var errs []error
	// A leaf is gone only when nothing at all is at its path.
	if _, err := os.Lstat(filepath.Join(cgroupRoot, r.Pod.Path, r.Unit)); errors.Is(err, os.ErrNotExist) {
		e.LeafGone = true
	} else if err != nil {
		errs = append(errs, fmt.Errorf("leaf cgroup: %w", err))
	}
	if a := r.Attestation; a != nil {
		switch start, err := processStartTicks(a.PID); {
		case errors.Is(err, os.ErrNotExist):
			e.PIDExited = true
		case err != nil:
			errs = append(errs, fmt.Errorf("process: %w", err))
		case start != a.StartTicks:
			e.PIDExited = true // the number was reused by another process
		}
	}
	if o.Units != nil {
		if absent, err := o.Units.UnitAbsent(ctx, r.Unit); err != nil {
			errs = append(errs, fmt.Errorf("unit: %w", err))
		} else {
			e.UnitAbsent = absent
		}
		if a := r.Attestation; a != nil {
			if absent, err := o.Units.InvocationAbsent(ctx, a.Invocation); err != nil {
				errs = append(errs, fmt.Errorf("invocation: %w", err))
			} else {
				e.InvocationAbsent = absent
			}
		}
	}
	return e, errors.Join(errs...)
}

// processStartTicks reads the start time of pid (field 22 of stat).
func processStartTicks(pid int) (uint64, error) {
	data, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0, err
	}
	closeParen := strings.LastIndexByte(string(data), ')')
	if closeParen < 0 {
		return 0, ErrUnavailable
	}
	fields := strings.Fields(string(data[closeParen+1:]))
	if len(fields) <= 19 {
		return 0, ErrUnavailable
	}
	value, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil || value == 0 {
		return 0, ErrUnavailable
	}
	return value, nil
}

// RecoverReport counts what Recover did. Kept generations stay in the journal
// and keep their Pod closed to a new dedicated generation (Reserve refuses it)
// until a later Recover can prove them over. Live generations are the ones
// whose lock a Reservation of this Journal holds: a start still under way, not
// a generation that needs resolving, so they are counted apart from Kept.
// Unexamined generations are the ones a Recover got no answer about before it
// stopped observing, out of time or with ctx ended; they stay in the journal too.
// Failures has at most one for each generation; its text is the generation's
// SpawnID, a colon and the reason.
type RecoverReport struct {
	Examined   int
	Forgotten  int
	Kept       int
	Live       int
	Unexamined int
	Failures   []error
}

// counted adds a held lock to the report (Live for a start under way, Kept
// for any other holder) and says whether err was one.
func (report *RecoverReport) counted(err error) bool {
	switch {
	case errors.Is(err, errLive):
		report.Live++
	case errors.Is(err, errLockHeld):
		report.Kept++
	default:
		return false
	}
	return true
}

// examine is the order every settlement keeps: the generation's lock is seen
// free first, and only then are the facts observed. Every start of a
// generation carries its lock descriptor (a message in flight, a unit and its
// processes all hold it), so a generation that is absent after its lock was
// seen free never appears later. A held lock is errLockHeld or errLive. The
// lock is looked at under j.mu: one pass at a time touches it, so a pass never
// sees another's brief hold as a holder.
func (j *Journal) examine(ctx context.Context, r Record, o Observer) (Retirement, error) {
	j.mu.Lock()
	held, err := j.holdGeneration(ctx, r)
	if err == nil {
		held.Close()
	}
	j.mu.Unlock()
	if err != nil {
		return Retirement{}, err
	}
	if r.KernelBoot != j.boot {
		// Processes, units, cgroups and invocations belong to one boot of the
		// kernel: none of an earlier boot's can still exist.
		return Retirement{true, true, true, true}, nil
	}
	return o.Observe(ctx, r)
}

// Settle is for the owner of a generation that has ended its processes (or
// whose Host ended itself): it waits, within ctx, until the generation's lock is
// free and o proves it ended, and then removes it. It reports whether the
// generation is gone. It takes no Killer: an owner's Settle never kills. The
// caller closes its own Reservation of the generation first, or its lock keeps
// the generation held.
func (j *Journal) Settle(ctx context.Context, spawnID string, o Observer) (bool, error) {
	return j.resolveOne(ctx, spawnID, o, nil, settleOwner)
}

// Reclaim is Recover for one generation, for a start that finds the Pod held by
// it: a generation of an earlier Manager that is still running is ended (see
// Recover), and one that must not be touched (the lock of a start under way,
// or of a Host of this Manager's own generation) is left and reported as not
// gone.
func (j *Journal) Reclaim(ctx context.Context, spawnID string, o Observer, k Killer) (bool, error) {
	return j.resolveOne(ctx, spawnID, o, k, settleStart)
}

func (j *Journal) resolveOne(ctx context.Context, spawnID string, o Observer, k Killer, mode settleMode) (bool, error) {
	if !lowerHex(spawnID, 32) {
		return false, ErrAuthority
	}
	report, err := j.recover(ctx, o, k, spawnID, mode, nil)
	return err == nil && report.Kept == 0 && report.Live == 0, errors.Join(append([]error{err}, report.Failures...)...)
}

// Recover resolves the generations of this scope that are not live: the scan
// that every operation starts with already removes uncommitted leftovers, and
// each remaining generation, of an earlier Manager or of this one, is removed
// if and only if its lock is free and o proves it ended. The lock decides
// which generations are live: a Reservation, a message in flight and a running
// unit all hold it. A generation of another scope is not touched.
//
// A generation that an earlier Manager (another Generation of this scope)
// attested, in this boot of the kernel, and whose unit still holds its lock is
// ended: k (when given) writes cgroup.kill to its leaf, and the generation is then
// examined again, in the same call, until its lock is free and the facts prove
// it ended. A generation of this Manager's own Generation is never killed here:
// its owner ends it. A generation that is not proven over because a unit or a
// process is still going away is examined again in the same call, every 10 to
// 200 ms for at most settleWindow, rather than left for the next pass.
//
// An error is returned only when the journal cannot be read or ctx ends; a
// generation it cannot prove over is kept and counted, never removed, and never
// stops the others.
//
// When ctx has a deadline, observing, and killing with it, stops after three
// quarters of the time left, so that what was proven over is still removed
// within ctx. The generations are taken in SpawnID order, starting after the
// last one that had its turn, and settleWindow bounds the observations of each,
// so a later call reaches those this one did not.
//
// The observations run outside the journal's index lock, which is taken once
// for the removals: one scan re-reads the journal, and a generation is removed
// only if its record is exactly the one that was observed and its lock is not
// held. So the cost is two scans however many generations there are, and
// evidence gathered before the lock is never applied to a changed generation.
func (j *Journal) Recover(ctx context.Context, o Observer, k Killer) (RecoverReport, error) {
	return j.recover(ctx, o, k, "", settlePass, nil)
}

// RecoverOnceEnded is Recover for records that another Manager wrote, which may
// still run: ended is asked once, after the records have been read and before
// any of them is examined, and its error ends the pass with none of them
// examined. Only the records read before it was asked are examined, so what a
// Manager that starts later records is not touched.
func (j *Journal) RecoverOnceEnded(ctx context.Context, o Observer, k Killer, ended func() error) (RecoverReport, error) {
	return j.recover(ctx, o, k, "", settlePass, ended)
}

const (
	settleRetryFirst = 10 * time.Millisecond
	settleRetryMax   = 200 * time.Millisecond
	// settleWindow bounds how long one generation is waited for in one call.
	settleWindow = 5 * time.Second
)

// mayKill says whether r may be killed with k: only when k is given, and only
// for an Attested generation of another Generation of this scope (its scope is
// the caller's check), made in this boot of the kernel (a handle of an earlier
// boot names nothing). Its own Generation's Hosts are ended by their owner, and
// an Intent's gate dies by itself.
func (j *Journal) mayKill(r Record, k Killer) bool {
	return k != nil && r.State == Attested && r.Attestation != nil && r.Owner.Generation != j.owner.Generation && r.KernelBoot == j.boot
}

// settleMode says who a generation is settled for.
type settleMode int

const (
	settlePass  settleMode = iota // Recover, over every generation
	settleOwner                   // Settle, for the generation's owner
	settleStart                   // Reclaim, for a start the generation holds up
)

// settleResult is settleOne's answer about a generation.
type settleResult int

const (
	settledKept settleResult = iota // not proven over: it stays
	settledOver                     // proven over, or already removed
	settledCut                      // the pass's time ran out first: no answer
)

// settleOne examines one generation until it is proven over (settledOver), it is
// held by a lock that is not to be waited for or killed (settledKept, counted in
// report), or the window ends. A generation whose lock file is gone was removed
// by someone else and is over. For its owner a held lock is waited for (the
// owner has ended or is ending it); otherwise only a lock this call killed for
// is. The window bounds the observations and the kill of a pass; a generation
// asked for alone has all of ctx for both. A window that until, when set, has
// shortened is cut: it ends with no answer and nothing counted (settledCut).
func (j *Journal) settleOne(ctx context.Context, r Record, o Observer, k Killer, mode settleMode, until time.Time, report *RecoverReport) (settleResult, error) {
	end := time.Now().Add(settleWindow)
	short := !until.IsZero() && until.Before(end)
	if short {
		end = until
	}
	window, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	look := window
	if mode != settlePass {
		look = ctx
	}
	killed := false
	var unproven error
	for delay := settleRetryFirst; ; delay = min(2*delay, settleRetryMax) {
		e, err := j.examine(look, r, o)
		switch {
		case errors.Is(err, errGone):
			return settledOver, nil
		case errors.Is(err, errLive):
			report.Live++
			return settledKept, nil
		case errors.Is(err, errLockHeld):
			unproven = nil
			if j.mayKill(r, k) && !killed {
				// Nothing is killed once the time for it has ended. A kill refused
				// for that is no failure: the wait below ends this generation.
				kerr := look.Err()
				if kerr == nil {
					kerr = k.Kill(look, r)
				}
				if kerr == nil {
					killed = true
				} else if kerr != look.Err() {
					report.Kept++
					report.Failures = append(report.Failures, fmt.Errorf("%s: kill: %w", r.SpawnID, kerr))
					return settledKept, nil
				}
			} else if !killed && mode != settleOwner {
				report.Kept++
				return settledKept, nil
			}
		case err != nil:
			unproven = err
		case retired(r.State, e):
			return settledOver, nil
		default:
			unproven = nil
		}
		select {
		case <-window.Done():
			if err := ctx.Err(); err != nil {
				return settledKept, err
			}
			if short {
				return settledCut, nil
			}
			report.Kept++
			if unproven != nil {
				report.Failures = append(report.Failures, fmt.Errorf("%s: %w", r.SpawnID, unproven))
			}
			return settledKept, nil
		case <-time.After(delay):
		}
	}
}

// recover is Recover for every generation of the scope, or, when only is a
// SpawnID, for that generation alone. ended, when given, is RecoverOnceEnded's.
func (j *Journal) recover(ctx context.Context, o Observer, k Killer, only string, mode settleMode, ended func() error) (RecoverReport, error) {
	var report RecoverReport
	if j == nil || ctx == nil || o == nil {
		return report, ErrUnavailable
	}
	records, err := j.Snapshot(ctx)
	if err != nil {
		return report, err
	}
	ours := records[:0]
	for _, r := range records {
		if only != "" && r.SpawnID != only {
			continue
		}
		if r.Owner.Scope != j.owner.Scope {
			if only != "" {
				report.Kept++
				report.Failures = append(report.Failures, fmt.Errorf("%s: %w", only, ErrAuthority))
			}
			continue
		}
		ours = append(ours, r)
	}
	report.Unexamined = len(ours)
	if ended != nil && len(ours) > 0 {
		if err := ended(); err != nil {
			return report, err
		}
	}
	// until is when a pass over every generation stops observing; it stays zero
	// for one generation, and without a deadline.
	var until time.Time
	if only == "" {
		slices.SortFunc(ours, func(a, b Record) int { return strings.Compare(a.SpawnID, b.SpawnID) })
		j.mu.Lock()
		last := j.turn
		j.mu.Unlock()
		if next := slices.IndexFunc(ours, func(r Record) bool { return r.SpawnID > last }); next > 0 {
			ours = slices.Concat(ours[next:], ours[:next])
		}
		if deadline, ok := ctx.Deadline(); ok {
			until = deadline.Add(-time.Until(deadline) / 4)
		}
	}
	var decided []Record
	for _, r := range ours {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if !until.IsZero() && !time.Now().Before(until) {
			break
		}
		result, err := j.settleOne(ctx, r, o, k, mode, until, &report)
		// One that the pass's time cut short comes first in the next pass, unless
		// it already came first in this one.
		if only == "" && (result != settledCut || report.Examined == 0) {
			j.mu.Lock()
			j.turn = r.SpawnID
			j.mu.Unlock()
		}
		if err != nil {
			return report, err
		}
		if result == settledCut {
			break
		}
		report.Examined++
		report.Unexamined--
		if result == settledOver {
			decided = append(decided, r)
		}
	}
	if len(decided) == 0 {
		return report, nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return report, err
	}
	index, err := j.lockIndex(ctx)
	if err != nil {
		return report, err
	}
	defer index.Close()
	current, err := j.scan(ctx)
	if err != nil {
		return report, err
	}
	removed := false
	for _, observed := range decided {
		id := observed.SpawnID
		if err := ctx.Err(); err != nil {
			return report, errors.Join(err, j.syncIf(removed))
		}
		now, ok := current[id]
		if !ok {
			continue // already gone
		}
		if !reflect.DeepEqual(now, observed) {
			report.Kept++
			report.Failures = append(report.Failures, fmt.Errorf("%s: the generation changed after it was observed", id))
			continue
		}
		hold, err := j.holdGeneration(ctx, now)
		if errors.Is(err, errGone) {
			continue // removed by someone else since the scan
		}
		if report.counted(err) {
			continue
		}
		if err != nil {
			report.Kept++
			report.Failures = append(report.Failures, fmt.Errorf("%s: %w", id, err))
			continue
		}
		err = j.unlinkGeneration(id)
		hold.Close()
		removed = true
		if err != nil {
			report.Kept++
			report.Failures = append(report.Failures, fmt.Errorf("%s: %w", id, err))
			continue
		}
		report.Forgotten++
	}
	return report, j.syncIf(removed)
}

// syncIf makes removed names durable with one fsync of the journal directory.
func (j *Journal) syncIf(removed bool) error {
	if !removed {
		return nil
	}
	return unix.Fsync(int(j.root.Fd()))
}
