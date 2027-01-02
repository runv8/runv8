package dedicatedjournal

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/runv8/runv8/internal/node/domain/hosts"
	"github.com/runv8/runv8/internal/node/usecase/recover"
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
// killed; the implementation, which holds the cgroup mount, does the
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
type RecoverReport recover.DedicatedReport

// checkGenerationLock confirms the generation's lock was free before any
// observation. A start carries its lock descriptor through messages in flight,
// units and processes. An absent generation after a free lock never appears
// later. j.mu prevents one pass seeing another pass's brief hold as a holder.
func (j *Journal) checkGenerationLock(ctx context.Context, r Record) error {
	j.mu.Lock()
	held, err := j.holdGeneration(ctx, r)
	if err == nil {
		held.Close()
	}
	j.mu.Unlock()
	return err
}

// Settle is for the owner of a generation that has ended its processes (or
// whose Host ended itself): it waits, within ctx, until the generation's lock is
// free and o proves it ended, and then removes it. It reports whether the
// generation is gone. It takes no Killer: an owner's Settle never kills. The
// caller closes its own Reservation of the generation first, or its lock keeps
// the generation held.
func (j *Journal) Settle(ctx context.Context, spawnID string, o Observer) (bool, error) {
	return j.resolveOne(ctx, spawnID, o, nil, recover.DedicatedOwner)
}

// Reclaim is Recover for one generation, for a start that finds the Pod held by
// it: a generation of an earlier Manager that is still running is ended (see
// Recover), and one that must not be touched (the lock of a start under way,
// or of a Host of this Manager's own generation) is left and reported as not
// gone.
func (j *Journal) Reclaim(ctx context.Context, spawnID string, o Observer, k Killer) (bool, error) {
	return j.resolveOne(ctx, spawnID, o, k, recover.DedicatedStart)
}

func (j *Journal) resolveOne(ctx context.Context, spawnID string, o Observer, k Killer, mode recover.DedicatedMode) (bool, error) {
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
	return j.recover(ctx, o, k, "", recover.DedicatedPass, nil)
}

// RecoverOnceEnded is Recover for records that another Manager wrote, which may
// still run: ended is asked once, after the records have been read and before
// any of them is examined, and its error ends the pass with none of them
// examined. Only the records read before it was asked are examined, so what a
// Manager that starts later records is not touched.
func (j *Journal) RecoverOnceEnded(ctx context.Context, o Observer, k Killer, ended func() error) (RecoverReport, error) {
	return j.recover(ctx, o, k, "", recover.DedicatedPass, ended)
}

const (
	settleRetryFirst = 10 * time.Millisecond
	settleRetryMax   = 200 * time.Millisecond
	// settleWindow bounds how long one generation is waited for in one call.
	settleWindow = 5 * time.Second
)

func (j *Journal) recover(ctx context.Context, o Observer, k Killer, only string, mode recover.DedicatedMode, ended func() error) (RecoverReport, error) {
	if j == nil || ctx == nil || o == nil {
		return RecoverReport{}, ErrUnavailable
	}
	records := recover.DedicatedRecords[Record]{
		Scope:           j.owner.Scope,
		OwnerGeneration: j.owner.Generation,
		Boot:            func() string { return j.boot },
		Identity:        dedicatedIdentity,
		Snapshot:        j.Snapshot,
		Turn:            j.recoveryTurn,
		SetTurn:         j.setRecoveryTurn,
		CheckLock:       j.checkGenerationLock,
		Observe: func(ctx context.Context, r Record) (hosts.RetirementEvidence, error) {
			e, err := o.Observe(ctx, r)
			return hosts.RetirementEvidence(e), err
		},
		WithCurrent:  j.withCurrentGenerations,
		Gone:         errGone,
		Live:         errLive,
		Held:         errLockHeld,
		Authority:    ErrAuthority,
		RetryFirst:   settleRetryFirst,
		RetryMax:     settleRetryMax,
		SettleWindow: settleWindow,
	}
	if k != nil {
		records.Kill = k.Kill
	}
	report, err := recover.RecoverDedicated(ctx, records, only, mode, ended)
	return RecoverReport(report), err
}

func dedicatedIdentity(r Record) recover.DedicatedIdentity {
	var phase hosts.LaunchPhase
	switch r.State {
	case Intent:
		phase = hosts.LaunchIntent
	case Attested:
		phase = hosts.LaunchAttested
	}
	return recover.DedicatedIdentity{
		SpawnID:         r.SpawnID,
		Scope:           r.Owner.Scope,
		OwnerGeneration: r.Owner.Generation,
		KernelBoot:      r.KernelBoot,
		Phase:           phase,
		HasAttestation:  r.Attestation != nil,
	}
}

func (j *Journal) recoveryTurn() string {
	j.mu.Lock()
	last := j.turn
	j.mu.Unlock()
	return last
}

func (j *Journal) setRecoveryTurn(spawnID string) {
	j.mu.Lock()
	j.turn = spawnID
	j.mu.Unlock()
}

func (j *Journal) withCurrentGenerations(ctx context.Context, apply func(recover.DedicatedRemoval[Record]) error) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	index, err := j.lockIndex(ctx)
	if err != nil {
		return err
	}
	defer index.Close()
	current, err := j.scan(ctx)
	if err != nil {
		return err
	}
	return apply(recover.DedicatedRemoval[Record]{
		Current: func(observed Record) (Record, bool, bool) {
			now, ok := current[observed.SpawnID]
			return now, ok, ok && reflect.DeepEqual(now, observed)
		},
		Remove: j.forgetGeneration,
		Sync:   j.syncIf,
	})
}

func (j *Journal) forgetGeneration(ctx context.Context, r Record) (bool, error) {
	hold, err := j.holdGeneration(ctx, r)
	if err != nil {
		return false, err
	}
	err = j.unlinkGeneration(r.SpawnID)
	hold.Close()
	return true, err
}

// syncIf makes removed names durable with one fsync of the journal directory.
func (j *Journal) syncIf(removed bool) error {
	if !removed {
		return nil
	}
	return unix.Fsync(int(j.root.Fd()))
}
