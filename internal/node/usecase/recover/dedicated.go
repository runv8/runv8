package recover

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/runv8/runv8/internal/node/domain/hosts"
)

type DedicatedMode uint8

const (
	DedicatedPass DedicatedMode = iota
	DedicatedOwner
	DedicatedStart
)

type DedicatedReport struct {
	Examined   int
	Forgotten  int
	Kept       int
	Live       int
	Unexamined int
	Failures   []error
}

type DedicatedIdentity struct {
	SpawnID, Scope, OwnerGeneration, KernelBoot string
	Phase                                       hosts.LaunchPhase
	HasAttestation                              bool
}

// DedicatedRecords provides the operations of one dedicated Host recovery
// pass. The store retains ownership of its mutex, index lock and file locks.
type DedicatedRecords[R any] struct {
	Scope, OwnerGeneration string
	Boot                   func() string
	Identity               func(R) DedicatedIdentity
	Snapshot               func(context.Context) ([]R, error)
	Turn                   func() string
	SetTurn                func(string)
	CheckLock              func(context.Context, R) error
	Observe                func(context.Context, R) (hosts.RetirementEvidence, error)
	Kill                   func(context.Context, R) error
	WithCurrent            func(context.Context, func(DedicatedRemoval[R]) error) error
	Gone, Live, Held       error
	Authority              error
	RetryFirst, RetryMax   time.Duration
	SettleWindow           time.Duration
}

// DedicatedRemoval revalidates and removes generations under one index lock.
type DedicatedRemoval[R any] struct {
	Current func(observed R) (now R, exists, unchanged bool)
	// Remove reports attempted once it took the generation lock and tried
	// unlinking. Even a failed unlink may leave names to sync.
	Remove func(context.Context, R) (attempted bool, err error)
	Sync   func(removed bool) error
}

// RecoverDedicated examines only the generations in the snapshot it took
// before asking ended. A nonempty only selects a single generation.
func RecoverDedicated[R any](ctx context.Context, records DedicatedRecords[R], only string, mode DedicatedMode, ended func() error) (DedicatedReport, error) {
	var report DedicatedReport
	snapshot, err := records.Snapshot(ctx)
	if err != nil {
		return report, err
	}
	ours := snapshot[:0]
	for _, r := range snapshot {
		id := records.Identity(r)
		if only != "" && id.SpawnID != only {
			continue
		}
		if id.Scope != records.Scope {
			if only != "" {
				report.Kept++
				report.Failures = append(report.Failures, fmt.Errorf("%s: %w", only, records.Authority))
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
	// Leave one quarter of a full pass's time for the removals.
	var until time.Time
	if only == "" {
		slices.SortFunc(ours, func(a, b R) int {
			return strings.Compare(records.Identity(a).SpawnID, records.Identity(b).SpawnID)
		})
		last := records.Turn()
		if next := slices.IndexFunc(ours, func(r R) bool { return records.Identity(r).SpawnID > last }); next > 0 {
			ours = slices.Concat(ours[next:], ours[:next])
		}
		if deadline, ok := ctx.Deadline(); ok {
			until = deadline.Add(-time.Until(deadline) / 4)
		}
	}
	var decided []R
	for _, r := range ours {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if !until.IsZero() && !time.Now().Before(until) {
			break
		}
		id := records.Identity(r)
		result, err := records.settle(ctx, r, id, mode, until, &report)
		// A generation cut short comes first next time unless it already
		// came first here.
		if only == "" && (result != dedicatedCut || report.Examined == 0) {
			records.SetTurn(id.SpawnID)
		}
		if err != nil {
			return report, err
		}
		if result == dedicatedCut {
			break
		}
		report.Examined++
		report.Unexamined--
		if result == dedicatedOver {
			decided = append(decided, r)
		}
	}
	if len(decided) == 0 {
		return report, nil
	}
	err = records.WithCurrent(ctx, func(removal DedicatedRemoval[R]) error {
		return records.forget(ctx, removal, decided, &report)
	})
	return report, err
}

func (records DedicatedRecords[R]) forget(ctx context.Context, removal DedicatedRemoval[R], decided []R, report *DedicatedReport) error {
	removed := false
	for _, observed := range decided {
		id := records.Identity(observed).SpawnID
		if err := ctx.Err(); err != nil {
			return errors.Join(err, removal.Sync(removed))
		}
		now, exists, unchanged := removal.Current(observed)
		if !exists {
			continue
		}
		if !unchanged {
			report.Kept++
			report.Failures = append(report.Failures, fmt.Errorf("%s: the generation changed after it was observed", id))
			continue
		}
		attempted, err := removal.Remove(ctx, now)
		removed = removed || attempted
		switch {
		case !attempted && errors.Is(err, records.Gone):
		case !attempted && errors.Is(err, records.Live):
			report.Live++
		case !attempted && errors.Is(err, records.Held):
			report.Kept++
		case err != nil:
			report.Kept++
			report.Failures = append(report.Failures, fmt.Errorf("%s: %w", id, err))
		default:
			report.Forgotten++
		}
	}
	return removal.Sync(removed)
}

type dedicatedResult uint8

const (
	dedicatedKept dedicatedResult = iota
	dedicatedOver
	dedicatedCut
)

func (records DedicatedRecords[R]) examine(ctx context.Context, r R, id DedicatedIdentity) (hosts.RetirementEvidence, error) {
	if err := records.CheckLock(ctx, r); err != nil {
		return hosts.RetirementEvidence{}, err
	}
	if id.KernelBoot != records.Boot() {
		// Processes, units, cgroups and invocations belong to one boot.
		return hosts.RetirementEvidence{PIDExited: true, LeafGone: true, InvocationAbsent: true, UnitAbsent: true}, nil
	}
	return records.Observe(ctx, r)
}

func (records DedicatedRecords[R]) mayKill(id DedicatedIdentity) bool {
	return records.Kill != nil && id.Phase == hosts.LaunchAttested && id.HasAttestation &&
		id.OwnerGeneration != records.OwnerGeneration && id.KernelBoot == records.Boot()
}

// A full pass bounds observation and kill of each generation by its window.
// A generation selected alone has all of ctx for both operations.
func (records DedicatedRecords[R]) settle(ctx context.Context, r R, id DedicatedIdentity, mode DedicatedMode, until time.Time, report *DedicatedReport) (dedicatedResult, error) {
	end := time.Now().Add(records.SettleWindow)
	short := !until.IsZero() && until.Before(end)
	if short {
		end = until
	}
	window, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	look := window
	if mode != DedicatedPass {
		look = ctx
	}
	killed := false
	var unproven error
	for delay := records.RetryFirst; ; delay = min(2*delay, records.RetryMax) {
		e, err := records.examine(look, r, id)
		switch {
		case errors.Is(err, records.Gone):
			return dedicatedOver, nil
		case errors.Is(err, records.Live):
			report.Live++
			return dedicatedKept, nil
		case errors.Is(err, records.Held):
			unproven = nil
			if records.mayKill(id) && !killed {
				// A kill refused because its time ended is handled by the wait.
				kerr := look.Err()
				if kerr == nil {
					kerr = records.Kill(look, r)
				}
				if kerr == nil {
					killed = true
				} else if kerr != look.Err() {
					report.Kept++
					report.Failures = append(report.Failures, fmt.Errorf("%s: kill: %w", id.SpawnID, kerr))
					return dedicatedKept, nil
				}
			} else if !killed && mode != DedicatedOwner {
				report.Kept++
				return dedicatedKept, nil
			}
		case err != nil:
			unproven = err
		case e.ProvesEnded(id.Phase):
			return dedicatedOver, nil
		default:
			unproven = nil
		}
		select {
		case <-window.Done():
			if err := ctx.Err(); err != nil {
				return dedicatedKept, err
			}
			if short {
				return dedicatedCut, nil
			}
			report.Kept++
			if unproven != nil {
				report.Failures = append(report.Failures, fmt.Errorf("%s: %w", id.SpawnID, unproven))
			}
			return dedicatedKept, nil
		case <-time.After(delay):
		}
	}
}
