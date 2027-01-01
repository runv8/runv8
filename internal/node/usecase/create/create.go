// Package create coordinates admission, reservation and placement of a task.
package create

import "context"

// Operations connects one Create to its state and to the resources it needs.
// AdmitLocked leaves the state locked when it admits a new Create.
type Operations struct {
	CheckRequest             func() error
	CheckLimits              func() error
	CheckEarlyAdmission      func() error
	AcquireOwnerLease        func() (context.Context, context.CancelFunc, func(), error)
	AcquireSandboxTransition func(context.Context) (func(), error)
	AdmitLocked              func(context.Context, context.CancelFunc) (done bool, err error)

	IsInfra                          func() bool
	ReserveCancellationWatcherLocked func() (start, release func(), err error)
	RecordTaskLocked                 func() error
	ReserveAndUnlock                 func()
	BeginPlacement                   func()
	PlaceInfra                       func() error
	PlaceApp                         func() (done bool, err error)
	AwaitRecord                      func() error
	CommitAppLocked                  func()
	EndGroupCreate                   func(locked bool)
	ForgetExitMarker                 func()
}

// Run owns the order of Create, including the lifetimes of its lease and
// sandbox transition. The adapter owns the state locks.
func Run(o Operations) error {
	if err := o.CheckRequest(); err != nil {
		return err
	}
	if err := o.CheckLimits(); err != nil {
		return err
	}
	if err := o.CheckEarlyAdmission(); err != nil {
		return err
	}
	ctx, cancel, releaseLease, err := o.AcquireOwnerLease()
	if err != nil {
		return err
	}
	defer cancel()
	defer releaseLease()
	releaseTransition, err := o.AcquireSandboxTransition(ctx)
	if err != nil {
		return err
	}

	// Both cleanup steps that reacquire the state lock run on ordinary
	// returns. Unwinding past a panic with that lock held must not wait for it.
	err = createInTransition(o, ctx, cancel)
	releaseTransition()
	if err != nil {
		o.ForgetExitMarker()
	}
	return err
}

func createInTransition(o Operations, ctx context.Context, cancel context.CancelFunc) error {
	if done, err := o.AdmitLocked(ctx, cancel); done {
		return err
	}
	// The infra watcher can publish cancellation. The app decides its own
	// outcome in the hold that observes preparation.
	var startWatcher func()
	if o.IsInfra() {
		start, release, err := o.ReserveCancellationWatcherLocked()
		if err != nil {
			return err
		}
		defer release()
		startWatcher = start
	}
	if err := o.RecordTaskLocked(); err != nil {
		return err
	}
	o.ReserveAndUnlock()
	o.BeginPlacement()
	locked, err := placeAndCommit(o, startWatcher)
	o.EndGroupCreate(locked)
	return err
}

func placeAndCommit(o Operations, startWatcher func()) (locked bool, err error) {
	if startWatcher != nil {
		startWatcher()
		return false, o.PlaceInfra()
	}
	if done, err := o.PlaceApp(); done {
		return false, err
	}
	if err := o.AwaitRecord(); err != nil {
		return false, err
	}
	o.CommitAppLocked()
	return true, nil
}
