package observe

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/runv8/runv8/internal/node/domain/hosts"
)

// RSSSource reads the requested Host and timestamps the completion of the read.
type RSSSource struct {
	Read        func(context.Context) (hosts.RSSSample, time.Time, error)
	MaxAge      time.Duration
	Late        error
	ProcessGone error
}

// RSSAdmission samples outside the state lock. It returns with the lock held
// only on success, to keep the final age check and admission in the same hold.
type RSSAdmission struct {
	Source         RSSSource
	Wait           time.Duration
	RetryPause     time.Duration
	Unavailable    error
	ValidInputs    func() bool
	CheckDeadline  func(context.Context, time.Time) error
	LateError      func(context.Context, string) error
	Lock           func()
	Unlock         func()
	Current        func() bool
	ClosedRefusal  func() error
	ReportHostLost func()
}

// SampleAndLock retries late reads while there is time and the group stays open.
func (a RSSAdmission) SampleAndLock(ctx context.Context) (uint64, error) {
	until := time.Now().Add(a.Wait)
	if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(until) {
		until = callerDeadline
	}
	var notAfter time.Time // the first attempt uses only the freshness and caller bounds
	for {
		rss, err := a.sampleOnce(ctx, notAfter)
		if err == nil || !errors.Is(err, a.Source.Late) {
			return rss, err
		}
		a.Lock()
		closed := a.ClosedRefusal()
		a.Unlock()
		if closed != nil {
			return 0, closed
		}
		if ctx.Err() != nil || !time.Now().Add(a.RetryPause).Before(until) {
			return 0, lateForCaller(ctx, err)
		}
		pause := time.NewTimer(a.RetryPause)
		select {
		case <-ctx.Done():
			pause.Stop()
			return 0, lateForCaller(ctx, err)
		case <-pause.C:
		}
		if ctx.Err() != nil {
			return 0, lateForCaller(ctx, err)
		}
		notAfter = until
	}
}

func (a RSSAdmission) sampleOnce(ctx context.Context, notAfter time.Time) (_ uint64, err error) {
	if !a.ValidInputs() {
		return 0, a.Unavailable
	}
	started := time.Now()
	deadline := started.Add(a.Source.MaxAge)
	if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(deadline) {
		deadline = callerDeadline
	}
	if !notAfter.IsZero() && notAfter.Before(deadline) {
		deadline = notAfter
	}
	sampleCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := a.CheckDeadline(sampleCtx, deadline); err != nil {
		return 0, lateForCaller(ctx, err)
	}
	sample, completedAt, err := a.Source.Read(sampleCtx)
	a.Lock()
	defer func() {
		if err != nil {
			a.Unlock()
		}
	}()
	if !a.Current() {
		return 0, fmt.Errorf("the sampled Host is no longer the group's current one: %w", a.Unavailable)
	}
	if err != nil {
		if errors.Is(err, a.Source.Late) {
			// Keep the sampler's error text and propagate only the late marker
			// and the caller's own context error.
			return 0, lateForCaller(ctx, fmt.Errorf("sample exact host RSS: %w: %w: %v", a.Unavailable, a.Source.Late, err))
		}
		if errors.Is(err, a.Source.ProcessGone) {
			a.ReportHostLost()
			return 0, fmt.Errorf("sample exact host RSS: %w: %v", a.Source.ProcessGone, err)
		}
		return 0, fmt.Errorf("sample exact host RSS: %w: %v", a.Unavailable, err)
	}
	if !sample.ValidBetween(started, completedAt) {
		return 0, fmt.Errorf("HostPool returned an invalid or future RSS sample: %w", a.Unavailable)
	}
	if completedAt.Sub(sample.ObservedAt) > a.Source.MaxAge || !completedAt.Before(deadline) || sampleCtx.Err() != nil {
		return 0, lateForCaller(ctx, a.LateError(sampleCtx, "HostPool returned the RSS sample after its deadline"))
	}
	if closed := a.ClosedRefusal(); closed != nil {
		return 0, closed
	}
	// Include lock waits and all preceding checks in the sample's age.
	if now := time.Now(); now.Sub(sample.ObservedAt) > a.Source.MaxAge || !now.Before(deadline) {
		return 0, lateForCaller(ctx, a.LateError(sampleCtx, "the RSS sample aged past its bound before use"))
	}
	return sample.RSSBytes, nil
}

// lateForCaller propagates the caller's own context error when that context
// ended. Both the attempt and the retry loop may attach it.
func lateForCaller(caller context.Context, err error) error {
	if callerErr := caller.Err(); callerErr != nil && !errors.Is(err, callerErr) {
		return fmt.Errorf("%w: %w", err, callerErr)
	}
	return err
}

// RSSObserver publishes only fresh samples of its own incarnation. All
// callbacks from Registered onward run under the state lock.
type RSSObserver struct {
	Source         RSSSource
	Active         func() bool
	ConfirmGone    func(context.Context) error
	Lock           func()
	Unlock         func()
	Registered     func() bool
	Live           func() bool
	Stop           func()
	ReportHostLost func()
	Current        func() bool
	HasNewerSample func(time.Time) bool
	Publish        func()
}

// Tick reports whether the observer should keep running. Failure to measure
// skips a sample, except when there is evidence the incarnation has ended.
func (o RSSObserver) Tick(ctx context.Context) bool {
	if !o.Active() {
		return false
	}
	started := time.Now()
	deadline := started.Add(o.Source.MaxAge)
	sampleCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	sample, completedAt, err := o.Source.Read(sampleCtx)
	if err != nil && !errors.Is(err, o.Source.ProcessGone) && !errors.Is(err, o.Source.Late) {
		if gone := o.ConfirmGone(ctx); gone != nil {
			err = gone
		}
	}

	o.Lock()
	defer o.Unlock()
	if !o.Registered() {
		return false
	}
	if !o.Live() {
		o.Stop()
		return false
	}
	if errors.Is(err, o.Source.ProcessGone) {
		o.ReportHostLost()
		o.Stop()
		return false
	}
	if err != nil || !sample.ValidBetween(started, completedAt) {
		return true
	}
	if !o.Current() || o.HasNewerSample(sample.ObservedAt) {
		return true
	}
	// Age includes the preceding checks, some of which may wait for the pool.
	if now := time.Now(); !now.Before(deadline) || sampleCtx.Err() != nil || now.Sub(sample.ObservedAt) > o.Source.MaxAge {
		return true
	}
	o.Publish()
	return true
}
