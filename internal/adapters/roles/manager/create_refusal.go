package manager

import (
	"context"
	"errors"
	"fmt"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// A Create's refusal is recorded once, by the Create that decided it, at its
// one exit (conclude), after the settlement (settleCreateFailure, failCreate)
// has fixed the outcome it hands over. The record is the causal one:
// admission.refused names the fixed reason and stage of that outcome. A
// retained outcome handed to a retry or to a joined caller is not decided by
// that caller and records nothing; a caller's own end (cancellation,
// deadline) is its observation, not the task's decision; an authorization
// refusal is recorded by the RPC layer (logRPCAuthRefused), which also sees
// the requests that never reach the Manager. The reason travels with the
// error (api.Refusal), so the caller gets the same one on the direct path and
// on the socket.

// groupClosedRefusal is admission's refusal of a group closed or fencing, at
// stage admission, before_host or before_prepare. Nothing was issued when it
// is met, so nothing is in doubt: it is settled as a known refusal. blocker is
// the first condition of the reopen rule that held the group, copied in the
// hold that decided; "" when none could be named.
type groupClosedRefusal struct{ stage, blocker string }

func (e groupClosedRefusal) Error() string { return api.RefusalMessage(api.ReasonGroupClosed) }

func (e groupClosedRefusal) Unwrap() error {
	return api.NewRefusal(api.ReasonGroupClosed, e.stage, nil)
}

// groupClosedRefusalLocked is the refusal of group at stage, with the
// blocker copied now, under m.mu.
func (m *Manager) groupClosedRefusalLocked(group, stage string) error {
	return groupClosedRefusal{stage: stage, blocker: m.admissionBlockerLocked(group, m.deps.Hosts).blocker}
}

// hostStartFailed is a Create's refusal because the group's Host start
// failed: whatever its error says, the group refuses (host_start_failed). It
// unwraps to the start's own error, so the answer's wire code is the one that
// error gave.
type hostStartFailed struct{ err error }

func (e hostStartFailed) Error() string { return e.err.Error() }
func (e hostStartFailed) Unwrap() error { return e.err }

// incarnationExhausted is a Create's refusal because the sandbox's
// incarnation counter is spent, which is an operator's to fix. It unwraps to
// ErrResourceExhausted, whose wire code it keeps.
type incarnationExhausted struct{ err error }

func (e incarnationExhausted) Error() string { return e.err.Error() }
func (e incarnationExhausted) Unwrap() error { return e.err }

// rssRefusal makes an unusable RSS sample a retryable refusal. A confirmed
// Host exit has its own reason. Group closure and caller cancellation retain
// their existing errors. The Manager's diagnostics keep the wrapped cause.
func rssRefusal(err error) error {
	var closed groupClosedRefusal
	switch {
	case err == nil, errors.As(err, &closed):
		return err
	case errors.Is(err, hostpool.ErrHostProcessGone):
		return api.NewRefusal(api.ReasonHostExited, "", err)
	case errors.Is(err, hostpool.ErrRSSUnavailable), errors.Is(err, hostpool.ErrRSSLate):
		return api.NewRefusal(api.ReasonRSSUnavailable, "", err)
	}
	return err
}

// abandonedStartRefusal reports the recorded reason for abandonment. For a
// closed group it uses the blocker copied when the waiting Create woke.
func abandonedStartRefusal(err error) error {
	var abandoned hostStartupAbandoned
	switch {
	case !errors.As(err, &abandoned) || abandoned.cause == abandonUnproven:
		return api.NewRefusal(api.ReasonHostStartAbandoned, api.StageBeforeHost, err)
	case abandoned.cause == abandonShutdown:
		return fmt.Errorf("%w: the Manager is stopping", ErrManagerNotReady)
	}
	return groupClosedRefusal{stage: api.StageBeforeHost, blocker: abandoned.blocker}
}

type createDecision struct {
	reason, next, scope, stage, blocker, hostCode, class string
}

// conclude is the Create's one exit: it classifies the outcome, records its
// decision once, and returns the error to hand over, typed so that its reason
// reaches the caller.
func (c *createCall) conclude(err error) error {
	if err == nil {
		return nil
	}
	typed, decision, decided := c.classify(err)
	if !c.retained {
		if decided {
			c.emitDecision(decision)
		}
		typed = api.WithRefusalStage(typed, c.stage)
	}
	return typed
}

// classify is the outcome a Create ends with, as it is handed over, and the
// decision it records, if it records one.
func (c *createCall) classify(err error) (error, createDecision, bool) {
	var startFailed hostStartFailed
	var exhausted incarnationExhausted
	switch {
	case errors.As(err, &startFailed):
		return err, createDecision{reason: "host_start_failed", next: diag.NextRetry, scope: diag.ScopeGroup}, true
	case errors.As(err, &exhausted):
		return err, createDecision{reason: "resource_exhausted", next: diag.NextOperator, scope: diag.ScopeGroup}, true
	}
	// A retained outcome was decided, with its stage, by the Create that
	// settled it: this call adds none.
	stage := c.stage
	if c.retained {
		stage = ""
	}
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err, createDecision{}, false
	case errors.Is(err, ErrInvalidOwner), errors.Is(err, ErrOwnerLeaseExpired), errors.Is(err, ErrStaleGeneration), errors.Is(err, ErrTaskFinalized):
		return err, createDecision{}, false
	}
	var host api.HostRefusal
	var closed groupClosedRefusal
	switch {
	case errors.As(err, &host):
		return err, createDecision{reason: host.Reason, next: diag.NextRetry, scope: diag.ScopeTask, hostCode: host.HostCode}, true
	case errors.As(err, &closed):
		return err, createDecision{reason: api.ReasonGroupClosed, next: diag.NextOperator, scope: diag.ScopeGroup, stage: closed.stage, blocker: closed.blocker}, true
	case errors.Is(err, errHostNoSwapUnavailable):
		return err, createDecision{reason: "host_noswap_unavailable", next: diag.NextOperator, scope: diag.ScopeGroup}, true
	}
	if reason, stage := api.RefusalOf(err); reason != "" {
		decision := createDecision{reason: reason, next: diag.NextRetry, scope: diag.ScopeGroup, stage: stage}
		switch reason {
		case api.ReasonManagerNotReady:
			decision.scope = diag.ScopeProcess
		case api.ReasonTaskIDReclaiming:
			decision.scope = diag.ScopeTask
		case api.ReasonCleanupUncertain:
			decision.next = diag.NextOperator
		case api.ReasonRSSUnavailable:
			// The reason covers a late measurement and a failed one; the
			// record tells them apart.
			if errors.Is(err, hostpool.ErrRSSLate) {
				decision.class = diag.ClassDeadlineExceeded
			}
		}
		return err, decision, true
	}
	switch {
	case errors.Is(err, ErrManagerNotReady):
		return api.NewRefusal(api.ReasonManagerNotReady, stage, err), createDecision{reason: api.ReasonManagerNotReady, next: diag.NextRetry, scope: diag.ScopeProcess}, true
	case errors.Is(err, ErrUncertainCleanup):
		return api.NewRefusal(api.ReasonCleanupUncertain, stage, err), createDecision{reason: api.ReasonCleanupUncertain, next: diag.NextOperator, scope: diag.ScopeGroup}, true
	case errors.Is(err, hostpool.ErrHostRefused):
		return err, createDecision{reason: "host_refused", next: diag.NextRetry, scope: diag.ScopeGroup}, true
	case errors.Is(err, ErrResourceExhausted):
		return err, createDecision{reason: "resource_exhausted", next: diag.NextRetry, scope: diag.ScopeGroup}, true
	}
	return err, createDecision{}, false
}

// emitDecision records the Create's decision. The owner and the group are
// the request's own once it was checked and the request's untrusted fields
// before (the record keeps only a valid identifier).
func (c *createCall) emitDecision(d createDecision) {
	m := c.m
	if m == nil || m.cfg.Diag == nil {
		return
	}
	r := diag.New(diag.LevelWarn, diag.EventAdmissionRefused)
	r.Op, r.Result, r.Reason, r.Scope, r.Next = api.MethodCreate, diag.ResultRefused, d.reason, d.scope, d.next
	sandbox := c.request.SandboxID
	if c.owner != nil {
		sandbox = c.owner.sandbox
	}
	r.Set(diag.IDGroup, c.group).Set(diag.IDSandbox, sandbox)
	if d.scope == diag.ScopeTask {
		r.Set(diag.IDTask, c.request.TaskID)
	}
	stage := d.stage
	if stage == "" {
		stage = c.stage
	}
	if stage != "" {
		r.Str(diag.FieldStage, stage)
	}
	if d.blocker != "" {
		r.Str(diag.FieldBlocker, d.blocker)
	}
	if d.hostCode != "" {
		r.Str(diag.FieldCode, d.hostCode)
	}
	if d.class != "" {
		r.Str(diag.FieldClass, d.class)
	}
	m.emit(c.ctx, r)
}
