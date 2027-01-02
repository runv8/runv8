// Package rolerun runs the Manager's in-process roles, a sandbox's TaskService
// and its Front, as goroutines, and keeps the table of their runs.
//
// A run is never a process: it has no PID, cgroup or durable record. It is
// live while its goroutine runs and has ended once the goroutine returned.
// Ended evidence exists only for a run whose goroutine has returned.
package rolerun

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"syscall"
	"time"

	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
)

// Role is the in-process role of a run.
type Role string

const (
	RoleTaskService Role = "task_service"
	RoleFront       Role = "front"
)

const runIDLength = 32 // 128-bit random value encoded as lowercase hex

var (
	ErrInvalidRun  = errors.New("invalid role run")
	ErrUnknownRun  = errors.New("role run is unknown")
	ErrNotLive     = errors.New("role run has ended")
	ErrRunning     = errors.New("role run has not ended")
	ErrStopUnended = errors.New("role run did not end within the stop deadline")
	// ErrServingUnended is shutdown's answer when only runs that had reached
	// Ready did not end within its deadline.
	ErrServingUnended = errors.New("serving role run did not end within the shutdown deadline")
	// ErrShutdown refuses a reservation made after the Runner began shutdown.
	ErrShutdown = errors.New("role runner is shut down")
	// ErrStopping is a run a Stop has begun to end. It is not live: errors.Is
	// matches ErrNotLive. Wait gives its end.
	ErrStopping = fmt.Errorf("%w: a stop of the role run is under way", ErrNotLive)
)

var subjectIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// Identity names one run. It is the key of the run in the Manager's maps and
// records; it carries no process facts.
type Identity struct {
	RunID         string `json:"run_id"`
	Role          Role   `json:"role"`
	SubjectID     string `json:"subject_id"`
	ManagerBootID string `json:"manager_boot_id"`
}

func (id Identity) Validate() error {
	if len(id.RunID) != runIDLength || !lowerHex(id.RunID) || (id.Role != RoleTaskService && id.Role != RoleFront) ||
		!subjectIDPattern.MatchString(id.SubjectID) || id.ManagerBootID == "" {
		return ErrInvalidRun
	}
	return nil
}

// Ended is the evidence that a run's goroutine has returned, and of whether the
// run failed. Only this package makes it, and only after the run's Done channel
// closed: every evidence of one run says the same.
type Ended struct {
	identity Identity
	failed   bool
}

func (e Ended) Identity() Identity { return e.identity }

// Failed reports whether the run served and then ended with an error of its own,
// which a Stop that came while it was ending does not change.
func (e Ended) Failed() bool { return e.failed }

// Matches reports whether e is the ended evidence of exactly identity.
func (e Ended) Matches(identity Identity) bool {
	return identity.Validate() == nil && e.identity == identity
}

// Runner is the table of runs of one Manager boot.
type Runner struct {
	bootID string
	diag   *diaglog.Writer
	mu     sync.Mutex
	runs   map[string]*run
	closed bool // shutdown began: no new reservation
}

type run struct {
	identity    Identity
	cancel      context.CancelFunc
	done        chan struct{}
	ready       chan struct{}
	err         error
	returned    bool // serve returned; done closes once its end is logged
	readyCalled bool
	started     bool // READY was reached
	stopping    bool
	failed      bool // Ended.Failed, settled with returned
	// deadline is the startup attempt's absolute deadline, carried from Launch
	// to WaitReady. A context reports it through Deadline before its timer
	// callback sets Err, so it is compared with the clock under mu.
	deadline    time.Time
	hasDeadline bool
}

func New(bootID string, writer *diaglog.Writer) (*Runner, error) {
	if bootID == "" {
		return nil, ErrInvalidRun
	}
	return &Runner{bootID: bootID, diag: writer, runs: make(map[string]*run)}, nil
}

// FrontAcceptFailed records that the Front of identity could not accept a
// connection for want of a file descriptor, and goes on trying; failures is how
// many such accepts failed since its previous record. It reports whether the
// record was queued: the log's limits may drop it.
func (r *Runner) FrontAcceptFailed(identity Identity, cause error, failures int64) bool {
	if r.diag == nil {
		return false
	}
	record := diag.New(diag.LevelWarn, diag.EventFrontAcceptFailed)
	record.Result, record.Reason = diag.ResultFailed, "resource_exhausted"
	record.Scope, record.Next = diag.ScopeSandbox, diag.NextRetry
	record.Int(diag.FieldCount, failures)
	diag.Classify(cause,
		diag.Sentinel{Err: syscall.EMFILE, Class: diag.ClassResourceExhausted},
		diag.Sentinel{Err: syscall.ENFILE, Class: diag.ClassResourceExhausted},
	).Apply(&record)
	subject(&record, identity)
	return r.diag.Emit(record)
}

// Serve is one role's body. It receives the run's identity before it is
// started, calls ready once it serves, and returns when ctx ends or it fails.
type Serve func(ctx context.Context, identity Identity, ready func()) error

// Start starts serve for role and subject and returns its handle once serve
// called ready. A start that fails or is canceled returns at once, as soon as
// the attempt's context ends or serve returns, without waiting for serve. The
// run then stays in the table, marked stopping, and the Runner owns its end:
// Stop gives its ended evidence and shutdown's WaitStopped joins it. The
// caller must treat an error as "the run may still be running"; a caller that
// needs the run's identity after a failed start uses Launch and WaitReady.
func (r *Runner) Start(ctx context.Context, role Role, subject string, serve Serve) (*Handle, error) {
	h, err := r.Launch(ctx, role, subject, serve, nil)
	if err != nil {
		return nil, err
	}
	if err := h.WaitReady(ctx); err != nil {
		return nil, err
	}
	return h, nil
}

// startupErr is the error of an attempt whose context ended or whose absolute
// deadline passed. The clock is read as well as ctx.Err because a deadline's
// timer callback may not have run yet. Callers hold r.mu.
func startupErr(ctx context.Context, deadline time.Time, hasDeadline bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); ok && !time.Now().Before(d) {
		return context.DeadlineExceeded
	}
	if hasDeadline && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// Launch reserves and starts a run, returning its identity before it is ready.
// The caller must use WaitReady to settle startup and retain the handle until
// the run has ended, including when startup was canceled.
//
// The run is admitted once, under the lock: its deadline and the Runner's
// shutdown are checked and it enters the table in the same hold. An error
// before that means the run does not exist.
//
// reserved, when not nil, is called once with the run's handle after the run
// is in the table and before serve starts, so the caller installs its hold on
// the handle before serve can run. The run is already visible: a Stop or
// shutdown that comes meanwhile takes effect, and serve then starts with its
// context canceled. reserved must not block on the run's end. If reserved
// returns an error, serve never runs, the run leaves the table with its Done
// closed, and Launch returns that error.
func (r *Runner) Launch(ctx context.Context, role Role, subject string, serve Serve, reserved func(*Handle) error) (*Handle, error) {
	if r == nil || ctx == nil || serve == nil {
		return nil, ErrInvalidRun
	}
	deadline, hasDeadline := ctx.Deadline()
	var raw [runIDLength / 2]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, err
	}
	identity := Identity{RunID: hex.EncodeToString(raw[:]), Role: role, SubjectID: subject, ManagerBootID: r.bootID}
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	entry := &run{identity: identity, cancel: cancel, done: make(chan struct{}), ready: make(chan struct{}), deadline: deadline, hasDeadline: hasDeadline}
	handle := &Handle{runner: r, run: entry}
	r.mu.Lock()
	err := startupErr(ctx, deadline, hasDeadline)
	if err == nil && r.closed {
		err = ErrShutdown
	}
	if err != nil {
		r.mu.Unlock()
		cancel()
		return nil, err
	}
	r.runs[identity.RunID] = entry
	r.mu.Unlock()
	if reserved != nil {
		if err := reserved(handle); err != nil {
			r.mu.Lock()
			entry.err, entry.returned = err, true
			markStoppingLocked(entry)
			delete(r.runs, identity.RunID)
			close(entry.done)
			r.mu.Unlock()
			cancel()
			return nil, err
		}
	}
	go func() {
		err := serve(runCtx, identity, func() {
			r.mu.Lock()
			if !entry.readyCalled {
				entry.readyCalled = true
				close(entry.ready)
			}
			r.mu.Unlock()
		})
		// The end is logged before done closes: whatever waits for the end
		// comes after its record, and the goroutine ends with done.
		r.mu.Lock()
		entry.err, entry.returned = err, true
		started, stopping := entry.started, entry.stopping
		// Only no error or the run context's cancellation counts as stopped.
		failed := started && err != nil && !(stopping && errors.Is(err, context.Canceled))
		entry.failed = failed
		r.mu.Unlock()
		// A run that never reached Ready has one record, written once here
		// after its goroutine returned; it is not termination evidence either.
		if started {
			r.logEnded(identity, failed, stopping)
		} else if stopping {
			r.logStartFailed(identity, "start_canceled", err)
		} else {
			r.logStartFailed(identity, "start_failed", err)
		}
		close(entry.done)
	}()
	return handle, nil
}

// markStoppingLocked marks the run stopping and releases a WaitReady that
// waits for ready. Callers hold r.mu and cancel the run's context after
// releasing it.
func markStoppingLocked(entry *run) {
	entry.stopping = true
	if !entry.readyCalled {
		entry.readyCalled = true
		close(entry.ready)
	}
}

// WaitReady settles startup against cancellation and return. Cancellation
// requests stop but does not wait for the role to return; Done and Ended are
// the evidence of its eventual return.
func (h *Handle) WaitReady(ctx context.Context) error {
	if h == nil || h.runner == nil || h.run == nil || ctx == nil {
		return ErrInvalidRun
	}
	r, entry := h.runner, h.run
	var expiry <-chan time.Time
	if entry.hasDeadline {
		timer := time.NewTimer(time.Until(entry.deadline))
		defer timer.Stop()
		expiry = timer.C
	}
	select {
	case <-entry.ready:
	case <-entry.done:
	case <-ctx.Done():
	case <-expiry:
	}
	r.mu.Lock()
	if entry.started {
		r.mu.Unlock()
		return nil
	}
	// Ready is committed only while neither this wait's context nor the
	// attempt's absolute deadline has passed, checked under the lock.
	if err := startupErr(ctx, entry.deadline, entry.hasDeadline); err != nil {
		markStoppingLocked(entry)
		r.mu.Unlock()
		entry.cancel()
		return err
	}
	if entry.returned || entry.stopping {
		err := entry.err
		markStoppingLocked(entry)
		r.mu.Unlock()
		entry.cancel()
		return fmt.Errorf("%s ended before it served: %w", entry.identity.Role, errors.Join(ErrNotLive, err))
	}
	// role.started is written before the lock is released: the goroutine
	// reads started under the lock, so its role.ended always comes after.
	entry.started = true
	r.logStarted(entry.identity)
	r.mu.Unlock()
	return nil
}

// Handle is the caller's hold on one reserved run.
type Handle struct {
	runner *Runner
	run    *run
}

func (h *Handle) Identity() Identity    { return h.run.identity }
func (h *Handle) Done() <-chan struct{} { return h.run.done }
func (h *Handle) Stop(ctx context.Context) (Ended, error) {
	return h.runner.Stop(ctx, h.run.identity)
}

func (r *Runner) lookup(identity Identity) (*run, error) {
	if r == nil || identity.Validate() != nil || identity.ManagerBootID != r.bootID {
		return nil, ErrInvalidRun
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := r.runs[identity.RunID]
	if entry == nil || entry.identity != identity {
		return nil, ErrUnknownRun
	}
	return entry, nil
}

func ended(entry *run) bool {
	select {
	case <-entry.done:
		return true
	default:
		return false
	}
}

// evidence is the Ended of a run whose done has closed.
func (entry *run) evidence() Ended {
	return Ended{identity: entry.identity, failed: entry.failed}
}

// Live is nil while the run's goroutine runs and no Stop has begun. A run
// being stopped is ErrStopping, an ended one ErrNotLive.
func (r *Runner) Live(identity Identity) error {
	entry, err := r.lookup(identity)
	if err != nil {
		return err
	}
	if ended(entry) {
		return ErrNotLive
	}
	r.mu.Lock()
	stopping := entry.stopping
	r.mu.Unlock()
	if stopping {
		return ErrStopping
	}
	return nil
}

// Wait returns once the run ended, or ctx's error.
func (r *Runner) Wait(ctx context.Context, identity Identity) error {
	entry, err := r.lookup(identity)
	if err != nil {
		return err
	}
	select {
	case <-entry.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Ended returns the run's ended evidence without stopping it.
func (r *Runner) Ended(identity Identity) (Ended, bool) {
	entry, err := r.lookup(identity)
	if err != nil || !ended(entry) {
		return Ended{}, false
	}
	return entry.evidence(), true
}

// Stop cancels the run and waits for its goroutine within ctx. A run that
// has already ended gives its Ended whatever ctx is. A run that does not
// return within ctx has no ended evidence.
func (r *Runner) Stop(ctx context.Context, identity Identity) (Ended, error) {
	if ctx == nil {
		return Ended{}, ErrInvalidRun
	}
	entry, err := r.lookup(identity)
	if err != nil {
		return Ended{}, err
	}
	if ended(entry) {
		return entry.evidence(), nil
	}
	r.mu.Lock()
	if !ended(entry) {
		markStoppingLocked(entry)
	}
	r.mu.Unlock()
	entry.cancel()
	select {
	case <-entry.done:
		return entry.evidence(), nil
	case <-ctx.Done():
		return Ended{}, errors.Join(ErrStopUnended, ctx.Err())
	}
}

// RunState is one run of a census.
type RunState struct {
	Identity Identity
	Ended    bool
}

// Runs lists the runs of role and subject that are not forgotten.
func (r *Runner) Runs(role Role, subject string) []RunState {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var states []RunState
	for _, entry := range r.runs {
		if entry.identity.Role == role && entry.identity.SubjectID == subject {
			states = append(states, RunState{Identity: entry.identity, Ended: ended(entry)})
		}
	}
	return states
}

// RunsOf lists every run of role that is not forgotten.
func (r *Runner) RunsOf(role Role) []RunState {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var states []RunState
	for _, entry := range r.runs {
		if entry.identity.Role == role {
			states = append(states, RunState{Identity: entry.identity, Ended: ended(entry)})
		}
	}
	return states
}

// BeginShutdown closes the table to new reservations. It stops nothing.
func (r *Runner) BeginShutdown() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
}

// WaitStopped is the shutdown owner of every run, whatever state its owner left
// it in: serving, starting, canceled, or ended and not yet forgotten. It closes
// the table, asks each run still running to stop and waits for their goroutines
// to return: until ctx ends for a run that never reached Ready, for grace at most
// for one that did. It returns ErrStopUnended if one of the former is left, else
// ErrServingUnended, which it records, if one of the latter is. Call it after the
// other owners that stop runs or react to their end have joined.
func (r *Runner) WaitStopped(ctx context.Context, grace time.Duration) error {
	if r == nil || ctx == nil {
		return ErrInvalidRun
	}
	servingCtx, cancel := context.WithTimeout(ctx, grace)
	defer cancel()
	r.mu.Lock()
	r.closed = true
	// A run marked stopping no longer becomes Ready: which had is settled here.
	var starting, serving []*run
	var cancels []context.CancelFunc
	for _, entry := range r.runs {
		if !ended(entry) {
			markStoppingLocked(entry)
			cancels = append(cancels, entry.cancel)
		}
		if entry.started {
			serving = append(serving, entry)
		} else {
			starting = append(starting, entry)
		}
	}
	r.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	if len(unended(ctx, starting)) != 0 {
		return errors.Join(ErrStopUnended, ctx.Err())
	}
	left := unended(servingCtx, serving)
	if len(left) == 0 {
		return nil
	}
	r.logUnended(left[0].identity, len(left))
	return errors.Join(ErrServingUnended, servingCtx.Err())
}

// unended waits until ctx ends at most and returns the runs that have not ended.
func unended(ctx context.Context, runs []*run) []*run {
	var left []*run
	for _, entry := range runs {
		select {
		case <-entry.done:
		case <-ctx.Done():
			if !ended(entry) {
				left = append(left, entry)
			}
		}
	}
	return left
}

// logUnended records that count runs that had reached Ready did not end within
// shutdown, naming one of them.
func (r *Runner) logUnended(identity Identity, count int) {
	if r.diag == nil {
		return
	}
	record := diag.New(diag.LevelWarn, diag.EventDeadlineExpired)
	record.Op, record.Result, record.Reason = "stop", diag.ResultExpired, "deadline"
	record.Scope, record.Next = diag.ScopeProcess, diag.NextNone
	record.Int(diag.FieldCount, int64(count))
	subject(&record, identity)
	r.diag.Emit(record)
}

// Forget drops an ended run from the table; forgetting an unknown run is a
// no-op, and a run that has not ended is refused.
func (r *Runner) Forget(identity Identity) error {
	if r == nil || identity.Validate() != nil || identity.ManagerBootID != r.bootID {
		return ErrInvalidRun
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := r.runs[identity.RunID]
	if entry == nil {
		return nil
	}
	if entry.identity != identity {
		return ErrUnknownRun
	}
	if !ended(entry) {
		return ErrRunning
	}
	delete(r.runs, identity.RunID)
	return nil
}

func lowerHex(value string) bool {
	for _, c := range value {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func subject(r *diag.Record, identity Identity) {
	r.Str(diag.FieldRole, string(identity.Role)).Set(diag.IDSandbox, identity.SubjectID)
}

func (r *Runner) logStarted(identity Identity) {
	if r.diag == nil {
		return
	}
	record := diag.New(diag.LevelInfo, diag.EventRoleStarted)
	record.Op, record.Result = "start", diag.ResultOK
	subject(&record, identity)
	r.diag.Emit(record)
}

// logStartFailed records a run that ended before Ready, with the stage a
// failed start's error names, if any; a canceled start failed at no stage. The
// error's text is never written.
func (r *Runner) logStartFailed(identity Identity, reason string, cause error) {
	if r.diag == nil {
		return
	}
	record := diag.New(diag.LevelWarn, diag.EventRoleEnded)
	record.Op, record.Result, record.Reason = "start", diag.ResultFailed, reason
	record.Scope, record.Next = diag.ScopeSandbox, diag.NextNone
	subject(&record, identity)
	var staged interface{ FailedStage() string }
	if reason == "start_failed" && errors.As(cause, &staged) {
		record.Str(diag.FieldStage, staged.FailedStage())
	}
	r.diag.Emit(record)
}

func (r *Runner) logEnded(identity Identity, failed, stopping bool) {
	if r.diag == nil {
		return
	}
	// A run ends because it failed, because it was stopped, or because its role
	// finished on its own (a TaskService whose socket was retired).
	level, result, reason := diag.LevelInfo, diag.ResultOK, "returned"
	switch {
	case failed:
		level, result, reason = diag.LevelWarn, diag.ResultFailed, "serve_failed"
	case stopping:
		reason = "stopped"
	}
	record := diag.New(level, diag.EventRoleEnded)
	record.Op, record.Result, record.Reason = "exit", result, reason
	if level == diag.LevelWarn {
		record.Scope, record.Next = diag.ScopeSandbox, diag.NextNone
	}
	subject(&record, identity)
	r.diag.Emit(record)
}
