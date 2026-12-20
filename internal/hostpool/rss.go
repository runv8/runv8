package hostpool

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/fsguard"
	"github.com/runv8/runv8/internal/supervisor"
)

const RSSSampleMaxAge = 100 * time.Millisecond

var ErrRSSUnavailable = errors.New("exact host RSS sample is unavailable")

// ErrHostProcessGone marks a Host check that found the process gone or
// replaced: it exited (or is a zombie), its PID now names another process
// (at any of the incarnation checks), or the pool's READY binding for it is
// absent, changed or no longer unique. It is evidence about the Host, not a
// failed measurement, wherever it is observed. It wraps ErrRSSUnavailable.
var ErrHostProcessGone = fmt.Errorf("the sampled Host process exited or was replaced: %w", ErrRSSUnavailable)

// ErrRSSLate marks an RSS measurement that is unknown only because its
// absolute deadline (RSSSampleMaxAge, or the caller's earlier one) passed
// before it was taken, returned or published. It refuses the admission that
// needed it and wraps ErrResourceExhausted, but it is not a fault of the Host
// and does not close the sharing group: a later sample can admit again.
var ErrRSSLate = fmt.Errorf("host RSS sample was not taken within its deadline: %w", api.ErrResourceExhausted)

// RSSLateError is the one constructor of a late-sample error. The error of
// the sample's own context is kept as text only, so the end of an internal
// sample deadline never reaches a caller as a context error.
func RSSLateError(ctx context.Context, what string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%s: %w: %w: %v", what, ErrRSSUnavailable, ErrRSSLate, err)
		}
	}
	return fmt.Errorf("%s: %w: %w", what, ErrRSSUnavailable, ErrRSSLate)
}

// SampleHostRSS reads the kernel's procfs resident-page count for one exact,
// currently cached RoleHost identity. It deliberately avoids a host RPC so a
// busy V8 worker cannot block the manager's memory admission check.
func (p *Pool) SampleHostRSS(ctx context.Context, identity supervisor.ProcessIdentity) (RSSSample, error) {
	if p == nil || ctx == nil {
		return RSSSample{}, ErrRSSUnavailable
	}
	started := time.Now()
	deadline := started.Add(RSSSampleMaxAge)
	if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(deadline) {
		deadline = callerDeadline
	}
	sampleCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := CheckRSSDeadline(sampleCtx, deadline, time.Now); err != nil {
		return RSSSample{}, err
	}
	if err := validateCachedHostIdentity(sampleCtx, p, identity); err != nil {
		return RSSSample{}, err
	}
	bytes, err := sampleLinuxProcessRSS(sampleCtx, identity, "/proc", os.ReadFile, time.Now)
	if err != nil {
		return RSSSample{}, err
	}
	if err := CheckRSSDeadline(sampleCtx, deadline, time.Now); err != nil {
		return RSSSample{}, err
	}
	if err := validateCachedHostIdentity(sampleCtx, p, identity); err != nil {
		return RSSSample{}, err
	}
	completedAt := time.Now()
	if !completedAt.Before(deadline) {
		return RSSSample{}, RSSLateError(sampleCtx, "sample completed after its absolute deadline")
	}
	if bytes == 0 {
		return RSSSample{}, fmt.Errorf("kernel reported zero resident bytes: %w", ErrRSSUnavailable)
	}
	return RSSSample{Identity: identity, RSSBytes: bytes, ObservedAt: completedAt}, nil
}

// CheckReadyBinding verifies the cached READY binding without starting a Host,
// opening a connection, or issuing Host RPC. The caller supplies one finite
// absolute deadline shared with its admission gate.
func (p *Pool) CheckReadyBinding(
	ctx context.Context,
	group string,
	identity supervisor.ProcessIdentity,
	backend Backend,
) (ReadyBindingCheck, error) {
	binding, err := p.checkReadyBinding(ctx, group, identity, backend)
	if errors.Is(err, ErrRSSLate) {
		// The shared RSS helpers keep context causes as text. Expose the cause
		// for binding checks only, including when the absolute deadline won.
		cause := ctx.Err()
		if cause == nil {
			cause = context.DeadlineExceeded
		}
		return binding, fmt.Errorf("%w: %w", err, cause)
	}
	return binding, err
}

func (p *Pool) checkReadyBinding(
	ctx context.Context,
	group string,
	identity supervisor.ProcessIdentity,
	backend Backend,
) (ReadyBindingCheck, error) {
	unknown := ReadyBindingCheck{Status: ReadyBindingUnknown}
	if p == nil || ctx == nil || !fsguard.ValidID(group) {
		return ReadyBindingCheck{Status: ReadyBindingMismatch}, fmt.Errorf("invalid READY binding inputs: %w", ErrRSSUnavailable)
	}
	if _, ok := ctx.Deadline(); !ok {
		return unknown, fmt.Errorf("READY binding check requires an absolute deadline: %w", ErrRSSUnavailable)
	}
	if identity.Validate() != nil || identity.Role != supervisor.RoleHost || identity.ManagerBootID != p.config.ManagerBootID || !supportedHostBackend(backend) {
		return ReadyBindingCheck{Status: ReadyBindingMismatch}, fmt.Errorf("invalid or unsupported READY binding identity/backend: %w", ErrRSSUnavailable)
	}

	if err := lockHostPoolUntil(ctx, &p.mu); err != nil {
		return unknown, fmt.Errorf("lock READY host cache: %w", err)
	}
	startup, check, err := cachedReadyBindingLocked(p, group, identity, backend)
	p.mu.Unlock()
	if err != nil {
		return check, err
	}
	status, err := observeProcessIncarnation(ctx, identity, os.ReadFile)
	if err != nil {
		return ReadyBindingCheck{Status: status}, err
	}

	if err := lockHostPoolUntil(ctx, &p.mu); err != nil {
		return unknown, fmt.Errorf("relock READY host cache: %w", err)
	}
	current, currentCheck, currentErr := cachedReadyBindingLocked(p, group, identity, backend)
	p.mu.Unlock()
	if currentErr != nil {
		return currentCheck, currentErr
	}
	if current != startup {
		return ReadyBindingCheck{Status: ReadyBindingMismatch}, fmt.Errorf("READY host cache entry changed during binding check: %w", ErrHostProcessGone)
	}
	status, err = observeProcessIncarnation(ctx, identity, os.ReadFile)
	if err != nil {
		return ReadyBindingCheck{Status: status}, err
	}
	if err := CheckRSSDeadline(ctx, ctxDeadline(ctx), time.Now); err != nil {
		return unknown, err
	}
	return ReadyBindingCheck{Status: ReadyBindingExactReadyLive, Identity: identity}, nil
}

func cachedReadyBindingLocked(
	pool *Pool,
	group string,
	identity supervisor.ProcessIdentity,
	backend Backend,
) (*hostStartup, ReadyBindingCheck, error) {
	entry := pool.groups[group]
	if entry == nil {
		return nil, ReadyBindingCheck{Status: ReadyBindingMismatch}, fmt.Errorf("sharing group has no cached READY host: %w", ErrHostProcessGone)
	}
	select {
	case <-entry.done:
	default:
		return nil, ReadyBindingCheck{Status: ReadyBindingUnknown}, fmt.Errorf("sharing group READY host startup is incomplete: %w", ErrRSSUnavailable)
	}
	if entry.err != nil || entry.identity != identity || !sameHostBackendObject(entry.backend, backend) {
		return nil, ReadyBindingCheck{Status: ReadyBindingMismatch}, fmt.Errorf("sharing group READY identity/backend does not match the captured binding: %w", ErrHostProcessGone)
	}
	matches := 0
	for _, candidate := range pool.groups {
		if !hostStartupPublished(candidate) {
			continue
		}
		if HasProcessIdentity(candidate.identity) && candidate.identity == identity {
			matches++
		}
	}
	if matches != 1 {
		return nil, ReadyBindingCheck{Status: ReadyBindingMismatch}, fmt.Errorf("RoleHost identity is not uniquely cached for one sharing group: %w", ErrHostProcessGone)
	}
	return entry, ReadyBindingCheck{Status: ReadyBindingExactReadyLive, Identity: identity}, nil
}

func validateCachedHostIdentity(ctx context.Context, pool *Pool, identity supervisor.ProcessIdentity) error {
	if pool == nil || ctx == nil {
		return fmt.Errorf("invalid cached Host identity check: %w", ErrRSSUnavailable)
	}
	if identity.Validate() != nil || identity.Role != supervisor.RoleHost || identity.ManagerBootID != pool.config.ManagerBootID {
		return fmt.Errorf("invalid or foreign RoleHost identity: %w", ErrRSSUnavailable)
	}
	if _, ok := ctx.Deadline(); !ok {
		return fmt.Errorf("cached Host identity check requires an absolute deadline: %w", ErrRSSUnavailable)
	}
	if err := lockHostPoolUntil(ctx, &pool.mu); err != nil {
		return fmt.Errorf("lock READY host cache: %w", err)
	}
	matched := findCachedHostByIdentityLocked(pool, identity)
	pool.mu.Unlock()
	if matched == nil {
		// The pool no longer holds this incarnation as its READY Host: it was
		// released or replaced.
		return fmt.Errorf("RoleHost identity is not one uniquely cached READY host: %w", ErrHostProcessGone)
	}
	if err := verifyLiveProcessIncarnation(ctx, identity); err != nil {
		return err
	}
	if err := lockHostPoolUntil(ctx, &pool.mu); err != nil {
		return fmt.Errorf("relock READY host cache: %w", err)
	}
	defer pool.mu.Unlock()
	if err := CheckRSSDeadline(ctx, ctxDeadline(ctx), time.Now); err != nil {
		return err
	}
	if findCachedHostByIdentityLocked(pool, identity) != matched {
		return fmt.Errorf("RoleHost READY cache entry changed during identity check: %w", ErrHostProcessGone)
	}
	return nil
}

func findCachedHostByIdentityLocked(pool *Pool, identity supervisor.ProcessIdentity) *hostStartup {
	var matched *hostStartup
	for _, startup := range pool.groups {
		if !hostStartupPublished(startup) {
			continue
		}
		if !HasProcessIdentity(startup.identity) || startup.identity != identity || startup.backend == nil || startup.err != nil {
			continue
		}
		if matched != nil {
			return nil
		}
		matched = startup
	}
	return matched
}

func hostStartupPublished(startup *hostStartup) bool {
	if startup == nil {
		return false
	}
	select {
	case <-startup.done:
		return true
	default:
		return false
	}
}

func supportedHostBackend(backend Backend) bool {
	if backend == nil {
		return false
	}
	typeOf := reflect.TypeOf(backend)
	value := reflect.ValueOf(backend)
	return typeOf.Kind() == reflect.Pointer && typeOf.Elem().Size() > 0 && !value.IsNil()
}

func sameHostBackendObject(left, right Backend) bool {
	if !supportedHostBackend(left) || !supportedHostBackend(right) || reflect.TypeOf(left) != reflect.TypeOf(right) {
		return false
	}
	return reflect.ValueOf(left).Pointer() == reflect.ValueOf(right).Pointer()
}

func verifyLiveProcessIncarnation(ctx context.Context, identity supervisor.ProcessIdentity) error {
	_, err := observeProcessIncarnation(ctx, identity, os.ReadFile)
	return err
}

func observeProcessIncarnation(
	ctx context.Context,
	identity supervisor.ProcessIdentity,
	readFile func(string) ([]byte, error),
) (ReadyBindingStatus, error) {
	deadline := ctxDeadline(ctx)
	if err := CheckRSSDeadline(ctx, deadline, time.Now); err != nil {
		return ReadyBindingUnknown, err
	}
	path := filepath.Join("/proc", strconv.Itoa(identity.PID), "stat")
	startTicks, err := readProcStartTicks(readFile, path)
	if err != nil {
		return ReadyBindingUnknown, err
	}
	if startTicks != identity.StartTimeTicks {
		return ReadyBindingMismatch, fmt.Errorf("PID incarnation changed during READY binding check: %w", ErrHostProcessGone)
	}
	if err := CheckRSSDeadline(ctx, deadline, time.Now); err != nil {
		return ReadyBindingUnknown, err
	}
	return ReadyBindingExactReadyLive, nil
}

func ctxDeadline(ctx context.Context) time.Time {
	deadline, _ := ctx.Deadline()
	return deadline
}

// lockHostPoolUntil acquires mu by polling until the context's absolute
// deadline. Its only failing exit is CheckRSSDeadline, so an ended context
// or a passed deadline is always reported as a late sample; the wait between
// attempts is at most 1 ms, which also bounds how late a cancel is noticed.
func lockHostPoolUntil(ctx context.Context, mu *sync.RWMutex) error {
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		return fmt.Errorf("lock requires an absolute deadline: %w", ErrRSSUnavailable)
	}
	for {
		if err := CheckRSSDeadline(ctx, deadline, time.Now); err != nil {
			return err
		}
		if mu.TryLock() {
			if err := CheckRSSDeadline(ctx, deadline, time.Now); err != nil {
				mu.Unlock()
				return err
			}
			return nil
		}
		wait := time.Millisecond
		if remaining := time.Until(deadline); remaining > 0 && remaining < wait {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		<-timer.C
	}
}

func sampleLinuxProcessRSS(ctx context.Context, identity supervisor.ProcessIdentity, procRoot string, readFile func(string) ([]byte, error), now func() time.Time) (uint64, error) {
	if ctx == nil || readFile == nil || now == nil || !filepath.IsAbs(procRoot) || identity.Validate() != nil ||
		identity.Role != supervisor.RoleHost || identity.PID <= 0 || identity.StartTimeTicks == 0 {
		return 0, fmt.Errorf("invalid RSS sample inputs: %w", ErrRSSUnavailable)
	}
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		return 0, fmt.Errorf("RSS sample requires an absolute caller deadline: %w", ErrRSSUnavailable)
	}
	check := func() error { return CheckRSSDeadline(ctx, deadline, now) }
	if err := check(); err != nil {
		return 0, err
	}
	procDir := filepath.Join(procRoot, strconv.Itoa(identity.PID))
	first, err := readProcStartTicks(readFile, filepath.Join(procDir, "stat"))
	if err != nil {
		return 0, err
	}
	if first != identity.StartTimeTicks {
		return 0, fmt.Errorf("PID start ticks changed before RSS read: %w", ErrHostProcessGone)
	}
	if err := check(); err != nil {
		return 0, err
	}
	statm, err := readFile(filepath.Join(procDir, "statm"))
	if err != nil {
		// An absent entry is no proof that the process went away: no pidfd
		// confirms it here (a hidden or unreadable /proc reads the same).
		return 0, fmt.Errorf("read process resident pages: %w: %v", ErrRSSUnavailable, err)
	}
	// Data already read is checked before the deadline, so a fault in it is
	// reported as a fault even when the deadline has also passed.
	residentBytes, err := parseProcStatmRSS(statm)
	if err != nil {
		return 0, err
	}
	if err := check(); err != nil {
		return 0, err
	}
	second, err := readProcStartTicks(readFile, filepath.Join(procDir, "stat"))
	if err != nil {
		return 0, err
	}
	if second != identity.StartTimeTicks || second != first {
		return 0, fmt.Errorf("PID exited or was reused during RSS read: %w", ErrHostProcessGone)
	}
	if err := check(); err != nil {
		return 0, err
	}
	return residentBytes, nil
}

func readProcStartTicks(readFile func(string) ([]byte, error), path string) (uint64, error) {
	data, err := readFile(path)
	if err != nil {
		// Could not tell: an absent entry no pidfd confirms is no proof of an
		// exit. A start time that differs is (the callers' mismatch).
		return 0, fmt.Errorf("read process start ticks: %w: %v", ErrRSSUnavailable, err)
	}
	closeParen := strings.LastIndexByte(string(data), ')')
	if closeParen < 0 || closeParen+1 >= len(data) {
		return 0, fmt.Errorf("malformed /proc stat record: %w", ErrRSSUnavailable)
	}
	fields := strings.Fields(string(data[closeParen+1:]))
	// After comm, fields starts with field 3 (state); starttime is field 22.
	if len(fields) <= 19 || len(fields[0]) != 1 {
		return 0, fmt.Errorf("short or malformed /proc stat record: %w", ErrRSSUnavailable)
	}
	if fields[0] == "Z" || fields[0] == "X" || fields[0] == "x" {
		return 0, fmt.Errorf("process is already a zombie or dead: %w", ErrHostProcessGone)
	}
	ticks, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil || ticks == 0 {
		return 0, fmt.Errorf("invalid /proc stat start ticks: %w", ErrRSSUnavailable)
	}
	return ticks, nil
}

func parseProcStatmRSS(data []byte) (uint64, error) {
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, fmt.Errorf("malformed /proc statm record: %w", ErrRSSUnavailable)
	}
	totalPages, totalErr := strconv.ParseUint(fields[0], 10, 64)
	residentPages, residentErr := strconv.ParseUint(fields[1], 10, 64)
	pageBytes := uint64(os.Getpagesize())
	if totalErr != nil || residentErr != nil || totalPages == 0 || residentPages == 0 || residentPages > totalPages ||
		pageBytes == 0 || residentPages > math.MaxUint64/pageBytes {
		return 0, fmt.Errorf("invalid /proc statm resident-page count: %w", ErrRSSUnavailable)
	}
	return residentPages * pageBytes, nil
}

func CheckRSSDeadline(ctx context.Context, deadline time.Time, now func() time.Time) error {
	if ctx.Err() != nil {
		return RSSLateError(ctx, "RSS sample context ended")
	}
	if !now().Before(deadline) {
		return RSSLateError(ctx, "RSS sample exceeded its absolute deadline")
	}
	return nil
}

var _ RSSSampler = (*Pool)(nil)
