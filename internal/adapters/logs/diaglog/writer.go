// Package diaglog is the per-process log writer of runv8's diagnostics. One
// goroutine writes the records of one bounded queue; a record is validated,
// admitted or counted as dropped, and queued without waiting. Logging is
// non-blocking with counted drops: it never waits on I/O and is never a
// condition of a product result.
package diaglog

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"os"
	"sync"
	"time"

	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/version"
)

const (
	// QueueCap is the queue bound; ReservedSlots of it are kept for WARN,
	// ERROR and group.fence_cleared.
	QueueCap      = 64
	ReservedSlots = 16
	// SummaryInterval is the least time between two diag.dropped records.
	SummaryInterval = 60 * time.Second
	summaryCheck    = 5 * time.Second
	// CloseBound is the exit flush bound.
	CloseBound = 100 * time.Millisecond
)

// Rates are the token bucket settings of one process.
type Rates struct {
	Rate, Burst                 float64 // INFO, WARN and ERROR
	ReservedRate, ReservedBurst float64 // WARN, ERROR, group reopenings and Task service summaries
	DebugRate, DebugBurst       float64
}

// ManagerRates and ChildRates are the rate limits of the log buckets. The
// Manager's general bucket allows 100/s, burst 200: an app task's lifecycle
// writes 11 INFO records, so a few lifecycles per second need well over 10/s.
var (
	ManagerRates = Rates{Rate: 100, Burst: 200, ReservedRate: 2, ReservedBurst: 10, DebugRate: 100, DebugBurst: 200}
	ChildRates   = Rates{Rate: 1, Burst: 10, ReservedRate: 2, ReservedBurst: 10, DebugRate: 100, DebugBurst: 200}
)

// Sink takes one whole record per call. A write is a success only when the
// whole line was written.
type Sink interface {
	Write([]byte) (int, error)
}

// Config configures a writer.
type Config struct {
	Component string
	Sink      Sink
	Debug     bool
	Rates     Rates
}

// Stats are the writer's cumulative counters since the process started. They
// are never reset.
type Stats struct {
	Emitted        [5]uint64 // by diag.Level
	Written        uint64
	Dropped        diag.Dropped
	QueueHighWater int
	LineMax        int
}

type bucket struct {
	tokens, rate, burst float64
	last                time.Time
}

func (b *bucket) take(now time.Time) bool {
	if b.rate <= 0 && b.burst <= 0 {
		return false
	}
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens += elapsed.Seconds() * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// Writer is one process's log writer. A nil *Writer records nothing.
type Writer struct {
	header diag.Header
	sink   Sink
	debug  bool

	queue chan diag.Record
	stop  chan struct{}
	done  chan struct{}

	mu          sync.Mutex
	general     bucket
	reserved    bucket
	debugBucket bucket
	queued      int
	closed      bool
	summary     bool
	abandoned   bool
	unreported  diag.Dropped
	stats       Stats
	lastSummary time.Time
	stopOnce    sync.Once
}

// New starts a writer: one goroutine, one queue and one ticker, created once.
// It never fails: if the random source fails, proc is derived from the PID
// and the clocks, and the first record says so (reason proc_fallback).
func New(cfg Config) *Writer {
	proc, fallback := newProc()
	w := &Writer{
		header: diag.Header{Component: cfg.Component, Build: buildID(), Proc: proc, PID: os.Getpid()},
		sink:   cfg.Sink, debug: cfg.Debug,
		queue: make(chan diag.Record, QueueCap), stop: make(chan struct{}), done: make(chan struct{}),
	}
	start := time.Now()
	w.general = bucket{tokens: cfg.Rates.Burst, rate: cfg.Rates.Rate, burst: cfg.Rates.Burst, last: start}
	w.reserved = bucket{tokens: cfg.Rates.ReservedBurst, rate: cfg.Rates.ReservedRate, burst: cfg.Rates.ReservedBurst, last: start}
	w.debugBucket = bucket{tokens: cfg.Rates.DebugBurst, rate: cfg.Rates.DebugRate, burst: cfg.Rates.DebugBurst, last: start}
	w.lastSummary = start
	go w.run()
	if fallback {
		r := diag.New(diag.LevelWarn, diag.EventDiagProcFallback)
		r.Reason, r.Scope, r.Next = "proc_fallback", diag.ScopeProcess, diag.NextNone
		w.Emit(r)
	}
	return w
}

// Debug reports whether DEBUG records are written.
func (w *Writer) Debug() bool { return w != nil && w.debug }

// Emit validates r, then admits and queues it or counts it as dropped, and
// reports whether it was queued: a caller that owes a record tries again on
// false. It never waits and takes only the writer's own mutex, so it may be
// called under a product lock.
func (w *Writer) Emit(r diag.Record) (queued bool) {
	if w == nil {
		return false
	}
	if r.Level == diag.LevelDebug && !w.debug {
		return false
	}
	r.Sanitize()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return false
	}
	now := time.Now()
	w.stats.Emitted[r.Level]++
	taskServiceSummary := r.Level == diag.LevelInfo && r.Event == diag.EventTaskServiceSummary && w.header.Component == diag.ComponentTaskService
	// A group's reopening is admitted as its closing is (a WARN), so that a
	// busy log does not keep the one and lose the other.
	urgent := r.Level >= diag.LevelWarn || r.Event == diag.EventGroupFenceClear
	limit := QueueCap - ReservedSlots
	if urgent {
		limit = QueueCap
	}
	if w.queued >= limit {
		w.drop(func(d *diag.Dropped) { d.Queue++ })
		return false
	}
	ok := false
	switch {
	case r.Event == diag.EventGroupBlocked:
		ok = w.general.take(now) // repeated, so it leaves the reserved tokens alone
	case r.Level == diag.LevelDebug:
		ok = w.debugBucket.take(now)
	case taskServiceSummary:
		ok = w.reserved.take(now)
	case urgent:
		ok = w.general.take(now) || w.reserved.take(now)
	default:
		ok = w.general.take(now)
	}
	if !ok {
		w.drop(func(d *diag.Dropped) { d.Rate++ })
		return false
	}
	r.Stamp(now)
	w.queued++
	if w.queued > w.stats.QueueHighWater {
		w.stats.QueueHighWater = w.queued
	}
	w.queue <- r // cannot block: queued < QueueCap is kept under w.mu
	return true
}

func (w *Writer) drop(count func(*diag.Dropped)) {
	count(&w.unreported)
	count(&w.stats.Dropped)
}

// Stats returns the cumulative counters.
func (w *Writer) Stats() Stats {
	if w == nil {
		return Stats{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stats
}

func (w *Writer) run() {
	defer close(w.done)
	ticker := time.NewTicker(summaryCheck)
	defer ticker.Stop()
	for {
		select {
		case r := <-w.queue:
			if w.take() {
				w.write(&r)
			}
		case <-ticker.C:
			w.checkSummary(false)
		case <-w.stop:
		drain:
			for {
				select {
				case r := <-w.queue:
					if w.take() {
						w.write(&r)
					}
				default:
					break drain
				}
			}
			w.mu.Lock()
			summary, abandoned := w.summary, w.abandoned
			w.mu.Unlock()
			if abandoned {
				return
			}
			w.checkSummary(true)
			if summary {
				w.writeSummary()
			}
			return
		}
	}
}

// take moves a record received from the queue into flight. A record that
// Close's bound already counted as a write drop (it was still queued at the
// bound) is not written; a record taken before the bound is written and its
// result counted, however long that takes.
func (w *Writer) take() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.abandoned {
		return false
	}
	if w.queued > 0 {
		w.queued--
	}
	return true
}

// write encodes r with the unreported drops of this moment, writes it with
// one call outside the mutex, and on success subtracts what it reported; on
// failure the counts stay unreported and one write drop is added.
func (w *Writer) write(r *diag.Record) bool {
	w.mu.Lock()
	snapshot := w.unreported
	w.mu.Unlock()
	line := diag.Encode(w.header, r, snapshot)
	ok := false
	if w.sink != nil {
		n, err := w.sink.Write(line)
		ok = err == nil && n == len(line)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !ok {
		w.drop(func(d *diag.Dropped) { d.Write++ })
		return false
	}
	w.unreported.Rate -= snapshot.Rate
	w.unreported.Queue -= snapshot.Queue
	w.unreported.Write -= snapshot.Write
	w.stats.Written++
	if len(line) > w.stats.LineMax {
		w.stats.LineMax = len(line)
	}
	return true
}

// checkSummary writes diag.dropped when drops are unreported, at most once
// per SummaryInterval (always at close), from the reserved bucket.
func (w *Writer) checkSummary(final bool) {
	w.mu.Lock()
	now := time.Now()
	if w.unreported.Zero() || (!final && now.Sub(w.lastSummary) < SummaryInterval) || !w.reserved.take(now) {
		w.mu.Unlock()
		return
	}
	w.lastSummary = now
	w.mu.Unlock()
	r := diag.New(diag.LevelWarn, diag.EventDiagDropped)
	r.Scope, r.Next = diag.ScopeProcess, diag.NextNone
	r.Stamp(now)
	w.write(&r)
}

func (w *Writer) writeSummary() {
	w.mu.Lock()
	stats := w.stats
	now := time.Now()
	w.mu.Unlock()
	r := diag.New(diag.LevelInfo, diag.EventDiagSummary)
	var emitted uint64
	for _, n := range stats.Emitted {
		emitted += n
	}
	r.Int(diag.FieldCount, int64(emitted)).Int(diag.FieldWritten, int64(stats.Written)).
		Int(diag.FieldDroppedRate, int64(stats.Dropped.Rate)).Int(diag.FieldDroppedQueue, int64(stats.Dropped.Queue)).
		Int(diag.FieldDroppedWrite, int64(stats.Dropped.Write)).Int(diag.FieldQueueHighWater, int64(stats.QueueHighWater)).
		Int(diag.FieldLineMax, int64(stats.LineMax))
	r.Stamp(now)
	w.write(&r)
}

// Close is the clean stop: it stops new records, drains the queue, writes a
// final diag.dropped and diag.summary, and returns within bound even when the
// sink blocks. Records still queued at the bound are counted as write drops.
func (w *Writer) Close(bound time.Duration) { w.close(bound, true) }

// Flush is Close for a process that ends on a failure: the same drain and
// bound, without diag.summary (a summary belongs to a clean stop).
func (w *Writer) Flush(bound time.Duration) { w.close(bound, false) }

func (w *Writer) close(bound time.Duration, summary bool) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.closed = true
	w.summary = summary
	w.mu.Unlock()
	w.stopOnce.Do(func() { close(w.stop) })
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case <-w.done:
	case <-timer.C:
		w.mu.Lock()
		left := uint64(w.queued)
		w.unreported.Write += left
		w.stats.Dropped.Write += left
		w.queued = 0
		w.abandoned = true
		w.mu.Unlock()
	}
}

func newProc() (string, bool) {
	var value [8]byte
	if _, err := io.ReadFull(rand.Reader, value[:]); err == nil {
		return hex.EncodeToString(value[:]), false
	}
	var seed [24]byte
	binary.LittleEndian.PutUint64(seed[0:], uint64(os.Getpid()))
	binary.LittleEndian.PutUint64(seed[8:], uint64(time.Now().UnixNano()))
	binary.LittleEndian.PutUint64(seed[16:], uint64(time.Since(processStart).Nanoseconds()))
	sum := sha256.Sum256(seed[:])
	return hex.EncodeToString(sum[:8]), true
}

var processStart = time.Now()

// buildID is the build field of every record (version.Build: the version make stamped, its
// revision and whether the tree had changes; the Host writes the same string).
func buildID() string {
	return version.Build()
}
