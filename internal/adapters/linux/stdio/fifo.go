// Package stdio sends bounded host log events to caller-owned Linux FIFOs.
package stdio

import (
	"context"
	"errors"
	"time"

	"github.com/runv8/runv8/internal/adapters/task/api"
)

var (
	ErrUnsupportedPlatform = errors.New("stdio is supported only on Linux")
	ErrTTYUnsupported      = errors.New("terminal stdio is unsupported")
	ErrInvalidPaths        = errors.New("invalid stdio paths")
	ErrInvalidLevel        = errors.New("invalid stdio log level")
	ErrInvalidUTF8         = errors.New("stdio log message is not valid UTF-8")
	ErrClosed              = errors.New("stdio sink is closed")
	// ErrSequence refuses a record whose number is not after the last one
	// the sink took: it is not written.
	ErrSequence = errors.New("stdio log record is out of sequence")
)

// Paths are the exact accepted Create stdout and stderr paths under Root.
// Root comes from trusted service configuration and may be shared by tasks.
type Paths struct {
	Root     string
	Stdout   string
	Stderr   string
	Terminal bool
}

// LogEvent is the per-sink projection of a wire Log event after the service
// has validated and routed its complete TaskKey. Message is one console call's
// text without a terminator; Write appends the LF. Seq is the record's number
// in the task's one sequence across both streams, from 1.
type LogEvent struct {
	Level   api.LogLevel
	Seq     uint64
	Message string
}

// Counters is a coherent snapshot of accepted, completed, rejected, and lost
// user events. Marker writes are not user events and are not counted here.
type Counters struct {
	Accepted            uint64
	Written             uint64
	RejectedQueue       uint64
	RejectedUnavailable uint64
	DroppedUnavailable  uint64
	DroppedWrite        uint64
	DroppedCanceled     uint64
	Truncated           uint64
	// OutOfOrder counts records refused with ErrSequence, and a last number
	// below one already taken.
	OutOfOrder uint64
}

// QueueSnapshot is copied under the sink lock; HighWater records actual queue
// admission, not external FIFO capacity or injected observation state.
type QueueSnapshot struct {
	Counters  Counters `json:"counters"`
	Depth     uint64   `json:"depth"`
	Capacity  uint64   `json:"capacity"`
	HighWater uint64   `json:"high_water"`
	Closed    bool     `json:"closed"`
}

type sinkBackend interface {
	write(LogEvent) error
	queueSnapshot() QueueSnapshot
	passedSeq() uint64
	unwrittenCount() uint64
	finish(deadline time.Time, last uint64, known bool)
	finished() <-chan struct{}
	close() error
}

// Sink binds output destinations for one immutable task generation. The
// caller must validate wire TaskKeys before routing events to this instance.
type Sink struct {
	backend sinkBackend
}

// Open opens each destination FIFO once, for reading and writing, and never
// reads it. Holding a read end of its own, the sink opens whether or not a
// reader is there, and a write never fails for the lack of one: what is
// written stays in the FIFO, and a reader that comes late, or comes back, gets
// it. Once the FIFO is full, the lines it cannot take are lost and counted.
func Open(ctx context.Context, paths Paths) (*Sink, error) {
	backend, err := openBackend(ctx, paths)
	if err != nil {
		return nil, err
	}
	return &Sink{backend: backend}, nil
}

// Write enqueues a message without waiting for FIFO I/O or queue capacity. The
// queued bytes are the message, cut to 16 KiB at a UTF-8 rune boundary when it
// is longer, followed by one LF; newlines inside the message are kept. They
// are what a reader gets if the write is delivered whole within its budget.
//
// The sink is the one place that knows what reached the FIFOs. It keeps the
// number of the last record it took: records whose numbers are skipped, or
// that it cannot queue or write, are reported in the log as one line
// "[runv8] dropped=N" just before the next line written, and at Finish up to
// the task's last record. A number not after the last one taken is refused
// with ErrSequence. So, as far as a FIFO takes them, the lines written and the
// reported counts add up to the task's last number. What a FIFO took is lost,
// without a count, if the sink ends while no reader has it open and none has
// read it.
func (s *Sink) Write(event LogEvent) error {
	if s == nil || s.backend == nil {
		return ErrClosed
	}
	return s.backend.write(event)
}

// Finish ends the sink without discarding its queue: it accepts no more
// events, delivers the queued ones in order until shortly before the
// deadline, then reports the records lost and not yet reported - with those
// after the last one taken up to last, when known - on the first destination
// that takes the report, each tried within its own short budget. It then waits
// a short time, within the deadline, for the FIFOs to be read, and closes its
// descriptors, so a reader gets what a FIFO still holds and then, once no
// other writer holds the FIFO, sees end of file. Events still queued then are
// lost and reported. Finish does not wait; Done reports the end, Unwritten
// what no FIFO took. A later Finish, or a Finish after Close, does nothing and
// keeps the first deadline.
func (s *Sink) Finish(deadline time.Time, last uint64, known bool) {
	if s == nil || s.backend == nil {
		return
	}
	s.backend.finish(deadline, last, known)
}

// Passed is the number of the last record the sink took.
func (s *Sink) Passed() uint64 {
	if s == nil || s.backend == nil {
		return 0
	}
	return s.backend.passedSeq()
}

// Unwritten is, once Done is closed, the number of the task's records lost
// that no FIFO took: no destination could take the report.
func (s *Sink) Unwritten() uint64 {
	if s == nil || s.backend == nil {
		return 0
	}
	return s.backend.unwrittenCount()
}

// Done is closed once the sink has released its descriptors, after Finish or
// Close.
func (s *Sink) Done() <-chan struct{} {
	if s == nil || s.backend == nil {
		return closedDone
	}
	return s.backend.finished()
}

var closedDone = func() chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}()

// Close cancels pending writes and releases sink-owned descriptors. It is
// idempotent and never unlinks or changes caller-owned FIFO inodes. During a
// Finish it discards the remaining queue and waits for the writer to end.
func (s *Sink) Close() error {
	if s == nil || s.backend == nil {
		return nil
	}
	return s.backend.close()
}

func (s *Sink) QueueSnapshot() QueueSnapshot {
	if s == nil || s.backend == nil {
		return QueueSnapshot{Closed: true}
	}
	return s.backend.queueSnapshot()
}
