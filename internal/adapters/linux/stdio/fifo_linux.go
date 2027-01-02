//go:build linux

package stdio

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

const (
	maxMessageBytes = 16 << 10
	queueCapacity   = 256
	queueBytes      = 256 << 10

	fifoWriteBudget = 50 * time.Millisecond
	// finalReserve is the end of the Finish deadline kept for the last
	// report: lines stop being written this long before it.
	finalReserve = 2 * fifoWriteBudget
	pollInterval = 10 * time.Millisecond

	// A sink ended by Finish waits up to readWait for what its FIFOs hold to
	// be read. On a busy 2-CPU node containerd took up to 0.16 s.
	readWait = time.Second

	// pipeAtomicBytes is PIPE_BUF: a non-blocking write to a FIFO of at most
	// this many bytes is taken whole or not at all.
	pipeAtomicBytes = 4096

	linuxOPath = 0x200000

	pollOut  = 0x0004
	pollErr  = 0x0008
	pollHup  = 0x0010
	pollNval = 0x0020
)

type pollFD struct {
	fd      int32
	events  int16
	revents int16
}

type fifoDestination struct {
	parentFD int
	pinnedFD int
	writerFD int // the FIFO, open for reading and writing; never read
	basename string
	device   uint64
	inode    uint64

	unavailable bool
}

type queuedEvent struct {
	destination *fifoDestination
	message     []byte
	// before is the number of the task's records lost just before this one.
	before uint64
}

type linuxSink struct {
	ctx    context.Context
	cancel context.CancelFunc

	mu             sync.Mutex
	closed         bool
	sealed         bool      // Finish was called: no new events
	drainDeadline  time.Time // every write after Finish ends by it
	queue          []*queuedEvent
	queuedBytes    int
	queueHighWater uint64
	// passed is the number of the last record accepted; carry, the records
	// lost since the last one queued, not yet set before a queued one.
	passed uint64
	carry  uint64
	// last is the number of the task's last record, once Finish knows it.
	last      uint64
	lastKnown bool
	// unreported is the records lost in delivery, reported before the next
	// line delivered or at the end; the writer goroutine's alone.
	unreported uint64
	// unwritten is the records lost that no FIFO took: set when the writer
	// ends.
	unwritten    uint64
	wake         chan struct{}
	done         chan struct{}
	stats        Counters
	rootFD       int
	destinations []*fifoDestination
	stdout       *fifoDestination
	stderr       *fifoDestination
	closeErr     error
}

var errEventWriteBudget = errors.New("stdio FIFO write attempt exceeded its budget")

type eventResult uint8

const (
	eventWritten eventResult = iota
	eventUnavailable
	eventWriteFailed
	eventCanceled
)

// invalidFIFOPath keeps the existing refusal message while carrying the cause
// for typed diagnostics.
type invalidFIFOPath struct {
	reason string
	cause  error
}

func (e invalidFIFOPath) Error() string        { return ErrInvalidPaths.Error() + ": " + e.reason }
func (e invalidFIFOPath) Is(target error) bool { return target == ErrInvalidPaths }
func (e invalidFIFOPath) Unwrap() error        { return e.cause }

func openBackend(ctx context.Context, paths Paths) (sinkBackend, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: missing lifetime context", ErrInvalidPaths)
	}
	if paths.Terminal {
		return nil, ErrTTYUnsupported
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	rootFD, err := openPrivateRoot(paths.Root)
	if err != nil {
		return nil, invalidFIFOPath{reason: "invalid configured root", cause: err}
	}
	cleanupRoot := true
	defer func() {
		if cleanupRoot {
			_ = syscall.Close(rootFD)
		}
	}()

	stdoutRel, err := pathRelativeToRoot(paths.Root, paths.Stdout)
	if err != nil {
		return nil, fmt.Errorf("%w: stdout destination", ErrInvalidPaths)
	}
	stderrRel, err := pathRelativeToRoot(paths.Root, paths.Stderr)
	if err != nil {
		return nil, fmt.Errorf("%w: stderr destination", ErrInvalidPaths)
	}

	destinations := make([]*fifoDestination, 0, 2)
	byPath := make(map[string]*fifoDestination, 2)
	openDestination := func(absolutePath, relativePath string) (*fifoDestination, error) {
		if absolutePath == "" {
			return nil, nil
		}
		if existing, ok := byPath[absolutePath]; ok {
			return existing, nil
		}
		destination, err := pinDestination(rootFD, relativePath)
		if err != nil {
			return nil, err
		}
		byPath[absolutePath] = destination
		destinations = append(destinations, destination)
		return destination, nil
	}

	stdout, err := openDestination(paths.Stdout, stdoutRel)
	if err != nil {
		closeDestinations(destinations)
		return nil, invalidFIFOPath{reason: "stdout destination is not a pinned FIFO", cause: err}
	}
	stderr, err := openDestination(paths.Stderr, stderrRel)
	if err != nil {
		closeDestinations(destinations)
		return nil, invalidFIFOPath{reason: "stderr destination is not a pinned FIFO", cause: err}
	}
	for _, destination := range destinations {
		destination.writerFD, err = openWriter(destination)
		if err != nil {
			closeDestinations(destinations)
			return nil, fmt.Errorf("%w: FIFO writer acquisition failed: %w", ErrInvalidPaths, err)
		}
	}
	if err := ctx.Err(); err != nil {
		closeDestinations(destinations)
		return nil, err
	}

	lifetimeCtx, cancel := context.WithCancel(ctx)
	sink := &linuxSink{
		ctx:          lifetimeCtx,
		cancel:       cancel,
		wake:         make(chan struct{}, 1),
		done:         make(chan struct{}),
		rootFD:       rootFD,
		destinations: destinations,
		stdout:       stdout,
		stderr:       stderr,
	}
	cleanupRoot = false
	go sink.run()
	return sink, nil
}

func openPrivateRoot(root string) (int, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return -1, ErrInvalidPaths
	}
	fd, err := syscall.Open(string(filepath.Separator), syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	components := strings.Split(strings.TrimPrefix(root, string(filepath.Separator)), string(filepath.Separator))
	for _, component := range components {
		if component == "" {
			continue
		}
		nextFD, err := syscall.Openat(fd, component, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
		if err != nil {
			_ = syscall.Close(fd)
			return -1, err
		}
		_ = syscall.Close(fd)
		fd = nextFD
	}
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		_ = syscall.Close(fd)
		return -1, err
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFDIR || stat.Uid != uint32(syscall.Geteuid()) || stat.Mode&0o777 != 0o700 {
		_ = syscall.Close(fd)
		return -1, ErrInvalidPaths
	}
	return fd, nil
}

func pathRelativeToRoot(root, output string) (string, error) {
	if output == "" {
		return "", nil
	}
	if !filepath.IsAbs(output) || filepath.Clean(output) != output {
		return "", ErrInvalidPaths
	}
	relative, err := filepath.Rel(root, output)
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return "", ErrInvalidPaths
	}
	return relative, nil
}

func pinDestination(rootFD int, relative string) (*fifoDestination, error) {
	components := strings.Split(relative, string(filepath.Separator))
	if len(components) == 0 {
		return nil, ErrInvalidPaths
	}
	for _, component := range components {
		if component == "" || component == "." || component == ".." {
			return nil, ErrInvalidPaths
		}
	}
	parentFD, err := syscall.Dup(rootFD)
	if err != nil {
		return nil, err
	}
	syscall.CloseOnExec(parentFD)
	for _, component := range components[:len(components)-1] {
		nextFD, err := syscall.Openat(parentFD, component, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
		if err != nil {
			_ = syscall.Close(parentFD)
			return nil, err
		}
		var stat syscall.Stat_t
		if err := syscall.Fstat(nextFD, &stat); err != nil || stat.Mode&syscall.S_IFMT != syscall.S_IFDIR {
			_ = syscall.Close(nextFD)
			_ = syscall.Close(parentFD)
			if err != nil {
				return nil, err
			}
			return nil, ErrInvalidPaths
		}
		_ = syscall.Close(parentFD)
		parentFD = nextFD
	}
	basename := components[len(components)-1]
	pinnedFD, err := syscall.Openat(parentFD, basename, linuxOPath|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		_ = syscall.Close(parentFD)
		return nil, err
	}
	var stat syscall.Stat_t
	if err := syscall.Fstat(pinnedFD, &stat); err != nil {
		_ = syscall.Close(pinnedFD)
		_ = syscall.Close(parentFD)
		return nil, err
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFIFO {
		_ = syscall.Close(pinnedFD)
		_ = syscall.Close(parentFD)
		return nil, ErrInvalidPaths
	}
	return &fifoDestination{
		parentFD: parentFD,
		pinnedFD: pinnedFD,
		writerFD: -1,
		basename: basename,
		device:   uint64(stat.Dev),
		inode:    stat.Ino,
	}, nil
}

// openWriter opens destination's pinned FIFO for reading and writing: Linux
// opens a FIFO that way without waiting, whether or not it has a reader. What
// it opens is the FIFO that was pinned.
func openWriter(destination *fifoDestination) (int, error) {
	if err := verifyPinnedName(destination); err != nil {
		return -1, err
	}
	fd, err := syscall.Openat(destination.parentFD, destination.basename, syscall.O_RDWR|syscall.O_NONBLOCK|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		_ = syscall.Close(fd)
		return -1, err
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFIFO || uint64(stat.Dev) != destination.device || stat.Ino != destination.inode {
		_ = syscall.Close(fd)
		return -1, ErrInvalidPaths
	}
	return fd, nil
}

// verifyPinnedName judges the name without opening it, so that a process out of
// descriptors still writes its lines.
func verifyPinnedName(destination *fifoDestination) error {
	var stat unix.Stat_t
	if err := unix.Fstatat(destination.parentFD, destination.basename, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFIFO || uint64(stat.Dev) != destination.device || stat.Ino != destination.inode {
		return ErrInvalidPaths
	}
	return nil
}

// nameGone reports whether verifyPinnedName showed that the name is no longer
// the pinned FIFO. Any other failure says nothing about the name.
func nameGone(err error) bool {
	return errors.Is(err, ErrInvalidPaths) || errors.Is(err, syscall.ENOENT)
}

// classifyNameError is the result of a line whose destination's name was not
// verified: only a gone name cuts the destination off.
func classifyNameError(err error) eventResult {
	if nameGone(err) {
		return eventUnavailable
	}
	return eventWriteFailed
}

func closeDestinations(destinations []*fifoDestination) {
	for _, destination := range destinations {
		if destination.writerFD >= 0 {
			_ = syscall.Close(destination.writerFD)
			destination.writerFD = -1
		}
		if destination.pinnedFD >= 0 {
			_ = syscall.Close(destination.pinnedFD)
			destination.pinnedFD = -1
		}
		if destination.parentFD >= 0 {
			_ = syscall.Close(destination.parentFD)
			destination.parentFD = -1
		}
	}
}

func (s *linuxSink) write(event LogEvent) error {
	if event.Level != api.LogStdout && event.Level != api.LogStderr {
		return ErrInvalidLevel
	}
	if !utf8.ValidString(event.Message) {
		return ErrInvalidUTF8
	}
	ownedMessage, truncated := encodeLine(event.Message)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.sealed || s.ctx.Err() != nil {
		return ErrClosed
	}
	// The sink is where the numbers are checked: a gap is records lost on
	// the way, reported just before this one; a number already passed is
	// not the task's next record.
	if event.Seq <= s.passed {
		s.stats.OutOfOrder++
		return ErrSequence
	}
	lost := addCount(s.carry, event.Seq-s.passed-1)
	s.passed = event.Seq
	if truncated {
		s.stats.Truncated++
	}
	destination := s.stdout
	if event.Level == api.LogStderr {
		destination = s.stderr
	}
	if destination == nil || destination.unavailable {
		s.stats.RejectedUnavailable++
		s.carry = addCount(lost, 1)
		return nil
	}
	if len(s.queue) >= queueCapacity || s.queuedBytes+len(ownedMessage) > queueBytes {
		s.stats.RejectedQueue++
		s.carry = addCount(lost, 1)
		return nil
	}
	s.queue = append(s.queue, &queuedEvent{destination: destination, message: ownedMessage, before: lost})
	s.queuedBytes += len(ownedMessage)
	s.carry = 0
	s.stats.Accepted++
	if uint64(len(s.queue)) > s.queueHighWater {
		s.queueHighWater = uint64(len(s.queue))
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
	return nil
}

// addCount adds without wrapping.
func addCount(value, count uint64) uint64 {
	if value > ^uint64(0)-count {
		return ^uint64(0)
	}
	return value + count
}

func (s *linuxSink) passedSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.passed
}

func (s *linuxSink) unwrittenCount() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unwritten
}

func (s *linuxSink) queueSnapshot() QueueSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return QueueSnapshot{Counters: s.stats, Depth: uint64(len(s.queue)), Capacity: queueCapacity, HighWater: s.queueHighWater, Closed: s.closed}
}

func (s *linuxSink) finish(deadline time.Time, last uint64, known bool) {
	s.mu.Lock()
	if s.closed || s.sealed {
		s.mu.Unlock()
		return
	}
	s.last, s.lastKnown = last, known
	// The writer checks the deadline before each write and bounds each write
	// by it, so an event still queued at the deadline is dropped as canceled
	// and a deadline already past delivers nothing.
	s.sealed = true
	s.drainDeadline = deadline
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *linuxSink) finished() <-chan struct{} { return s.done }

func (s *linuxSink) close() error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.discardQueuedLocked()
	}
	s.cancel()
	s.mu.Unlock()
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeErr
}

func (s *linuxSink) discardQueuedLocked() {
	for i, event := range s.queue {
		if event != nil {
			s.stats.DroppedCanceled++
			s.carry = addCount(s.carry, addCount(event.before, 1))
			s.queue[i] = nil
		}
	}
	s.queue = nil
	s.queuedBytes = 0
}

// run ends the sink's writer. The last steps take s.mu, so they run only after
// the loop returns: a panic in the loop, which may hold s.mu, then ends the
// process with its own stack instead of waiting on the lock.
func (s *linuxSink) run() {
	s.writeLoop()
	s.awaitRead()
	s.endDrain()
	s.cleanupFDs()
	close(s.done)
}

func (s *linuxSink) writeLoop() {
	for {
		select {
		case <-s.ctx.Done():
			s.cancelQueued()
			return
		case <-s.wake:
		}
		for {
			if s.ctx.Err() != nil {
				s.cancelQueued()
				return
			}
			event := s.dequeue()
			if event == nil {
				break
			}
			// The records lost before this line are reported just before
			// it; a line not written is lost in turn.
			lost := addCount(s.unreported, event.before)
			result, reported := s.deliver(event, lost)
			if reported {
				lost = 0
			}
			if result != eventWritten {
				lost = addCount(lost, 1)
			}
			s.unreported = lost
			s.recordResult(event, result)
		}
		if s.drained() {
			s.reportFinalDrops()
			return
		}
	}
}

// awaitRead waits, after a Finish, until the FIFOs are empty: a reader told of
// a failure may close its end without reading what is left, as containerd does
// when a Start fails. The wait ends after readWait, by the Finish deadline or
// with the sink's context, so a reader that does not read delays the end by no
// more than that; a sink ended by Close does not wait.
func (s *linuxSink) awaitRead() {
	s.mu.Lock()
	deadline := s.drainDeadline
	s.mu.Unlock()
	if limit := time.Now().Add(readWait); limit.Before(deadline) {
		deadline = limit
	}
	for wait := time.Millisecond; time.Now().Before(deadline) && s.holdsUnread(); wait = min(2*wait, pollInterval) {
		select {
		case <-s.ctx.Done():
			return
		case <-time.After(min(wait, time.Until(deadline))):
		}
	}
}

// holdsUnread reports bytes not yet read in a FIFO the sink still writes to; a
// FIFO that cannot be asked counts as holding some. Only the writer goroutine,
// which calls it, changes writerFD.
func (s *linuxSink) holdsUnread() bool {
	for _, destination := range s.destinations {
		if destination.writerFD < 0 {
			continue
		}
		var unread int32
		_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(destination.writerFD), syscall.TIOCINQ, uintptr(unsafe.Pointer(&unread)))
		if errno != 0 || unread > 0 {
			return true
		}
	}
	return false
}

// drained reports a Finish whose queue is empty. Finish wakes the writer
// after sealing, so a seal that comes after this check is seen on the next
// wake.
func (s *linuxSink) drained() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sealed && len(s.queue) == 0
}

// reportFinalDrops writes the last report: the records lost and not yet
// reported, with those after the last one passed up to the task's last one
// when Finish knows it. It goes on the first destination that takes it, each
// tried within its own write budget and by the Finish deadline, so a full FIFO
// of one stream never keeps the report from the other. What no destination
// takes is left unwritten, for the sink's owner to record.
func (s *linuxSink) reportFinalDrops() {
	s.mu.Lock()
	lost := addCount(s.unreported, s.carry)
	s.carry, s.unreported = 0, 0
	if s.lastKnown && s.last > s.passed {
		lost = addCount(lost, s.last-s.passed)
	} else if s.lastKnown && s.last < s.passed {
		s.stats.OutOfOrder++
	}
	s.lastKnown = false
	deadline := s.drainDeadline
	s.mu.Unlock()
	for _, destination := range s.destinations {
		if lost == 0 || s.ctx.Err() != nil {
			break
		}
		s.mu.Lock()
		writerFD := destination.writerFD
		available := !destination.unavailable
		s.mu.Unlock()
		if !available {
			continue
		}
		budget := deadline
		if limit := time.Now().Add(fifoWriteBudget); limit.Before(budget) {
			budget = limit
		}
		if err := verifyPinnedName(destination); err != nil {
			if nameGone(err) {
				s.cutOff(destination)
			}
			continue
		}
		if writeAllNonblocking(s.ctx, writerFD, dropMarker(lost), budget) == nil {
			lost = 0
			break
		}
	}
	s.mu.Lock()
	s.unwritten = addCount(s.unwritten, lost)
	s.mu.Unlock()
}

// dropMarker is the report of lost records in the log.
func dropMarker(lost uint64) []byte {
	return []byte(fmt.Sprintf("[runv8] dropped=%d\n", lost))
}

// endDrain marks the sink closed and releases the writer context once the
// writer goroutine ends.
func (s *linuxSink) endDrain() {
	s.mu.Lock()
	s.closed = true
	// Whatever was lost and not reported by now no FIFO took.
	lost := addCount(s.carry, s.unreported)
	if s.lastKnown && s.last > s.passed {
		lost = addCount(lost, s.last-s.passed)
	}
	s.carry, s.unreported, s.lastKnown = 0, 0, false
	s.unwritten = addCount(s.unwritten, lost)
	s.mu.Unlock()
	s.cancel()
}

func (s *linuxSink) dequeue() *queuedEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || len(s.queue) == 0 {
		return nil
	}
	event := s.queue[0]
	s.queue[0] = nil
	s.queue = s.queue[1:]
	s.queuedBytes -= len(event.message)
	if len(s.queue) == 0 {
		s.queue = s.queue[:0]
	}
	return event
}

func (s *linuxSink) cancelQueued() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.cancel()
	}
	s.discardQueuedLocked()
	s.mu.Unlock()
}

// deliver writes the line, after the report of lost records just before it
// when lost is not zero; reported says the report was written. A report and a
// line that fit one atomic write go together, so the FIFO takes both or
// neither.
func (s *linuxSink) deliver(event *queuedEvent, lost uint64) (eventResult, bool) {
	reported := lost == 0
	if err := s.ctx.Err(); err != nil {
		return eventCanceled, reported
	}
	destination := event.destination
	if destination == nil {
		return eventUnavailable, reported
	}
	s.mu.Lock()
	if destination.unavailable {
		s.mu.Unlock()
		return eventUnavailable, reported
	}
	writerFD := destination.writerFD
	sealed, drainDeadline := s.sealed, s.drainDeadline
	s.mu.Unlock()

	deadline := time.Now().Add(fifoWriteBudget)
	if ctxDeadline, ok := s.ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	// A write after Finish ends before the Finish deadline, which keeps the
	// end of it for the last report.
	if sealed {
		lineDeadline := drainDeadline.Add(-finalReserve)
		if !time.Now().Before(lineDeadline) {
			return eventCanceled, reported
		}
		if lineDeadline.Before(deadline) {
			deadline = lineDeadline
		}
	}
	content := event.message
	if !reported {
		if marker := dropMarker(lost); len(marker)+len(content) <= pipeAtomicBytes {
			content = append(marker, content...)
		} else {
			if err := verifyPinnedName(destination); err != nil {
				return classifyNameError(err), false
			}
			if err := writeAllNonblocking(s.ctx, writerFD, marker, deadline); err != nil {
				return classifyWriteError(err), false
			}
			reported = true
		}
	}
	if err := s.ctx.Err(); err != nil {
		return eventCanceled, reported
	}
	if err := verifyPinnedName(destination); err != nil {
		return classifyNameError(err), reported
	}
	if err := writeAllNonblocking(s.ctx, writerFD, content, deadline); err != nil {
		return classifyWriteError(err), reported
	}
	return eventWritten, true
}

func classifyWriteError(err error) eventResult {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return eventCanceled
	}
	return eventWriteFailed
}

func writeAllNonblocking(ctx context.Context, fd int, content []byte, deadline time.Time) error {
	written := 0
	for written < len(content) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !time.Now().Before(deadline) {
			return errEventWriteBudget
		}
		n, err := syscall.Write(fd, content[written:])
		if n > 0 {
			written += n
		}
		if written == len(content) {
			return nil
		}
		if err == syscall.EINTR {
			continue
		}
		if err == syscall.EAGAIN || err == syscall.EWOULDBLOCK {
			if err := waitWritable(ctx, fd, deadline); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return syscall.EIO
		}
	}
	return nil
}

func waitWritable(ctx context.Context, fd int, deadline time.Time) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return errEventWriteBudget
		}
		wait := pollInterval
		if remaining < wait {
			wait = remaining
		}
		millis := int64((wait + time.Millisecond - 1) / time.Millisecond)
		if millis < 1 {
			millis = 1
		}
		pollfd := pollFD{fd: int32(fd), events: pollOut | pollErr | pollHup}
		n, _, errno := syscall.Syscall(syscall.SYS_POLL, uintptr(unsafe.Pointer(&pollfd)), 1, uintptr(millis))
		runtime.KeepAlive(&pollfd)
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 {
			return errno
		}
		if n == 0 {
			continue
		}
		if pollfd.revents&pollNval != 0 {
			return syscall.EBADF
		}
		if pollfd.revents&(pollOut|pollErr|pollHup) != 0 {
			return nil
		}
	}
}

func (s *linuxSink) recordResult(event *queuedEvent, result eventResult) {
	s.mu.Lock()
	switch result {
	case eventWritten:
		s.stats.Written++
	case eventUnavailable:
		s.stats.DroppedUnavailable++
	case eventWriteFailed:
		s.stats.DroppedWrite++
	case eventCanceled:
		s.stats.DroppedCanceled++
	}
	s.mu.Unlock()
	if result == eventUnavailable {
		s.cutOff(event.destination)
	}
}

// cutOff makes destination unavailable for good: nothing more is written to
// it, report or line. It is done once its name is no longer the pinned FIFO.
func (s *linuxSink) cutOff(destination *fifoDestination) {
	s.mu.Lock()
	destination.unavailable = true
	closeFD := destination.writerFD
	destination.writerFD = -1
	s.mu.Unlock()
	if closeFD >= 0 {
		_ = syscall.Close(closeFD)
	}
}

func (s *linuxSink) cleanupFDs() {
	var firstErr error
	for _, destination := range s.destinations {
		if destination.writerFD >= 0 {
			if err := syscall.Close(destination.writerFD); err != nil && firstErr == nil {
				firstErr = err
			}
			destination.writerFD = -1
		}
		if destination.pinnedFD >= 0 {
			if err := syscall.Close(destination.pinnedFD); err != nil && firstErr == nil {
				firstErr = err
			}
			destination.pinnedFD = -1
		}
		if destination.parentFD >= 0 {
			if err := syscall.Close(destination.parentFD); err != nil && firstErr == nil {
				firstErr = err
			}
			destination.parentFD = -1
		}
	}
	if s.rootFD >= 0 {
		if err := syscall.Close(s.rootFD); err != nil && firstErr == nil {
			firstErr = err
		}
		s.rootFD = -1
	}
	s.mu.Lock()
	s.closeErr = firstErr
	s.mu.Unlock()
}
