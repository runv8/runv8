package taskservice

import (
	"errors"
	"io"
	"os"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// logFIFOSink is the task service log FIFO sink: the bundle's `log` FIFO, which containerd and CRI-O create
// and copy into their own log. It is separate from the console's stdio sink,
// whose permanent cut-off stays. It never waits and is never a condition of
// the task service's start:
//   - the FIFO is opened relative to the pinned bundle directory with
//     O_WRONLY|O_NONBLOCK|O_CLOEXEC|O_NOFOLLOW and must be a FIFO;
//   - no reader (ENXIO), a lost reader (EPIPE) and a full FIFO (EAGAIN) make
//     the record a write drop; a new open is tried at most once per second,
//     by path, so a reader back on the same FIFO and a FIFO replaced by a new
//     inode are both reached;
//   - no FIFO (absent, or not a FIFO): the record goes to fallback (the
//     managed task service's stderr), or is a write drop when fallback is nil (the
//     launcher's success path, whose stderr the CRI reads as its answer).
//
// Write is called by the one writer goroutine; mu orders it with Close.
type logFIFOSink struct {
	mu       sync.Mutex
	dir      *os.File
	fallback io.Writer
	now      func() time.Time
	fd       int
	absent   bool // the last open found no FIFO
	tried    bool
	lastOpen time.Time
	closed   bool
}

const logFIFOReopenInterval = time.Second

// errLogFIFOUnavailable is the write drop of a FIFO without a reader.
var errLogFIFOUnavailable = errors.New("task service log FIFO has no reader")

// newLogFIFOSink pins dir (the bundle directory) and returns the sink. It
// opens nothing yet and cannot fail the caller; a nil dir makes every record
// go to fallback.
func newLogFIFOSink(dir *os.File, fallback io.Writer) *logFIFOSink {
	return &logFIFOSink{dir: dir, fallback: fallback, now: time.Now, fd: -1}
}

// openLogFIFOSink opens the bundle directory by path; when that fails the
// sink uses fallback only.
func openLogFIFOSink(bundleDir string, fallback io.Writer) *logFIFOSink {
	dir, err := os.OpenFile(bundleDir, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		dir = nil
	}
	return newLogFIFOSink(dir, fallback)
}

func (s *logFIFOSink) openLocked() {
	s.tried, s.lastOpen = true, s.now()
	if s.dir == nil {
		s.absent = true
		return
	}
	dirFD := int(s.dir.Fd())
	fd, err := syscall.Openat(dirFD, "log", syscall.O_WRONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		s.absent = !errors.Is(err, syscall.ENXIO)
		if !s.absent {
			// A Unix socket can also return ENXIO. Confirm the entry is
			// not a FIFO before sending this record to the fallback.
			var stat unix.Stat_t
			s.absent = unix.Fstatat(dirFD, "log", &stat, unix.AT_SYMLINK_NOFOLLOW) == nil &&
				stat.Mode&unix.S_IFMT != unix.S_IFIFO
		}
		return
	}
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil || stat.Mode&syscall.S_IFMT != syscall.S_IFIFO {
		_ = syscall.Close(fd)
		s.absent = true
		return
	}
	s.fd, s.absent = fd, false
}

func (s *logFIFOSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, os.ErrClosed
	}
	if s.fd < 0 && (!s.tried || s.now().Sub(s.lastOpen) >= logFIFOReopenInterval) {
		s.openLocked()
	}
	if s.fd < 0 {
		fallback := s.absent && s.fallback != nil
		s.mu.Unlock()
		if fallback {
			// The fallback (stderr) may block; it is written without the
			// mutex, so that Close never waits for it.
			return s.fallback.Write(p)
		}
		return 0, errLogFIFOUnavailable
	}
	defer s.mu.Unlock()
	// The FIFO descriptor is non-blocking: this write never waits.
	n, err := syscall.Write(s.fd, p)
	if err != nil {
		if errors.Is(err, syscall.EPIPE) {
			// The reader is gone: reopen by path later.
			_ = syscall.Close(s.fd)
			s.fd, s.lastOpen = -1, s.now()
		}
		return 0, err
	}
	return n, nil
}

// Close closes the FIFO and the pinned directory.
func (s *logFIFOSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.fd >= 0 {
		_ = syscall.Close(s.fd)
		s.fd = -1
	}
	if s.dir != nil {
		return s.dir.Close()
	}
	return nil
}

// LaunchLogSink is the launcher's sink on its success path: the bundle's log
// FIFO with no stderr fallback, because the CRI reads the launcher's stderr
// together with its stdout as the start's answer.
type LaunchLogSink struct{ sink *logFIFOSink }

// OpenLaunchLogSink opens the launcher's sink for bundleDir.
func OpenLaunchLogSink(bundleDir string) *LaunchLogSink {
	return &LaunchLogSink{sink: openLogFIFOSink(bundleDir, nil)}
}

func (s *LaunchLogSink) Write(p []byte) (int, error) { return s.sink.Write(p) }

// Close closes the sink.
func (s *LaunchLogSink) Close() error { return s.sink.Close() }
