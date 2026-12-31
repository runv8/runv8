package podfront

import (
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// Socket is a Front's listening socket. A Host accepts on a copy of it, while the Front's own
// accepting is paused.
type Socket struct {
	net.Listener
	// run is the Front's run, and end its end, which runs once for the Front however often it
	// is called. Both are set before the socket is told of.
	run string
	end func() <-chan struct{}

	mu sync.Mutex
	// changed wakes the parked Accepts and a waiting Pause; its lock is mu.
	changed *sync.Cond
	paused  bool
	// resumes counts the Resumes, for a Pause that waited to see that one came.
	resumes uint64
	closed  bool
	// failed, once set, is what every Accept returns from then on.
	failed error
	// accepting counts the Accepts that are in the listener's own Accept.
	accepting int
	// ended, once set, forbids further copies of the socket.
	ended atomic.Bool
}

func newSocket(listener net.Listener) *Socket {
	s := &Socket{Listener: listener}
	s.changed = sync.NewCond(&s.mu)
	return s
}

type deadlineListener interface{ SetDeadline(time.Time) error }

// errResumed ends a Pause that a Resume overtook.
var errResumed = errors.New("accepting was resumed")

// Accept accepts on the listener, and waits while accepting is paused. A connection it took is
// the caller's, whatever has happened to the socket meanwhile.
func (s *Socket) Accept() (net.Conn, error) {
	for {
		s.mu.Lock()
		for s.paused && !s.closed && s.failed == nil {
			s.changed.Wait()
		}
		if s.failed != nil {
			err := s.failed
			s.mu.Unlock()
			return nil, err
		}
		if s.closed {
			s.mu.Unlock()
			return nil, net.ErrClosed
		}
		s.accepting++
		s.mu.Unlock()

		conn, err := s.Listener.Accept()

		// Out of the listener, however it came out, and said so before the caller has the
		// connection.
		s.mu.Lock()
		s.accepting--
		failed := s.failed
		s.changed.Broadcast()
		s.mu.Unlock()
		if err != nil && failed != nil {
			return nil, failed
		}
		if errors.Is(err, os.ErrDeadlineExceeded) {
			// Pause's way to end an Accept under way.
			continue
		}
		return conn, err
	}
}

// Pause stops the accepting, and leaves the socket listening. It returns once no Accept is in
// the listener: every connection from then on is left for who holds a copy of the socket. It
// waits for that, so the caller holds no lock that others need. It returns an error for a
// socket that is closed or has failed, also when that comes while it waits, and when a Resume
// overtakes it. A listener whose Accept it cannot end fails the socket, as Fail does.
func (s *Socket) Pause() error {
	s.mu.Lock()
	if !s.paused && !s.closed && s.failed == nil {
		if err := s.endAcceptLocked(); err != nil {
			stuck, failed := s.failLocked(err), s.failed
			s.mu.Unlock()
			s.endFailed(stuck)
			return failed
		}
		s.paused = true
	}
	resumes := s.resumes
	for s.accepting > 0 && s.resumes == resumes && !s.closed && s.failed == nil {
		s.changed.Wait()
	}
	var err error
	switch {
	case s.failed != nil:
		err = s.failed
	case s.closed:
		err = net.ErrClosed
	case s.resumes != resumes:
		err = errResumed
	}
	s.mu.Unlock()
	return err
}

// endAcceptLocked has an Accept that is in the listener return.
func (s *Socket) endAcceptLocked() error {
	deadline, ok := s.Listener.(deadlineListener)
	if !ok {
		return errors.New("the listener takes no deadline")
	}
	return deadline.SetDeadline(time.Unix(1, 0))
}

// Resume accepts again. A socket that has failed or is closed stays so, and one that cannot
// accept again fails, as Fail does.
func (s *Socket) Resume() {
	s.mu.Lock()
	if !s.paused || s.closed || s.failed != nil {
		s.mu.Unlock()
		return
	}
	// Only a listener that takes a deadline is ever paused.
	if err := s.Listener.(deadlineListener).SetDeadline(time.Time{}); err != nil {
		stuck := s.failLocked(err)
		s.mu.Unlock()
		s.endFailed(stuck)
		return
	}
	s.paused = false
	s.resumes++
	s.changed.Broadcast()
	s.mu.Unlock()
}

// Fail ends the accepting for good: an Accept under way or parked, and every later one, returns
// err wrapped, which net/http does not retry. Only an Accept that has taken a connection by then
// still returns that. A socket that is closed or has failed already stays as it is. In every
// case the Front's end has run when Fail returns.
func (s *Socket) Fail(err error) {
	s.mu.Lock()
	stuck := s.failLocked(err)
	s.mu.Unlock()
	s.endFailed(stuck)
}

// failLocked marks the socket failed and wakes the Accepts and a Pause that wait. It reports
// whether the listener has to be closed, as nothing else ends an Accept under way: endFailed
// does that, which the caller calls once it has released mu.
func (s *Socket) failLocked(err error) (stuck bool) {
	if s.failed != nil || s.closed {
		return false
	}
	s.failed = fmt.Errorf("the Front's socket failed: %w", err)
	stuck = s.endAcceptLocked() != nil
	s.changed.Broadcast()
	return stuck
}

// endFailed runs the Front's end after a failure, and only then closes a listener that has to
// be closed: nothing of the Front closes ahead of its end. A copy of the socket stays as it is.
func (s *Socket) endFailed(stuck bool) {
	s.end()
	if stuck {
		_ = s.Listener.Close()
	}
}

// Close closes the listener and ends the waits on the socket. It waits for nothing.
func (s *Socket) Close() error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.changed.Broadcast()
	}
	s.mu.Unlock()
	return s.Listener.Close()
}

// End forbids further copies of the socket, as its Front ends.
func (s *Socket) End() { s.ended.Store(true) }

// Ended reports whether End has been called.
func (s *Socket) Ended() bool { return s.ended.Load() }

// SyscallConn is the listener's.
func (s *Socket) SyscallConn() (syscall.RawConn, error) {
	conn, ok := s.Listener.(syscall.Conn)
	if !ok {
		return nil, errors.New("the listener has no descriptor")
	}
	return conn.SyscallConn()
}

// Dup returns a new descriptor of the listening socket, unless that is closed, has failed or is
// ended. The descriptor shares the socket's non-blocking mode, which it leaves as it is.
func (s *Socket) Dup() (*os.File, error) {
	s.mu.Lock()
	file, err := s.dupLocked()
	s.mu.Unlock()
	return file, err
}

func (s *Socket) dupLocked() (*os.File, error) {
	if s.failed != nil {
		return nil, s.failed
	}
	if s.closed || s.ended.Load() {
		return nil, net.ErrClosed
	}
	raw, err := s.SyscallConn()
	if err != nil {
		return nil, err
	}
	var copied int
	var failed error
	if err := raw.Control(func(fd uintptr) {
		copied, failed = unix.FcntlInt(fd, unix.F_DUPFD_CLOEXEC, 3)
	}); err != nil {
		return nil, err
	}
	if failed != nil {
		return nil, failed
	}
	return os.NewFile(uintptr(copied), "front-socket"), nil
}
