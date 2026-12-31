package hostclient

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// A Host is failed for being late only if its socket, looked at after the time
// passed, still shows no progress: time the Manager itself was held up is not
// counted against the Host.

// answerReader is what a stream's frames are read from, by its reader alone.
// The read deadline passing says only that a call may be overdue. If one is by
// then (judgedAt), the bytes the socket holds are counted, once: no more than
// those are read, and the stream fails if they are used up while a call due by
// judgedAt is still unanswered.
type answerReader struct {
	client *Client
	stream *stream
	// judgedAt is zero while no call is being judged; left is how many of the
	// bytes counted then are still to be read.
	judgedAt time.Time
	left     int
}

func (r *answerReader) Read(p []byte) (int, error) {
	for r.judgedAt.IsZero() {
		n, err := r.stream.conn.Read(p)
		if n > 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
			return n, err
		}
		now := time.Now()
		r.client.mu.Lock()
		overdue := r.stream.written.dueBy(now)
		if !overdue {
			r.client.armClockLocked(r.stream)
		}
		r.client.mu.Unlock()
		if !overdue {
			continue
		}
		queued, err := queuedBytes(r.stream.conn)
		if err != nil {
			return 0, fmt.Errorf("%w: %w", ErrCallOverdue, err)
		}
		r.judgedAt, r.left = now, queued
	}
	if r.left == 0 {
		return 0, ErrCallOverdue
	}
	n, err := receiveNow(r.stream.conn, p[:min(len(p), r.left)])
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrCallOverdue, err)
	}
	if n == 0 {
		return 0, io.EOF
	}
	r.left -= n
	return n, nil
}

// frameHandled is called between a frame that was dealt with and the next one:
// the judgement ends if no call due by judgedAt is left.
func (r *answerReader) frameHandled() {
	if r.judgedAt.IsZero() {
		return
	}
	r.client.mu.Lock()
	if !r.stream.written.dueBy(r.judgedAt) {
		r.judgedAt = time.Time{}
	}
	r.client.mu.Unlock()
}

// writeWhole writes frame on conn, a writePeriod at a time for as long as each
// puts some of it in. A period that puts none in is followed by one send that
// does not wait, and the write fails if that puts none in either. rights, when
// not nil, are control messages that go with the first send that puts any of
// the frame in, and with none after it; conn is then a *net.UnixConn. It leaves
// conn's write deadline set.
func writeWhole(conn net.Conn, frame net.Buffers, rights []byte) error {
	for {
		if err := conn.SetWriteDeadline(time.Now().Add(writePeriod)); err != nil {
			return fmt.Errorf("set write deadline: %w", err)
		}
		n, err := writeSome(conn, &frame, &rights)
		switch {
		case err == nil:
			return nil
		case !errors.Is(err, os.ErrDeadlineExceeded):
			return err
		case n > 0:
			continue
		}
		sent, err := sendNow(conn, frame, rights)
		if err != nil {
			return fmt.Errorf("no room for more of the frame: %w", err)
		}
		if sent == 0 {
			return io.ErrShortWrite
		}
		rights = nil
		if frame = unsent(frame, sent); len(frame) == 0 {
			return nil
		}
	}
}

// writeSome writes frame on conn until its write deadline, takes what it wrote
// off frame and reports how much that was. rights go with the first send, and
// are nil once that has put some of the frame in.
func writeSome(conn net.Conn, frame *net.Buffers, rights *[]byte) (int64, error) {
	var first int
	if *rights != nil {
		unixConn, ok := conn.(*net.UnixConn)
		if !ok {
			return 0, fmt.Errorf("a %T cannot pass a descriptor", conn)
		}
		// One send, which waits for room until the deadline.
		n, _, err := unixConn.WriteMsgUnix((*frame)[0], *rights, nil)
		if err == nil && n == 0 {
			err = io.ErrShortWrite
		}
		if err != nil {
			return 0, err
		}
		first, *rights = n, nil
		if *frame = unsent(*frame, n); len(*frame) == 0 {
			// WriteTo looks at the deadline even with nothing to write.
			return int64(first), nil
		}
	}
	// WriteTo takes what it wrote off frame.
	n, err := frame.WriteTo(conn)
	return int64(first) + n, err
}

// unsent is frame without its first sent bytes.
func unsent(frame net.Buffers, sent int) net.Buffers {
	for len(frame) > 0 && sent >= len(frame[0]) {
		sent -= len(frame[0])
		frame = frame[1:]
	}
	if len(frame) > 0 {
		frame[0] = frame[0][sent:]
	}
	return frame
}

// queuedBytes is how many bytes conn has received and not been read (FIONREAD).
func queuedBytes(conn net.Conn) (int, error) {
	return onSocket(conn, func(fd int) (int, error) { return unix.IoctlGetInt(fd, unix.TIOCINQ) })
}

// receiveNow reads into p what conn has received, without waiting.
func receiveNow(conn net.Conn, p []byte) (int, error) {
	return onSocket(conn, func(fd int) (int, error) {
		n, _, _, _, err := unix.Recvmsg(fd, p, nil, unix.MSG_DONTWAIT)
		return n, err
	})
}

// sendNow writes what of frame conn takes without waiting, with rights when
// not nil.
func sendNow(conn net.Conn, frame net.Buffers, rights []byte) (int, error) {
	return onSocket(conn, func(fd int) (int, error) {
		return unix.SendmsgBuffers(fd, frame, rights, nil, unix.MSG_DONTWAIT|unix.MSG_NOSIGNAL)
	})
}

// onSocket makes call on conn's descriptor, again only after EINTR. The
// connection's read and write deadlines do not apply to it.
func onSocket(conn net.Conn, call func(fd int) (int, error)) (int, error) {
	withDescriptor, ok := conn.(syscall.Conn)
	if !ok {
		return 0, errors.New("connection has no descriptor")
	}
	raw, err := withDescriptor.SyscallConn()
	if err != nil {
		return 0, err
	}
	var n int
	var callErr error
	if err := raw.Control(func(fd uintptr) {
		for {
			if n, callErr = call(int(fd)); callErr != unix.EINTR {
				return
			}
		}
	}); err != nil {
		return 0, err
	}
	return n, callErr
}
