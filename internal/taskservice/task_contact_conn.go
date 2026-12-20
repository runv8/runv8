package taskservice

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
)

// TaskService is unary ttrpc. Track complete request and response frames
// around the actual transport, rather than the earlier handler return. The
// parser retains a header and a remaining-byte count, never message bodies.
// Constants are from the pinned ttrpc v1.2.7 channel format.
const taskContactHeaderSize = 10
const taskContactMaxMessage = 4 << 20

type taskContactFrameProgress struct {
	header      [taskContactHeaderSize]byte
	headerBytes int
	remaining   uint32
	stream      uint32
	kind        byte
	observe     func(uint32, []byte, bool)
	body        [taskCallObservationBytes]byte
	bodyBytes   int
	retained    bool
}

func (p *taskContactFrameProgress) consume(data []byte, kind byte, complete func(uint32) error) error {
	for len(data) > 0 {
		if p.headerBytes < taskContactHeaderSize {
			n := copy(p.header[p.headerBytes:], data)
			p.headerBytes += n
			data = data[n:]
			if p.headerBytes < taskContactHeaderSize {
				return nil
			}
			p.remaining = binary.BigEndian.Uint32(p.header[:4])
			p.stream = binary.BigEndian.Uint32(p.header[4:8])
			p.kind = p.header[8]
			p.retained = p.observe != nil && p.remaining <= taskCallObservationBytes
			if p.remaining > taskContactMaxMessage {
				return errors.New("TaskService frame exceeds pinned ttrpc limit")
			}
		}
		n := len(data)
		if uint32(n) > p.remaining {
			n = int(p.remaining)
		}
		if p.retained {
			p.bodyBytes += copy(p.body[p.bodyBytes:], data[:n])
		}
		p.remaining -= uint32(n)
		data = data[n:]
		if p.remaining != 0 {
			return nil
		}
		if p.kind == kind && p.observe != nil {
			p.observe(p.stream, p.body[:p.bodyBytes], p.retained)
		}
		clear(p.body[:p.bodyBytes])
		p.bodyBytes = 0
		if p.kind == kind {
			if err := complete(p.stream); err != nil {
				return err
			}
		}
		p.headerBytes = 0
	}
	return nil
}

type taskServiceContactConn struct {
	net.Conn
	notify             func(string, uint32) error
	readMu, writeMu    sync.Mutex
	incoming, outgoing taskContactFrameProgress
	contactMu          sync.Mutex
	closed             bool
	localCloseStarted  atomic.Bool
	closeOnce          sync.Once
	closeErr           error
	observation        *taskCallObservation
}

func newTaskServiceContactConn(conn net.Conn, notify func(string, uint32) error) (*taskServiceContactConn, error) {
	if conn == nil || notify == nil {
		return nil, errors.New("TaskService contact requires transport and reporter")
	}
	c := &taskServiceContactConn{Conn: conn, notify: notify}
	if err := notify("connect", 0); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

// Set once before this authenticated transport is published to ttrpc.
func (c *taskServiceContactConn) observeCalls(observation *taskCallObservation) {
	c.observation = observation
	if observation != nil {
		c.incoming.observe = observation.request
		c.outgoing.observe = observation.response
	}
}

func (c *taskServiceContactConn) report(phase string, stream uint32) error {
	c.contactMu.Lock()
	defer c.contactMu.Unlock()
	if c.closed {
		// A response reaches this point only after its complete frame was
		// written. Close has already completed disconnect accounting while
		// holding this same lock; it must not turn delivered bytes into a
		// transport failure. Requests remain barred after disconnect.
		if phase == "response" {
			return nil
		}
		return net.ErrClosed
	}
	return c.notify(phase, stream)
}

func (c *taskServiceContactConn) Read(data []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	n, err := c.Conn.Read(data)
	if n > 0 {
		if contactErr := c.incoming.consume(data[:n], 1, func(stream uint32) error { return c.report("request", stream) }); contactErr != nil {
			_ = c.Close()
			return 0, errors.Join(contactErr, io.ErrUnexpectedEOF) // refuse dispatch and finish ttrpc connection
		}
	}
	// Pinned ttrpc treats EOF as normal disconnect, but logs net.ErrClosed
	// from its receive loop as an internal error. Normalize only a zero-byte
	// read interrupted by our own Close. Check before Read calls Close so an
	// unannounced raw transport failure cannot authorize its own suppression.
	if n == 0 && errors.Is(err, net.ErrClosed) && c.localCloseStarted.Load() {
		err = io.EOF
	}
	if err != nil {
		_ = c.Close()
	}
	return n, err
}

func (c *taskServiceContactConn) Write(data []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	n, err := c.Conn.Write(data)
	if n > 0 {
		if contactErr := c.outgoing.consume(data[:n], 2, func(stream uint32) error { return c.report("response", stream) }); contactErr != nil {
			_ = c.Close()
			return n, contactErr
		}
	}
	if err != nil {
		_ = c.Close()
	}
	return n, err
}

func (c *taskServiceContactConn) Close() error {
	c.closeOnce.Do(func() {
		// This flag classifies Read errors only; completion authority still
		// follows the actual transport close below.
		c.localCloseStarted.Store(true)
		// Close first: disconnect is an error completion for outstanding calls
		// only after their transport can no longer deliver a response.
		transportErr := c.Conn.Close()
		if errors.Is(transportErr, net.ErrClosed) {
			transportErr = nil
		}
		c.contactMu.Lock()
		defer c.contactMu.Unlock()
		c.closed = true
		c.closeErr = errors.Join(transportErr, c.notify("disconnect", 0))
		if c.observation != nil {
			c.observation.close()
		}
	})
	return c.closeErr
}

func (c *taskServiceContactConn) SyscallConn() (syscall.RawConn, error) {
	conn, ok := c.Conn.(syscall.Conn)
	if !ok {
		return nil, errors.New("TaskService connection has no syscall handle")
	}
	return conn.SyscallConn()
}

var _ net.Conn = (*taskServiceContactConn)(nil)
var _ syscall.Conn = (*taskServiceContactConn)(nil)
