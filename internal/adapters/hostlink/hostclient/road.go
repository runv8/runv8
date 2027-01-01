package hostclient

import (
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"syscall"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/grant"
)

// A Host and the Manager have a socket of their own, the road. The client makes
// it and passes the Host's end on the invoke connection, with a frame of its
// own, ahead of everything queued after.
const roadChannelFrame = `{"version":1,"event":"road_channel"}`

// OpenRoad makes the road of this Host and queues the Host's end for its write.
// It returns the Manager's end the first time; after that, once the client has
// ended, and once the Host is banned, nil. It never waits.
func (c *Client) OpenRoad() (*os.File, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// The failure of any stream bans the Host. The invoke stream may still take
	// writes after the control stream has failed.
	if c.closed || c.banned || c.roadOpened || c.invoke.failure() != nil {
		return nil, nil
	}
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_SEQPACKET|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("make the road: %w", err)
	}
	c.roadOpened = true
	s := c.invoke
	s.writes.push(writeRequest{road: os.NewFile(uintptr(fds[1]), "road-host")})
	select {
	case s.ready <- struct{}{}:
	default:
	}
	return os.NewFile(uintptr(fds[0]), "road"), nil
}

// RoadLost fails the client as a lost connection does: a Host whose road is gone has failed.
// The failure is the invoke stream's, which passed the road. A closed client stays as it is.
func (c *Client) RoadLost(cause error) {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if !closed {
		c.failStream(c.invoke, fmt.Errorf("%w: the road: %w", ErrConnectionLost, cause), false)
	}
}

// Grants is the table of words this Host reads, made at the first call.
func (c *Client) Grants() (*grant.Table, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.grants == nil {
		table, err := grant.New()
		if err != nil {
			return nil, err
		}
		if c.banned {
			table.Ban()
		}
		c.grants = table
	}
	return c.grants, nil
}

// Ban stops the Host from running any request of those it accepted itself, and the client
// from admitting another Invoke (ErrHostRefused), for good. Calls admitted before go on.
// A failure of either stream and Close ban the client through here.
func (c *Client) Ban() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.banned {
		return
	}
	c.banned = true
	if c.grants != nil {
		c.grants.Ban()
	}
	close(c.banSignal)
}

// Banned is closed once the client is banned. An Invoke asked for after that is refused.
func (c *Client) Banned() <-chan struct{} {
	return c.banSignal
}

// writeRoad writes the frame that carries the Host's end of the road, has the
// Host's Checks begin once it has gone, and reports whether the stream still
// takes writes.
func (c *Client) writeRoad(s *stream, road *os.File) bool {
	defer road.Close()
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(roadChannelFrame)))
	frame = append(frame, roadChannelFrame...)
	err := writeWhole(s.conn, net.Buffers{frame}, syscall.UnixRights(int(road.Fd())), c.times.CheckInterval)
	_ = s.conn.SetWriteDeadline(time.Time{})
	if err != nil {
		c.failStream(s, fmt.Errorf("%w: write failed: %v", ErrConnectionLost, err), false)
		return false
	}
	c.armCheck()
	return true
}
