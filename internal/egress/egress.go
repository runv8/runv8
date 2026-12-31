// Package egress is the Manager's side of a Host's network. Each Host has one
// socket to it, the road, made once: a Host that loses it has failed. On it,
// the Manager passes the listening sockets of Pods, whose requests the Host then
// accepts itself (front.go).
package egress

import (
	"encoding/binary"
	"errors"
	"net"
	"os"
	"sync"
	"syscall"
)

// Config is what the egress needs of the Manager.
type Config struct {
	// Front returns the socket the sandbox's Front of that run listens on.
	Front func(sandboxID, runID string) (FrontSocket, bool)
}

// Egress serves the roads of the Hosts.
type Egress struct {
	config Config
	fronts *fronts

	mu    sync.Mutex
	roads map[roadOpener]*road
}

// New returns an Egress.
func New(config Config) *Egress {
	return &Egress{config: config, fronts: newFronts(), roads: make(map[roadOpener]*road)}
}

// The road's messages: kind, argument, two zero bytes, the length of what
// follows and the request's number, little endian.
const (
	roadHeader = 16
	// The Host reads its road: sockets may be passed on it.
	roadReady = 'R'
)

// A write of the road has no time of its own: it waits, for the writes ahead and
// then for room, until the road is closed. A Host that reads nothing is found by
// its client's Check, and is ended; its end of the road then closes.
type road struct {
	egress *Egress
	host   roadOpener
	conn   *net.UnixConn

	// turn holds the one write under way.
	turn chan struct{}
	// down runs what gives the road up.
	down sync.Once
	// ready is that the Host has said it reads the road; under Egress.mu.
	ready bool
}

// roadLocked is the Host's road, nil when it has none. Making one never waits.
func (e *Egress) roadLocked(host roadOpener) *road {
	if r := e.roads[host]; r != nil {
		return r
	}
	file, err := host.OpenRoad()
	if err != nil || file == nil {
		return nil
	}
	conn, err := net.FileConn(file)
	_ = file.Close()
	if err != nil {
		host.RoadLost(err)
		return nil
	}
	socket, ok := conn.(*net.UnixConn)
	if !ok {
		_ = conn.Close()
		host.RoadLost(errors.New("the road is not a Unix socket"))
		return nil
	}
	r := &road{egress: e, host: host, conn: socket, turn: make(chan struct{}, 1)}
	e.roads[host] = r
	// Before e.mu is released, so ahead of every other message of the road. The
	// road is empty, so this write does not wait for room while e.mu is held.
	r.giveGrants(host)
	go e.watchBan(r)
	go r.serve()
	return r
}

func (r *road) serve() {
	e, socket := r.egress, r.conn
	defer e.endRoad(r)
	buffer := make([]byte, 4<<10)
	control := make([]byte, syscall.CmsgSpace(4*4))
	for {
		n, oobn, _, _, err := socket.ReadMsgUnix(buffer, control)
		files := received(control[:oobn])
		if err != nil || n < roadHeader {
			closeAll(files)
			return
		}
		kind := buffer[0]
		number := binary.LittleEndian.Uint64(buffer[8:])
		// Nothing here writes to the road or waits for the Host: the road is
		// read as long as the Manager runs.
		switch {
		case kind == roadReady && len(files) == 0:
			e.hostReady(r)
		case (kind == roadListening || kind == roadClosed) && len(files) == 0:
			e.frontSaid(r, kind, buffer[1], number)
		default:
			closeAll(files)
			return
		}
	}
}

// received is the descriptors of a control message.
func received(control []byte) []*os.File {
	messages, err := syscall.ParseSocketControlMessage(control)
	if err != nil {
		return nil
	}
	var files []*os.File
	for _, message := range messages {
		fds, err := syscall.ParseUnixRights(&message)
		if err != nil {
			continue
		}
		for _, fd := range fds {
			syscall.CloseOnExec(fd)
			files = append(files, os.NewFile(uintptr(fd), "passed"))
		}
	}
	return files
}

func closeAll(files []*os.File) {
	for _, file := range files {
		_ = file.Close()
	}
}

// lose gives the road up for good, once. The Host's client fails with it, which
// bans the Host's words and has the Host ended as after a failed connection; then
// the road is closed. The ban, apart from that, has the Fronts whose sockets went on
// the road accept again (watchBan). A call of lose returns once the client has failed and the
// Manager's end of the road is closed. It does not wait for the Host's process to
// end.
func (r *road) lose(cause error) {
	r.down.Do(func() {
		r.host.RoadLost(cause)
		_ = r.conn.Close()
	})
}

// write puts one message on the road.
func (r *road) write(kind, argument byte, number uint64, passed *os.File) error {
	return r.writeMessage(kind, argument, number, nil, passed)
}

// writeMessage puts one message with its body on the road.
func (r *road) writeMessage(kind, argument byte, number uint64, body []byte, passed *os.File) error {
	message := make([]byte, roadHeader, roadHeader+len(body))
	message[0], message[1] = kind, argument
	binary.LittleEndian.PutUint32(message[4:], uint32(len(body)))
	binary.LittleEndian.PutUint64(message[8:], number)
	message = append(message, body...)
	r.turn <- struct{}{}
	defer func() { <-r.turn }()
	if passed == nil {
		return r.put(message, nil)
	}
	raw, err := passed.SyscallConn()
	if err != nil {
		return err
	}
	var sent error
	if err := raw.Control(func(fd uintptr) {
		sent = r.put(message, syscall.UnixRights(int(fd)))
	}); err != nil {
		return err
	}
	return sent
}

// put sends one message once there is room for it, or fails once the road is
// closed, at either end.
func (r *road) put(message, rights []byte) error {
	raw, err := r.conn.SyscallConn()
	if err != nil {
		return err
	}
	var sent error
	if err := raw.Write(func(fd uintptr) bool {
		for {
			sent = syscall.Sendmsg(int(fd), message, rights, nil, syscall.MSG_DONTWAIT|syscall.MSG_NOSIGNAL)
			if !errors.Is(sent, syscall.EINTR) {
				return !errors.Is(sent, syscall.EAGAIN)
			}
		}
	}); err != nil {
		return err
	}
	return sent
}

// endRoad forgets a road that ended.
func (e *Egress) endRoad(r *road) {
	r.lose(errors.New("the road ended"))
	e.mu.Lock()
	delete(e.roads, r.host)
	e.mu.Unlock()
}
