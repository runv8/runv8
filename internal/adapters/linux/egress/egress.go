// Package egress is the Manager's side of a Host's network. Each Host has one
// socket to it, the road, made once: a Host that loses it has failed. On it,
// the Manager passes the listening sockets of Pods, whose requests the Host then
// accepts itself (front.go). For the fetch() of Workers modules, the Host asks
// on it for a connection, which the Manager makes in the Pod's network namespace
// and passes back; names are resolved as the Pod's /etc/hosts and
// /etc/resolv.conf say. The TLS of an https: request is the Host's, which the
// Manager gives the certificate authorities the node trusts (roots.go). The
// Host also asks on the road for the files of a module's bindings (files.go).
package egress

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"sync"
	"syscall"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
	"github.com/runv8/runv8/internal/node/usecase/access"
)

// Config is what the egress needs of the Manager.
type Config struct {
	// Task tells what the requests of a task's calls go through, to the Host
	// that runs it and no other, while its module runs: host is the one whose
	// road asks.
	Task func(host any, key hostproto.TaskKey) (TaskInfo, bool)
	// KubeletRoot is the directory the kubelet keeps the Pods' volumes under.
	KubeletRoot string
	// Bindings limits the file reads of each Host.
	Bindings BindingLimits
	// NetNS returns a new descriptor of a sandbox's Pod network namespace.
	NetNS func(sandboxID string) (*os.File, error)
	// Front returns the socket the sandbox's Front of that run listens on.
	Front func(sandboxID, runID string) (FrontSocket, bool)
	// Diag takes the egress's records; nil records nothing.
	Diag *diaglog.Writer
}

// TaskInfo is what the requests of one task's calls go through.
type TaskInfo struct {
	SandboxID, BundleDir string
	// PodUID and Volumes are the task's bindings, not to be changed: Volumes
	// has, of each name, its directory under the volumes of the Pod.
	PodUID  string
	Volumes map[string]string
}

// Egress serves the roads of the Hosts.
type Egress struct {
	config Config
	fronts *fronts

	mu    sync.Mutex
	tasks map[hostproto.TaskKey]*task
	roads map[roadOpener]*road
}

// New returns an Egress.
func New(config Config) *Egress {
	return &Egress{config: config, fronts: newFronts(), tasks: make(map[hostproto.TaskKey]*task), roads: make(map[roadOpener]*road)}
}

// task is what a task's requests share. ctx ends with the task, or with the
// road of its Host.
type task struct {
	ctx     context.Context
	cancel  context.CancelFunc
	sandbox string
	road    *road
	// podUID and volumes are those of TaskInfo.
	podUID  string
	volumes map[string]string

	namesOnce sync.Once
	names     names
	bundle    string
}

// The failures a connection can end with, as the Host names them.
const (
	failedResolve byte = 1
	failedConnect byte = 2
	failedNetwork byte = 3
	failedRequest byte = 4
	// Of a file of a binding: there is none of that name, or it could not be read.
	failedMissing byte = 5
	failedRead    byte = 6
)

// failure is an error with the kind the Host is told.
type failure struct {
	kind byte
	err  error
}

func (f *failure) Error() string { return f.err.Error() }
func (f *failure) Unwrap() error { return f.err }

func kindOf(err error) byte {
	var failed *failure
	if errors.As(err, &failed) {
		return failed.kind
	}
	return failedRequest
}

// The road's messages: kind, argument, two zero bytes, the length of what
// follows and the request's number, little endian.
const (
	roadHeader  = 16
	roadConnect = 'C'
	roadCancel  = 'X'
	roadFile    = 'F'
	roadOpened  = 'O'
	roadRefused = 'N'
	// The Host reads its road: sockets may be passed on it.
	roadReady = 'R'
	// The certificate authorities the node trusts (roots.go).
	roadRoots = 'A'

	// A sequence and three short strings make a TaskKey.
	roadTaskKeyBytes = 8 + 3*(2+hostproto.MaxIdentifierBytes)
	// The Host's fetch URL parser accepts a host name of at most 253 bytes.
	maxFetchHostBytes = 253
	// A timeout, a port, a short host name, and a TaskKey.
	connectRequestBytes = roadHeader + 4 + 2 + 2 + maxFetchHostBytes + roadTaskKeyBytes

	// FileRequestOverhead counts the header, deadline, TaskKey and the two
	// length prefixes of a file request, excluding its binding name and key.
	FileRequestOverhead = roadHeader + 8 + 2 + 2 + roadTaskKeyBytes
)

// RoadRequestBytes is the largest message a Host can send on the road,
// given the validated name and key limits of its file requests.
func RoadRequestBytes(nameBytes, keyBytes uint32) int {
	return max(connectRequestBytes, FileRequestOverhead+int(nameBytes)+int(keyBytes))
}

// A write of the road has no time of its own: it waits, for the writes ahead and
// then for room, until the road is closed. A Host that reads nothing is found by
// its client's Check, and is ended; its end of the road then closes.
type road struct {
	egress *Egress
	host   roadOpener
	conn   *net.UnixConn
	ctx    context.Context
	cancel context.CancelFunc

	// turn holds the one write under way.
	turn chan struct{}
	// down runs what gives the road up.
	down sync.Once
	// ready is that the Host has said it reads the road; under Egress.mu.
	ready bool

	mu       sync.Mutex
	connects map[uint64]context.CancelFunc

	// reads holds the files of bindings under way (files.go).
	reads chan struct{}

	// rootsTurn holds the one who gives the Host the node's certificate
	// authorities; rootsSent, its to read and write, is what the Host has.
	rootsTurn chan struct{}
	rootsSent rootsVersion
}

// Road opens the road of a Host, if it is not already, and serves it until the Host closes
// its end.
func (e *Egress) Road(host roadOpener) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.roadLocked(host)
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
	ctx, cancel := context.WithCancel(context.Background())
	r := &road{egress: e, host: host, conn: socket, ctx: ctx, cancel: cancel, turn: make(chan struct{}, 1),
		connects: make(map[uint64]context.CancelFunc), reads: make(chan struct{}, int(e.config.Bindings.ConcurrentReads)), rootsTurn: make(chan struct{}, 1)}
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
	defer r.cancel()
	buffer := make([]byte, e.config.Bindings.RoadRequestBytes)
	control := make([]byte, syscall.CmsgSpace(4*4))
	for {
		n, oobn, flags, _, err := socket.ReadMsgUnix(buffer, control)
		files := received(control[:oobn])
		// A message that was cut, or is not as long as its header says, ends the
		// road: its front may still read as another message.
		if err != nil || n < roadHeader || flags&(syscall.MSG_TRUNC|syscall.MSG_CTRUNC) != 0 ||
			binary.LittleEndian.Uint32(buffer[4:]) != uint32(n-roadHeader) {
			closeAll(files)
			return
		}
		kind := buffer[0]
		number := binary.LittleEndian.Uint64(buffer[8:])
		// Nothing here writes to the road or waits for the Host: the road is
		// read as long as the Manager runs.
		switch {
		case kind == roadConnect && len(files) == 0:
			if !r.connect(number, buffer[roadHeader:n]) {
				return
			}
		case kind == roadFile && len(files) == 0:
			if !r.file(number, buffer[roadHeader:n]) {
				return
			}
		case kind == roadCancel && len(files) == 0:
			r.mu.Lock()
			stop := r.connects[number]
			r.mu.Unlock()
			if stop != nil {
				stop()
			}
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

// send answers an attempt to connect, with a descriptor when one is given. The
// Host waits for the answer of every attempt that is alive, so none of those is
// dropped: a descriptor that did not go becomes a refusal, and a road that takes
// not even that is lost. An attempt that has ended, with attempt, gets no answer,
// and that is no failure of the road.
func (r *road) send(attempt context.Context, kind, argument byte, number uint64, passed *os.File) {
	r.sendAnswer(attempt, kind, argument, number, passed, nil)
}

// A binding read's answer uses the road as its attempt, so it can still send
// a refusal after the read or task ends.
func (r *road) sendAnswer(attempt context.Context, kind, argument byte, number uint64, passed *os.File, bindingCheck func() error) {
	err := r.writeCheckedMessage(attempt, kind, argument, number, nil, passed, bindingCheck)
	if err != nil && passed != nil {
		err = r.writeCheckedMessage(attempt, roadRefused, failedNetwork, number, nil, nil, bindingCheck)
	}
	if err != nil {
		r.lose(err)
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
	return r.writeMessage(context.Background(), kind, argument, number, nil, passed)
}

// writeMessage puts one message with its body on the road. A message that answers
// an attempt waits for its turn only while attempt lives, and is not written for
// one that has ended, which is no error.
func (r *road) writeMessage(attempt context.Context, kind, argument byte, number uint64, body []byte, passed *os.File) error {
	return r.writeCheckedMessage(attempt, kind, argument, number, body, passed, nil)
}

func (r *road) writeCheckedMessage(attempt context.Context, kind, argument byte, number uint64, body []byte, passed *os.File, bindingCheck func() error) error {
	message := make([]byte, roadHeader, roadHeader+len(body))
	message[0], message[1] = kind, argument
	binary.LittleEndian.PutUint32(message[4:], uint32(len(body)))
	binary.LittleEndian.PutUint64(message[8:], number)
	message = append(message, body...)
	select {
	case r.turn <- struct{}{}:
	case <-attempt.Done():
		return nil
	}
	defer func() { <-r.turn }()
	// The attempt may have ended as the turn came.
	if over(attempt) != nil {
		return nil
	}
	if passed == nil {
		return r.put(message, nil, bindingCheck)
	}
	raw, err := passed.SyscallConn()
	if err != nil {
		return err
	}
	var sent error
	if err := raw.Control(func(fd uintptr) {
		sent = r.put(message, syscall.UnixRights(int(fd)), bindingCheck)
	}); err != nil {
		return err
	}
	return sent
}

// put sends one message once there is room for it, or fails once the road is
// closed, at either end.
func (r *road) put(message, rights []byte, bindingCheck func() error) error {
	raw, err := r.conn.SyscallConn()
	if err != nil {
		return err
	}
	var sent error
	if err := raw.Write(func(fd uintptr) bool {
		for {
			// Run after the turn and any socket wait, including after each
			// interrupted send or a retry for a full socket. A binding
			// answer has only a header, so a refusal can replace it here.
			if bindingCheck != nil {
				if r.ctx.Err() != nil {
					sent = nil
					return true
				}
				if err := bindingCheck(); err != nil {
					message[0], message[1] = roadRefused, kindOf(err)
					rights = nil
				}
			}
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

// endRoad ends the tasks of a road that ended.
func (e *Egress) endRoad(r *road) {
	r.lose(errors.New("the road ended"))
	e.mu.Lock()
	delete(e.roads, r.host)
	var ended []*task
	for key, t := range e.tasks {
		if t.road == r {
			ended = append(ended, t)
			delete(e.tasks, key)
		}
	}
	e.mu.Unlock()
	for _, t := range ended {
		t.cancel()
	}
}

// TaskEnded closes what is left of a task's requests. It never waits.
func (e *Egress) TaskEnded(key hostproto.TaskKey) {
	e.mu.Lock()
	t := e.tasks[key]
	delete(e.tasks, key)
	e.mu.Unlock()
	if t != nil {
		t.cancel()
	}
}

// taskOf returns the state of the requests of a task that the road's Host runs,
// while its module runs.
func (r *road) taskOf(key hostproto.TaskKey) (*task, error) {
	gone := &failure{failedNetwork, errors.New("the task does not run")}
	t, ok := access.ResolveTask(
		func() (TaskInfo, bool) { return r.egress.config.Task(r.host, key) },
		func(info TaskInfo) *task {
			r.egress.mu.Lock()
			t := r.egress.tasks[key]
			if t == nil {
				ctx, cancel := context.WithCancel(r.ctx)
				t = &task{ctx: ctx, cancel: cancel, sandbox: info.SandboxID, bundle: info.BundleDir, road: r,
					podUID: info.PodUID, volumes: info.Volumes}
				r.egress.tasks[key] = t
			}
			r.egress.mu.Unlock()
			return t
		},
		func() { r.egress.TaskEnded(key) },
	)
	if !ok {
		return nil, gone
	}
	return t, nil
}

// reader reads the fields of a message.
type reader struct {
	data []byte
	bad  bool
}

func (r *reader) take(n int) []byte {
	if n < 0 || n > len(r.data) {
		r.bad = true
		r.data = nil
		return nil
	}
	taken := r.data[:n]
	r.data = r.data[n:]
	return taken
}

func (r *reader) u16() uint16 {
	if b := r.take(2); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}

func (r *reader) u32() uint32 {
	if b := r.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func (r *reader) u64() uint64 {
	if b := r.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

func (r *reader) short() string { return string(r.take(int(r.u16()))) }

func (r *reader) key() hostproto.TaskKey {
	var key hostproto.TaskKey
	key.Generation.CreateSequence = r.u64()
	key.TaskID = r.short()
	key.Generation.BootID = r.short()
	key.Generation.OwnerSession = r.short()
	return key
}
