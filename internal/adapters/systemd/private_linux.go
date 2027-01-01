package systembus

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/godbus/dbus/v5"
	"golang.org/x/sys/unix"
)

const (
	// PrivateSocket is where PID 1 listens for direct connections.
	PrivateSocket = "/run/systemd/private"

	destination = "org.freedesktop.systemd1"
	pingPath    = dbus.ObjectPath("/org/freedesktop/systemd1")

	// The barrier sends a Ping, then another after firstPing, then after twice
	// that, and so on up to maxPingInterval. A reply normally takes well under a
	// millisecond; the repeats only matter when PID 1 left the first Ping unread.
	firstPing       = 5 * time.Millisecond
	maxPingInterval = 320 * time.Millisecond
	// maxAuthLine bounds one line of the authentication exchange.
	maxAuthLine = 1024
)

var (
	// ErrWrongPeer means the socket's peer is not PID 1 running as root.
	// SO_PEERCRED reports the credentials the peer had when it called listen(),
	// not those of whoever holds the socket now, and "PID 1" means this process
	// is in the host's PID namespace (the Manager runs there).
	ErrWrongPeer = errors.New("systembus: the peer of the private socket is not systemd (pid 1, uid 0)")
	// ErrProtocol means the peer did not follow the authentication or message protocol.
	ErrProtocol = errors.New("systembus: protocol error")
	// ErrClosed means the connection was closed or poisoned by an earlier failure.
	ErrClosed = errors.New("systembus: connection is closed")
	// ErrNoDeadline means the context given to Open has no deadline.
	ErrNoDeadline = errors.New("systembus: the context has no deadline")
)

// managerInterface is the interface of systemd's manager object, and of its
// signals.
const managerInterface = destination + ".Manager"

// Conn is one authenticated connection to PID 1's private socket, bound to the
// context given to Open for its whole life: the context's deadline is the
// socket's deadline, and when the context ends every blocked read, write and
// call returns and the connection stays unusable. One call is outstanding at a
// time and a Conn is not safe for concurrent use. Close it to release the socket.
type Conn struct {
	ctx      context.Context
	raw      *net.UnixConn
	msgs     chan result
	readDone chan struct{}
	stop     func() bool   // ends the watch on ctx
	aborted  chan struct{} // closed when the watch's function has run
	pings    map[uint32]struct{}
	serial   uint32
	// While UnitJob waits, jobUnit is its unit and jobs holds the results of
	// that unit's jobs seen removed, by job. awaited is the job's path once the
	// answer has given it; if its result has not come by then, the others are
	// dropped and only its result is kept from there on. All three are zero
	// otherwise.
	jobs    map[dbus.ObjectPath]string
	jobUnit string
	awaited dbus.ObjectPath

	mu     sync.Mutex
	broken error
	closed bool
}

type result struct {
	msg *dbus.Message
	err error
}

// Open connects to PrivateSocket and returns only after the peer was checked
// to be PID 1 as root, authentication finished, and a Ping without descriptors
// was answered. ctx must have a deadline (ErrNoDeadline otherwise) and governs
// the connection until Close. On any failure the socket and the reader are
// closed and no descriptor is left.
func Open(ctx context.Context) (*Conn, error) {
	return dial(ctx, PrivateSocket, 1, 0)
}

// dial is Open for an arbitrary socket path and expected peer.
func dial(ctx context.Context, path string, wantPID int32, wantUID uint32) (_ *Conn, err error) {
	if ctx == nil {
		return nil, errors.New("systembus: nil context")
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return nil, ErrNoDeadline
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	var dialer net.Dialer
	nc, err := dialer.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, err
	}
	raw, ok := nc.(*net.UnixConn)
	if !ok {
		nc.Close()
		return nil, fmt.Errorf("%w: not a Unix connection", ErrProtocol)
	}
	c := &Conn{ctx: ctx, raw: raw, pings: map[uint32]struct{}{}, aborted: make(chan struct{})}
	_ = raw.SetDeadline(deadline)
	c.stop = context.AfterFunc(ctx, func() {
		defer close(c.aborted)
		c.poison(ctx.Err())
		_ = raw.SetDeadline(time.Unix(1, 0))
	})
	defer func() {
		if err != nil {
			c.Close()
		}
	}()
	if err = checkPeer(raw, wantPID, wantUID); err != nil {
		return nil, err
	}
	br := bufio.NewReaderSize(raw, 4096)
	if err = c.authenticate(br); err != nil {
		return nil, c.wrap(err)
	}
	c.msgs = make(chan result, 16)
	c.readDone = make(chan struct{})
	go c.read(br)
	if err = c.barrier(); err != nil {
		return nil, c.wrap(err)
	}
	return c, nil
}

func (c *Conn) poison(err error) {
	c.mu.Lock()
	if c.broken == nil {
		c.broken = err
	}
	c.mu.Unlock()
}

// wrap names the context's end as the cause when an I/O error is the socket's
// own deadline (which the context set) or follows the context's end.
func (c *Conn) wrap(err error) error {
	cerr := c.ctx.Err()
	if cerr == nil && errors.Is(err, os.ErrDeadlineExceeded) {
		cerr = context.DeadlineExceeded
	}
	if cerr != nil && !errors.Is(err, cerr) {
		return errors.Join(cerr, err)
	}
	return err
}

func checkPeer(raw *net.UnixConn, wantPID int32, wantUID uint32) error {
	sc, err := raw.SyscallConn()
	if err != nil {
		return err
	}
	var cred *unix.Ucred
	var cerr error
	if err = sc.Control(func(fd uintptr) { cred, cerr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) }); err != nil {
		return err
	}
	if cerr != nil {
		return cerr
	}
	if cred.Pid != wantPID || cred.Uid != wantUID {
		return fmt.Errorf("%w: pid %d uid %d", ErrWrongPeer, cred.Pid, cred.Uid)
	}
	return nil
}

func (c *Conn) authenticate(br *bufio.Reader) error {
	uid := hex.EncodeToString([]byte(strconv.Itoa(os.Geteuid())))
	if err := c.writeAll(append([]byte{0}, "AUTH EXTERNAL "+uid+"\r\n"...)); err != nil {
		return err
	}
	line, err := readLine(br)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(line, "OK ") && line != "OK" {
		return fmt.Errorf("%w: authentication answered %q", ErrProtocol, truncate(line))
	}
	if err = c.writeAll([]byte("NEGOTIATE_UNIX_FD\r\n")); err != nil {
		return err
	}
	if line, err = readLine(br); err != nil {
		return err
	}
	if line != "AGREE_UNIX_FD" {
		return fmt.Errorf("%w: descriptor passing answered %q", ErrProtocol, truncate(line))
	}
	return c.writeAll([]byte("BEGIN\r\n"))
}

func readLine(br *bufio.Reader) (string, error) {
	var line []byte
	for len(line) <= maxAuthLine {
		b, err := br.ReadByte()
		if err != nil {
			return "", err
		}
		line = append(line, b)
		if b == '\n' {
			return strings.TrimSuffix(strings.TrimSuffix(string(line), "\n"), "\r"), nil
		}
	}
	return "", fmt.Errorf("%w: authentication line too long", ErrProtocol)
}

func truncate(s string) string {
	if len(s) > 80 {
		return s[:80]
	}
	return s
}

func (c *Conn) writeAll(p []byte) error {
	n, err := c.raw.Write(p)
	if err != nil {
		return err
	}
	if n != len(p) {
		return fmt.Errorf("systembus: short write %d of %d", n, len(p))
	}
	return nil
}

// read decodes messages until the connection fails.
func (c *Conn) read(br *bufio.Reader) {
	defer close(c.readDone)
	defer close(c.msgs)
	for {
		msg, err := dbus.DecodeMessageWithFDs(br, nil)
		c.msgs <- result{msg, err}
		if err != nil {
			return
		}
	}
}

// barrier sends Peer.Ping, without descriptors, until one is answered.
func (c *Conn) barrier() error {
	if err := c.sendPing(); err != nil {
		return err
	}
	interval := firstPing
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case r, ok := <-c.msgs:
			if !ok {
				return c.failure(ErrClosed)
			}
			if r.err != nil {
				return c.failure(r.err)
			}
			reply, err := c.classify(r.msg, 0)
			if err != nil {
				return err
			}
			if reply == replyPing {
				return nil
			}
		case <-timer.C:
			if err := c.sendPing(); err != nil {
				return err
			}
			interval = min(2*interval, maxPingInterval)
			timer.Reset(interval)
		case <-c.ctx.Done():
			return c.ctx.Err()
		}
	}
}

func (c *Conn) sendPing() error {
	serial, err := c.send(pingPath, "org.freedesktop.DBus.Peer", "Ping", nil)
	if err != nil {
		return err
	}
	c.pings[serial] = struct{}{}
	return nil
}

type replyKind int

const (
	replyNone replyKind = iota
	replyPing
	replyCall
)

// classify says what an incoming message answers: an earlier Ping (replyPing),
// the call with serial want (replyCall), or nothing that matters (replyNone).
func (c *Conn) classify(msg *dbus.Message, want uint32) (replyKind, error) {
	switch msg.Type {
	case dbus.TypeSignal:
		c.noteJobRemoved(msg)
		return replyNone, nil
	case dbus.TypeMethodReply, dbus.TypeError:
	default:
		return replyNone, fmt.Errorf("%w: unexpected %s from the peer", ErrProtocol, msg.Type)
	}
	v, ok := msg.Headers[dbus.FieldReplySerial]
	if !ok {
		return replyNone, fmt.Errorf("%w: reply without a reply serial", ErrProtocol)
	}
	serial, ok := v.Value().(uint32)
	if !ok {
		return replyNone, fmt.Errorf("%w: malformed reply serial", ErrProtocol)
	}
	if _, isPing := c.pings[serial]; isPing {
		if msg.Type == dbus.TypeError {
			return replyNone, errorOf(msg)
		}
		if want == 0 {
			return replyPing, nil
		}
		return replyNone, nil // a late answer to an extra Ping
	}
	if want != 0 && serial == want {
		return replyCall, nil
	}
	return replyNone, fmt.Errorf("%w: reply to serial %d that was not sent", ErrProtocol, serial)
}

func errorOf(msg *dbus.Message) error {
	name := ""
	if v, ok := msg.Headers[dbus.FieldErrorName]; ok {
		name, _ = v.Value().(string)
	}
	return dbus.Error{Name: name, Body: msg.Body}
}

// send encodes one method call to PID 1 and writes it, with its descriptors,
// in a single write. It returns the serial it used.
func (c *Conn) send(path dbus.ObjectPath, iface, member string, args []interface{}) (uint32, error) {
	c.mu.Lock()
	err := c.broken
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return 0, ErrClosed
	}
	if err != nil {
		return 0, err
	}
	msg := &dbus.Message{
		Type: dbus.TypeMethodCall,
		Headers: map[dbus.HeaderField]dbus.Variant{
			dbus.FieldPath:        dbus.MakeVariant(path),
			dbus.FieldDestination: dbus.MakeVariant(destination),
			dbus.FieldInterface:   dbus.MakeVariant(iface),
			dbus.FieldMember:      dbus.MakeVariant(member),
		},
		Body: args,
	}
	if len(args) > 0 {
		msg.Headers[dbus.FieldSignature] = dbus.MakeVariant(dbus.SignatureOf(args...))
	}
	nfds, err := msg.CountFds()
	if err != nil {
		return 0, err
	}
	if nfds > 0 {
		msg.Headers[dbus.FieldUnixFDs] = dbus.MakeVariant(uint32(nfds))
	}
	var buf bytes.Buffer
	// The sender picks the byte order; the codec names it by the two standard
	// values only, so the host's own order type would not be recognised.
	fds, err := msg.EncodeToWithFDs(&buf, binary.LittleEndian)
	if err != nil {
		return 0, err
	}
	if len(fds) != nfds {
		return 0, fmt.Errorf("%w: %d descriptors encoded for %d counted", ErrProtocol, len(fds), nfds)
	}
	c.serial++
	if c.serial == 0 {
		c.serial = 1
	}
	// The codec leaves the serial to its own connection type; the fixed
	// header carries it at bytes 8..12.
	data := buf.Bytes()
	binary.LittleEndian.PutUint32(data[8:12], c.serial)
	var n int
	if nfds > 0 {
		var oobn int
		oob := unix.UnixRights(fds...)
		n, oobn, err = c.raw.WriteMsgUnix(data, oob, nil)
		if err == nil && oobn != len(oob) {
			err = fmt.Errorf("systembus: descriptors not sent")
		}
	} else {
		n, err = c.raw.Write(data)
	}
	if err == nil && n != len(data) {
		err = fmt.Errorf("systembus: short write %d of %d", n, len(data))
	}
	if err != nil {
		// A message may be half sent: nothing more can be said on this connection.
		c.poison(err)
		return 0, err
	}
	return c.serial, nil
}

// Call invokes member ("interface.Method") on path of systemd's manager and
// returns the reply body. Arguments of type dbus.UnixFD are sent as
// descriptors; the caller keeps ownership of them. The call ends by the
// context given to Open; after that, or after any I/O failure, the connection
// is unusable and must be closed.
func (c *Conn) Call(path dbus.ObjectPath, member string, args ...interface{}) ([]interface{}, error) {
	if err := c.ctx.Err(); err != nil {
		return nil, err
	}
	i := strings.LastIndexByte(member, '.')
	if i <= 0 || i == len(member)-1 {
		return nil, fmt.Errorf("systembus: invalid member %q", member)
	}
	serial, err := c.send(path, member[:i], member[i+1:], args)
	if err != nil {
		return nil, c.wrap(err)
	}
	for {
		msg, kind, err := c.next(serial)
		if err != nil {
			return nil, err
		}
		if kind != replyCall {
			continue
		}
		if msg.Type == dbus.TypeError {
			return nil, errorOf(msg)
		}
		return msg.Body, nil
	}
}

// next takes the next message and says what it answers (classify). It returns
// with the context's end, or any failure of the connection, as the error.
func (c *Conn) next(want uint32) (*dbus.Message, replyKind, error) {
	select {
	case r, ok := <-c.msgs:
		if !ok {
			return nil, replyNone, c.wrap(c.failure(ErrClosed))
		}
		if r.err != nil {
			return nil, replyNone, c.wrap(c.failure(r.err))
		}
		kind, err := c.classify(r.msg, want)
		if err != nil {
			c.poison(err)
			return nil, replyNone, err
		}
		return r.msg, kind, nil
	case <-c.ctx.Done():
		c.poison(c.ctx.Err())
		return nil, replyNone, c.ctx.Err()
	}
}

// UnitJob asks systemd for a job of the unit name, by calling member
// ("interface.Method") on path with args, and waits until the job is removed. It
// returns the job's result, "done" for one that did what it was asked. No
// Subscribe is sent: on such a private connection, PID 1 has been seen to send
// the end of a job asked for on it. The context's end ends the wait, not the
// job. name must be the unit's own name, as the signal gives it back, also
// where path names the unit in another way.
func (c *Conn) UnitJob(name string, path dbus.ObjectPath, member string, args ...interface{}) (string, error) {
	// Kept from before the call: the job can be gone before its answer is read.
	c.jobs, c.jobUnit = map[dbus.ObjectPath]string{}, name
	defer func() { c.jobs, c.jobUnit, c.awaited = nil, "", "" }()
	body, err := c.Call(path, member, args...)
	if err != nil {
		return "", err
	}
	var job dbus.ObjectPath
	if err := dbus.Store(body, &job); err != nil {
		return "", c.failure(fmt.Errorf("%w: %s answered no job: %v", ErrProtocol, member, err))
	}
	c.awaited = job
	if _, ok := c.jobs[job]; !ok {
		// What came before the answer is of other jobs of the unit.
		clear(c.jobs)
	}
	for {
		if result, ok := c.jobs[job]; ok {
			return result, nil
		}
		if _, _, err := c.next(0); err != nil {
			return "", err
		}
	}
}

// noteJobRemoved keeps the result that a JobRemoved signal (id, job, unit,
// result) gives of a job UnitJob may be waiting for.
func (c *Conn) noteJobRemoved(msg *dbus.Message) {
	if c.jobs == nil {
		return
	}
	iface, _ := msg.Headers[dbus.FieldInterface].Value().(string)
	member, _ := msg.Headers[dbus.FieldMember].Value().(string)
	if iface != managerInterface || member != "JobRemoved" || len(msg.Body) != 4 {
		return
	}
	job, isJob := msg.Body[1].(dbus.ObjectPath)
	unit, isUnit := msg.Body[2].(string)
	result, isResult := msg.Body[3].(string)
	if isJob && isUnit && unit == c.jobUnit && isResult && (c.awaited == "" || job == c.awaited) {
		c.jobs[job] = result
	}
}

func (c *Conn) failure(err error) error {
	c.poison(err)
	return err
}

// Close ends the watch on the context, closes the socket and waits for the
// reader to end. It is safe to call more than once.
func (c *Conn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()
	if !c.stop() {
		<-c.aborted
	}
	err := c.raw.Close()
	if c.readDone != nil {
		go func() {
			// Drain so the reader never blocks on a full channel.
			for range c.msgs {
			}
		}()
		<-c.readDone
	}
	return err
}
