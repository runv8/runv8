package launchsvc

import (
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"strings"
	"time"

	"errors"
	"fmt"
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"io"
	"os"
	"strconv"
	"sync"
	"syscall"
)

const (
	// DefaultMaxLaunchConnections is the default capacity of each of a
	// launch listener's two independent limits, for unread requests and for starts.
	DefaultMaxLaunchConnections = 256
	// rpcRequestReadTimeout bounds the read of a connection's one request
	// frame, so that a peer that sends nothing, or stops part way, gives its
	// connection slot back. The launcher writes the whole request at once,
	// right after it connects, and allows 1 s for that write. Ten times that
	// leaves room for a launcher that a loaded node schedules late, since a
	// request cut off here fails the Pod's start. It does not bound how long
	// the request takes to answer.
	rpcRequestReadTimeout   = 10 * time.Second
	rpcResponseWriteTimeout = time.Second
	// acceptRetryDelay is the wait after an accept that found no free file
	// descriptor, and acceptReportInterval the least time between two lines
	// that say so.
	acceptRetryDelay     = 100 * time.Millisecond
	acceptReportInterval = time.Minute
)

// SocketIdentity records the exact manager socket pathname and bound inode.
type SocketIdentity struct {
	Path   string
	Device uint64
	Inode  uint64
}

// SocketOwner owns the socket's bind and its guarded pathname cleanup.
type SocketOwner interface {
	Listen(context.Context, string) (*net.UnixListener, SocketIdentity, error)
	CleanupOwned(context.Context, SocketIdentity) error
}

func ValidatePath(value string, directory bool) error {
	if value == "" || !filepath.IsAbs(value) || filepath.Clean(value) != value || strings.IndexByte(value, 0) >= 0 || len(value) > fsguard.MaxPathBytes {
		return api.ErrInvalidConfig
	}
	if directory {
		return nil
	}
	if filepath.Base(value) == "." || filepath.Base(value) == string(filepath.Separator) {
		return api.ErrInvalidConfig
	}
	return nil
}

func responseFrame(requestID string, result any, callErr error) ([]byte, error) {
	message := api.Message{Version: api.ProtocolVersion, Kind: api.MessageResponse, RequestID: requestID}
	if callErr != nil {
		message.Error = WireError(callErr)
	} else {
		encoded, err := json.Marshal(result)
		if err != nil {
			return nil, err
		}
		message.Result = encoded
	}
	return api.EncodeServerFrame(message)
}

const profileRefusalSuffix = " refused"

func formatProfileRefusal(err error) string {
	if field := rpcProfileRefusalField(err); field != "" {
		return bundle.ErrUnsupportedProfile.Error() + ": " + field + profileRefusalSuffix
	}
	return "unsupported synthetic OCI profile field refused"
}

// ErrorCode classifies an error using WireError's exact precedence without
// formatting or inspecting any profile-refusal field path.
func ErrorCode(err error) string {
	code, _ := ErrorCodeAndMessage(err)
	return code
}

func WireError(err error) *api.RPCError {
	code, message, reason, stage := api.ErrorDetail(err)
	if code == api.CodeInvalidArgument && message == "" {
		message = formatProfileRefusal(err)
	}
	wire := &api.RPCError{Code: code, Message: message, Reason: reason, Stage: stage}
	var required bundle.PodLimitsRequired
	if reason == api.ReasonPodLimitsRequired && errors.As(err, &required) {
		wire.PodLimits = &required
	}
	return wire
}

// ErrorCodeAndMessage classifies an error for the wire. The mapping is
// api.ErrorCodeAndMessage, shared with the in-process task service's diagnostics. An
// empty message with CodeInvalidArgument defers profile-refusal formatting
// until wire encoding.
func ErrorCodeAndMessage(err error) (string, string) {
	return api.ErrorCodeAndMessage(err)
}

func rpcProfileRefusalField(err error) string {
	field, ok := bundle.RefusedField(err)
	// Bound by the request limit; ASCII field paths below cannot expand during
	// JSON encoding and fit the larger reply limit as well.
	if !ok || field == "" || len(field) > api.RequestMaxBytes {
		return ""
	}
	for _, ch := range field {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || strings.ContainsRune("._-[]/ ", ch)) {
			return ""
		}
	}
	return field
}

type PeerIdentity struct {
	UID            uint32
	PID            int
	StartTimeTicks uint64
}

func ProcessIdentityFromProc(pid int) (uint64, uint32, error) {
	statBytes, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0, 0, err
	}
	closeParen := strings.LastIndexByte(string(statBytes), ')')
	if closeParen < 0 {
		return 0, 0, api.ErrInvalidOwner
	}
	fields := strings.Fields(string(statBytes[closeParen+1:]))
	if len(fields) <= 19 {
		return 0, 0, api.ErrInvalidOwner
	}
	start, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return 0, 0, err
	}
	status, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "status"))
	if err != nil {
		return 0, 0, err
	}
	for _, line := range strings.Split(string(status), "\n") {
		if strings.HasPrefix(line, "Uid:") {
			values := strings.Fields(strings.TrimPrefix(line, "Uid:"))
			if len(values) == 0 {
				break
			}
			uid, parseErr := strconv.ParseUint(values[0], 10, 32)
			if parseErr != nil {
				return 0, 0, parseErr
			}
			return start, uint32(uid), nil
		}
	}
	return 0, 0, api.ErrInvalidOwner
}

// Handler is what the launcher transport calls for each connection.
// Its five calls are the server's existing log points, in their existing
// order: open (track the connection, or refuse it once stopped), then for the
// one request answer, answered (the refused-registration log and the internal
// error record), encoded (the RPC done log, only when the reply encoded),
// written (the answered delete log) and close (stop, release, untrack). The
// transport calls them with no lock of its own held.
type Handler interface {
	Open(conn *Conn) (Call, bool)
}

// Call is the handler's side of one connection's request.
type Call interface {
	Answer(message api.Message) (any, error)
	Answered(message api.Message, callErr error)
	Encoded(callErr error)
	Written(message api.Message, result any, callErr, writeErr error)
	Close()
}

// Server is the launcher socket's transport: the socket's bind and
// guarded cleanup (its own or an external owner's), the accept loop with its
// caps, and per connection the peer credentials, one framed request and its
// reply. Whether the server has stopped is the handler's state: the server
// reads it through stopped with the handler's lock (gate) held, and the accept
// loop starts an admitted connection's worker under that same hold.
type Server struct {
	handler    Handler
	gate       sync.Locker
	stopped    func() bool
	Listener   *net.UnixListener
	socketInfo os.FileInfo
	// connections holds the seats of the connections whose request is not read
	// yet, starts those of the start requests being answered.
	connections chan struct{}
	starts      chan struct{}
	wg          sync.WaitGroup
	// closing is closed as the listener is: an accept loop or a start that
	// waits for a seat waits for it too.
	closing   chan struct{}
	closeOnce sync.Once
	// requestReadTimeout is rpcRequestReadTimeout, set by NewServer.
	requestReadTimeout time.Duration

	socketOwner        SocketOwner
	socketIdentity     SocketIdentity
	deferSocketCleanup bool
	cleanupMu          sync.Mutex
	cleanupDone        bool
}

// NewServer serves listener for handler. gate is the handler's lock and
// stopped reports, with gate held, whether the handler has stopped.
// maxLaunchConnections is the positive capacity of each of the two limits.
func NewServer(handler Handler, gate sync.Locker, stopped func() bool, listener *net.UnixListener, info os.FileInfo, maxLaunchConnections int) *Server {
	return &Server{
		handler:            handler,
		gate:               gate,
		stopped:            stopped,
		Listener:           listener,
		socketInfo:         info,
		connections:        make(chan struct{}, maxLaunchConnections),
		starts:             make(chan struct{}, maxLaunchConnections),
		closing:            make(chan struct{}),
		requestReadTimeout: rpcRequestReadTimeout,
	}
}

// Listen creates the private runtime and socket directories and
// binds a new socket (0600) at socketPath, or at manager.sock beneath
// runtimeDir when socketPath is empty. The returned info identifies the bound
// inode for the guarded removal at Close.
func Listen(runtimeDir, socketPath string) (*net.UnixListener, os.FileInfo, error) {
	if err := ValidatePath(runtimeDir, true); err != nil {
		return nil, nil, fmt.Errorf("runtime directory: %w", err)
	}
	if err := os.MkdirAll(runtimeDir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("create manager runtime directory: %w", err)
	}
	if err := fsguard.ValidatePrivateDirectory(runtimeDir); err != nil {
		return nil, nil, fmt.Errorf("validate manager runtime directory: %w", err)
	}
	if socketPath == "" {
		socketPath = filepath.Join(runtimeDir, "manager.sock")
	}
	if err := ValidatePath(socketPath, false); err != nil {
		return nil, nil, fmt.Errorf("manager socket path: %w", err)
	}
	if len(socketPath) >= 108 {
		return nil, nil, api.ErrInvalidConfig
	}
	parent := filepath.Dir(socketPath)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return nil, nil, fmt.Errorf("create manager socket directory: %w", err)
	}
	if err := fsguard.ValidatePrivateDirectory(parent); err != nil {
		return nil, nil, fmt.Errorf("validate manager socket directory: %w", err)
	}
	if _, err := os.Lstat(socketPath); err == nil {
		return nil, nil, fmt.Errorf("manager socket already exists: %w", api.ErrAlreadyExists)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		return nil, nil, fmt.Errorf("listen on manager socket: %w", err)
	}
	listener.SetUnlinkOnClose(false)
	if err := os.Chmod(socketPath, 0o600); err != nil {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		return nil, nil, fmt.Errorf("secure manager socket: %w", err)
	}
	info, err := os.Lstat(socketPath)
	if err != nil {
		_ = listener.Close()
		_ = os.Remove(socketPath)
		return nil, nil, err
	}
	return listener, info, nil
}

// AdoptSocketOwner selects the external owner mode: owner bound the socket
// and removes it, after the server has joined, through CleanupOwnedSocket.
func (l *Server) AdoptSocketOwner(owner SocketOwner, identity SocketIdentity) {
	l.socketOwner = owner
	l.socketIdentity = identity
	l.deferSocketCleanup = true
}

// The methods the server's stop path calls (DefersSocketCleanup,
// HasSocketOwner, RemoveBoundSocket, CloseListener, Wait) accept a nil Server
// and do nothing, so a server that never got a transport stops cleanly.

func (l *Server) DefersSocketCleanup() bool { return l != nil && l.deferSocketCleanup }

func (l *Server) HasSocketOwner() bool {
	return l != nil && l.socketOwner != nil && l.deferSocketCleanup
}

// CleanupOwnedSocket has the external owner remove the socket it bound, once.
func (l *Server) CleanupOwnedSocket(ctx context.Context) error {
	l.cleanupMu.Lock()
	defer l.cleanupMu.Unlock()
	if l.cleanupDone {
		return nil
	}
	identity := l.socketIdentity
	if identity.Path == "" || identity.Device == 0 || identity.Inode == 0 {
		return api.ErrFailedPrecondition
	}
	if err := l.socketOwner.CleanupOwned(ctx, identity); err != nil {
		return err
	}
	l.cleanupDone = true
	return nil
}

// RemoveBoundSocket removes the socket this server bound if the pathname
// still names that inode.
func (l *Server) RemoveBoundSocket() error {
	if l != nil && l.Listener != nil && l.socketInfo != nil {
		if current, err := os.Lstat(l.Listener.Addr().String()); err == nil && os.SameFile(l.socketInfo, current) {
			if err := os.Remove(l.Listener.Addr().String()); err != nil {
				return err
			}
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (l *Server) CloseListener() error {
	if l != nil && l.Listener != nil {
		l.closeOnce.Do(func() { close(l.closing) })
		if err := l.Listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			return err
		}
	}
	return nil
}

// Wait joins the connections the accept loop started.
func (l *Server) Wait() {
	if l != nil {
		l.wg.Wait()
	}
}

// Serve accepts connections until the listener is closed. While every seat for
// an unread request is taken it accepts none, and the others stay queued: a
// delete launcher closed unanswered would not ask again. A connection gives that
// seat back once its request is read; a start then waits for a start seat
// (answer). Serve does not watch ctx: the caller stops it by closing the
// listener (CloseListener). It looks at ctx only after an accept error, and then
// returns nil if ctx has ended or the handler has stopped, else the accept
// error. The handler's stopped state is also looked at for each accepted
// connection: once stopped, the connection is closed and Serve returns nil. An
// accept that fails for want of a file descriptor is no end: the connection
// stays queued and is tried again, since the Pods of the process would end with
// it.
func (l *Server) Serve(ctx context.Context) error {
	var reported time.Time
	for {
		select {
		case l.connections <- struct{}{}:
		case <-l.closing:
			return nil
		}
		conn, err := l.Listener.AcceptUnix()
		if err != nil {
			<-l.connections
			closed := l.isStopped()
			if closed || ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			if errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) {
				if reported.IsZero() || time.Since(reported) >= acceptReportInterval {
					reported = time.Now()
					fmt.Fprintf(os.Stderr, "runv8-manager: cannot accept a connection, trying again: %v\n", err)
				}
				time.Sleep(acceptRetryDelay)
				continue
			}
			return fmt.Errorf("accept manager connection: %w", err)
		}
		if !l.admit() {
			<-l.connections
			_ = conn.Close()
			return nil
		}
		go func() {
			defer l.wg.Done()
			l.serveConn(conn)
		}()
	}
}

// isStopped and admit hold the gate in a function of their own with a deferred
// unlock, so that a panic of l.stopped releases it on the way out.
func (l *Server) isStopped() bool {
	l.gate.Lock()
	defer l.gate.Unlock()
	return l.stopped()
}

// admit counts one more connection unless the server is stopped.
func (l *Server) admit() bool {
	l.gate.Lock()
	defer l.gate.Unlock()
	if l.stopped() {
		return false
	}
	l.wg.Add(1)
	return true
}

func (l *Server) serveConn(conn *net.UnixConn) {
	c, call, message, read := l.receive(conn)
	if call == nil {
		return
	}
	// Close takes the handler's locks: it runs only after a normal return, so a
	// panic of the request ends the process with the locks where it was.
	if read {
		l.answer(conn, c, call, message)
	}
	call.Close()
}

// receive opens the connection's call and reads its request. It gives back, as
// it returns, the seat the accept loop took for the connection. call is nil if
// the connection was refused, and read is false if no request could be read.
func (l *Server) receive(conn *net.UnixConn) (c *Conn, call Call, message api.Message, read bool) {
	defer func() { <-l.connections }()
	peer, err := unixPeerIdentity(conn)
	if err != nil {
		_ = conn.Close()
		return nil, nil, message, false
	}
	c = &Conn{conn: conn, Peer: peer}
	call, ok := l.handler.Open(c)
	if !ok {
		return nil, nil, message, false
	}
	message, err = l.readRequest(conn)
	return c, call, message, err == nil
}

func (l *Server) readRequest(conn *net.UnixConn) (api.Message, error) {
	if err := conn.SetReadDeadline(time.Now().Add(l.requestReadTimeout)); err != nil {
		return api.Message{}, err
	}
	body, err := api.ReadRequestFrame(conn)
	if err != nil {
		return api.Message{}, err
	}
	// Nothing reads the connection again. A connection stopped meanwhile
	// refuses this call, and its request goes on as it did before.
	_ = conn.SetReadDeadline(time.Time{})
	return api.DecodeServerMessage(body)
}

// answer answers a connection's request. A start holds a start seat through its
// reply. Once it has the seat it looks, that one time, at whether the server has
// stopped and whether the launcher's end of the connection is closed, and is not
// answered if either is so; a launcher that closes later does not stop it.
func (l *Server) answer(conn *net.UnixConn, c *Conn, call Call, message api.Message) {
	if message.Method == api.MethodBootstrapEnsureTaskService {
		select {
		case l.starts <- struct{}{}:
		case <-l.closing:
			return
		}
		defer func() { <-l.starts }()
		if l.isStopped() {
			return
		}
		if !peerConnected(conn) {
			return
		}
	}
	result, callErr := call.Answer(message)
	call.Answered(message, callErr)
	frame, encodeErr := responseFrame(message.RequestID, result, callErr)
	if encodeErr != nil {
		return
	}
	call.Encoded(callErr)
	writeErr := c.writeResponse(frame)
	call.Written(message, result, callErr, writeErr)
}

// Conn is one launcher connection: it reads one request, answers it and
// closes.
type Conn struct {
	conn *net.UnixConn
	Peer PeerIdentity

	mu     sync.Mutex
	closed bool
}

// stop marks the connection stopped, runs cancel and closes the socket.
func (c *Conn) Stop(cancel context.CancelFunc) {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	cancel()
	_ = c.conn.Close()
}

// writeResponse writes one answer unless the connection has been stopped.
func (c *Conn) writeResponse(frame []byte) error {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return net.ErrClosed
	}
	return c.writeFrame(frame)
}

func (c *Conn) writeFrame(frame []byte) error {
	if err := c.conn.SetWriteDeadline(time.Now().Add(rpcResponseWriteTimeout)); err != nil {
		return err
	}
	for written := 0; written < len(frame); {
		n, err := c.conn.Write(frame[written:])
		if n < 0 || n > len(frame)-written {
			return io.ErrShortWrite
		}
		written += n
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
