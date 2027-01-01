package manager

import (
	"context"
	"errors"
	"fmt"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/runv8/runv8/internal/adapters/bootstrap/launchsvc"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

type IPCServer struct {
	manager *Manager

	nextConnID atomic.Uint64

	// launch is the launcher socket's transport; the server is its handler.
	launch *launchsvc.Server

	// mu guards ownerConns and bootstrap. It is held while Manager.mu is
	// waited for.
	mu         sync.Mutex
	ownerConns map[string]ownerEndpoint
	bootstrap  map[string]*taskServiceBootstrapState
	wg         sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc

	// stopMu guards what Stop and WaitStopped use: closed, serveStarted,
	// activeConns, stopDone, serveDone and joined. It may be taken with any
	// other lock of the server or the Manager held. While it is held, none of
	// those is taken but the two gates that BeginClose closes, so Stop and
	// WaitStopped return while mu or Manager.mu is held.
	stopMu       sync.Mutex
	closed       bool
	serveStarted bool
	activeConns  map[ipcEndpoint]struct{}

	stopOnce        sync.Once
	stopDone        chan struct{}
	stopErr         error
	legacyCloseOnce sync.Once
	legacyCloseErr  error
	serveDone       chan struct{}
	joined          chan struct{}
	// hostEventLifetime is set once, when the server is attached; its pumps end
	// with ctx and are joined with wg (bindHostEventLifetime).
	hostEventLifetime *hostpool.EventPumps
}

// IPCServerOptions configures launcher admission and socket ownership.
type IPCServerOptions struct {
	// An external SocketOwner and DeferSocketCleanup must be set together.
	SocketOwner        launchsvc.SocketOwner
	DeferSocketCleanup bool
	// MaxLaunchConnections sets each launch listener's two independent limits.
	// Zero selects the default.
	MaxLaunchConnections int
}

type taskServiceBootstrapState struct {
	mu        sync.Mutex
	sandboxID string
	pod       *podcgroup.Target
	group     string
	byImage   bool
	dedicated bool
	limits    bundle.PodLimits
	netns     *os.File
	netnsID   podNamespaceIdentity
	// logLevel is the level the managed task service was started with ("" for
	// INFO, "debug").
	logLevel           string
	identity           rolerun.Identity
	registered         bool
	registeredIdentity rolerun.Identity
	ownerSession       string
	ownerLease         *rpcLease
	published          bool
	record             TaskServiceSocketRecord
	done               chan struct{}
	bodyDone           chan struct{}
	bodyCancel         context.CancelFunc
	doneOnce           sync.Once
	uncertain          error
}

func (state *taskServiceBootstrapState) closeNamespace() {
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.netns != nil {
		_ = state.netns.Close()
		state.netns = nil
	}
}

func (s *IPCServer) closeBootstrapNamespaces() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, state := range s.bootstrap {
		state.closeNamespace()
	}
}

// rpcConn is the server's side of one launcher connection: the call of its
// one request (Call).
type rpcConn struct {
	server *IPCServer
	conn   *launchsvc.Conn
	ctx    context.Context
	cancel context.CancelFunc
	peer   launchsvc.PeerIdentity
	// id numbers the server's connections; it names a request in the
	// diagnostics.
	id             uint64
	acceptedDelete *deleteCall // owned by the call, released after the connection is stopped
	// requestCtx and started are set by answer for the call's later steps.
	requestCtx context.Context
	started    time.Time

	mu        sync.Mutex
	serveDone chan struct{}
	sandbox   string
}

type rpcLease struct {
	done chan struct{}
	one  sync.Once
}

func newRPCLease() *rpcLease              { return &rpcLease{done: make(chan struct{})} }
func (l *rpcLease) Done() <-chan struct{} { return l.done }
func (l *rpcLease) close()                { l.one.Do(func() { close(l.done) }) }

func NewIPCServer(manager *Manager) (*IPCServer, error) {
	if manager == nil {
		return nil, ErrInvalidConfig
	}
	return newIPCServer(manager, launchsvc.DefaultMaxLaunchConnections)
}

func newIPCServer(manager *Manager, maxLaunchConnections int) (*IPCServer, error) {
	runtimeDir := manager.cfg.RuntimeDir
	if runtimeDir == "" {
		runtimeDir = "/run/runv8"
	}
	listener, info, err := launchsvc.Listen(runtimeDir, manager.cfg.ManagerSocket)
	if err != nil {
		return nil, err
	}
	server := newIPCServerTransport(manager, listener, info, maxLaunchConnections)
	if err := manager.attachRetirementIPC(server); err != nil {
		_ = server.Close()
		return nil, err
	}
	server.bindHostEventLifetime()
	return server, nil
}

// NewIPCServerWithOptions creates a server using the exact supplied startup context
// when an external socket owner is configured. Without an owner it uses
// NewIPCServer's bind and cleanup behavior.
func NewIPCServerWithOptions(ctx context.Context, manager *Manager, options IPCServerOptions) (*IPCServer, error) {
	if ctx == nil || manager == nil {
		return nil, ErrInvalidConfig
	}
	if (options.SocketOwner != nil) != options.DeferSocketCleanup || options.MaxLaunchConnections < 0 {
		return nil, ErrInvalidConfig
	}
	limit := options.MaxLaunchConnections
	if limit == 0 {
		limit = launchsvc.DefaultMaxLaunchConnections
	}
	if options.SocketOwner == nil {
		return newIPCServer(manager, limit)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	runtimeDir := manager.cfg.RuntimeDir
	if runtimeDir == "" {
		runtimeDir = "/run/runv8"
	}
	socketPath := manager.cfg.ManagerSocket
	if socketPath == "" {
		socketPath = filepath.Join(runtimeDir, "manager.sock")
	}
	if err := launchsvc.ValidatePath(socketPath, false); err != nil {
		return nil, fmt.Errorf("manager socket path: %w", err)
	}
	if len(socketPath) >= 108 {
		return nil, ErrInvalidConfig
	}
	listener, identity, listenErr := options.SocketOwner.Listen(ctx, socketPath)
	server := newIPCServerTransport(manager, listener, nil, limit)
	server.launch.AdoptSocketOwner(options.SocketOwner, identity)
	if listener != nil {
		listener.SetUnlinkOnClose(false)
	}
	if identity.Path != socketPath || identity.Device == 0 || identity.Inode == 0 {
		listenErr = errors.Join(listenErr, fmt.Errorf("socket owner returned an invalid identity: %w", ErrInvalidConfig))
	}
	if listenErr != nil {
		if err := server.Stop(); err != nil {
			listenErr = errors.Join(listenErr, err)
		}
		return server, fmt.Errorf("listen on manager socket: %w", listenErr)
	}
	if listener == nil {
		_ = server.Stop()
		return server, fmt.Errorf("socket owner returned no listener: %w", ErrInvalidConfig)
	}
	if err := ctx.Err(); err != nil {
		_ = server.Stop()
		return server, err
	}
	if err := manager.attachRetirementIPC(server); err != nil {
		_ = server.Stop()
		return server, err
	}
	server.bindHostEventLifetime()
	return server, nil
}

func newIPCServerTransport(manager *Manager, listener *net.UnixListener, info os.FileInfo, maxLaunchConnections int) *IPCServer {
	ctx, cancel := context.WithCancel(context.Background())
	server := &IPCServer{
		manager:    manager,
		ownerConns: make(map[string]ownerEndpoint), activeConns: make(map[ipcEndpoint]struct{}), bootstrap: make(map[string]*taskServiceBootstrapState),
		ctx: ctx, cancel: cancel,
	}
	server.launch = launchsvc.NewServer(server, &server.stopMu, server.stoppedLocked, listener, info, maxLaunchConnections)
	return server
}

// ServeWithReady runs ready exactly once after setup and immediately before
// the first AcceptUnix. A callback error closes the listener before it accepts
// any connection.
func (s *IPCServer) ServeWithReady(ctx context.Context, ready func() error) error {
	if s == nil || s.launch == nil || s.launch.Listener == nil || ctx == nil {
		return ErrInvalidConfig
	}
	s.stopMu.Lock()
	if s.closed || s.serveStarted {
		s.stopMu.Unlock()
		return ErrFailedPrecondition
	}
	s.serveStarted = true
	s.serveDone = make(chan struct{})
	serveDone := s.serveDone
	s.stopMu.Unlock()
	stop := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = s.Close()
		case <-s.ctx.Done():
		case <-stop:
		}
	}()
	// Close takes the server's locks and waits for its connections: it runs only
	// after serve returns, so a panic in the accept loop, which may hold
	// stopMu, ends the process with its own stack instead of waiting on it.
	err := s.serve(ctx, ready)
	close(stop)
	_ = s.Close()
	close(serveDone)
	return err
}

func (s *IPCServer) serve(ctx context.Context, ready func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ready != nil {
		if err := ready(); err != nil {
			return errors.Join(err, s.Close())
		}
	}
	return s.launch.Serve(ctx)
}

func (s *IPCServer) Close() error {
	if s == nil {
		return nil
	}
	if s.launch.DefersSocketCleanup() {
		return s.Stop()
	}
	s.legacyCloseOnce.Do(func() {
		closeErr := s.Stop()
		s.wg.Wait()
		s.launch.Wait()
		s.closeBootstrapNamespaces()
		if s.hostEventLifetime != nil {
			s.hostEventLifetime.Wait()
		}
		if err := s.launch.RemoveBoundSocket(); err != nil {
			closeErr = errors.Join(closeErr, err)
		}
		s.legacyCloseErr = closeErr
	})
	return s.legacyCloseErr
}

// Stop initiates transport shutdown. It does not join workers or remove an
// externally owned socket pathname, and it does not wait for a request that
// holds s.mu or waits for Manager.mu: WaitStopped joins those.
func (s *IPCServer) Stop() error {
	if s == nil {
		return nil
	}
	s.stopMu.Lock()
	if s.stopDone == nil {
		s.stopDone = make(chan struct{})
	}
	stopDone := s.stopDone
	s.stopMu.Unlock()
	s.stopOnce.Do(func() {
		defer close(stopDone)
		s.stopMu.Lock()
		s.closed = true
		if s.serveStarted {
			// A serving server's stop is the Manager stopping itself. Its
			// lifetime ends before any connection, bootstrap or lease does:
			// from then on no lease's end is an owner loss, no end is asked
			// and the list writes nothing. It ends under s.stopMu, so nothing
			// that reads s.closed can stop a connection before it has ended.
			// A server that never served (a failed start) leaves the Manager
			// to its owner's cleanup.
			s.manager.BeginClose()
		}
		// Recorded once that is done: a request sent after the record is admitted by no Host
		// and by no FrontInvoke.
		r := diag.New(diag.LevelInfo, diag.EventManagerStopBegin)
		r.Op, r.Result = "stop", diag.ResultOK
		s.manager.emit(nil, r)
		if s.cancel != nil {
			s.cancel()
		}
		connections := make([]ipcEndpoint, 0, len(s.activeConns))
		for conn := range s.activeConns {
			connections = append(connections, conn)
		}
		s.stopMu.Unlock()
		if err := s.launch.CloseListener(); err != nil {
			s.stopErr = err
		}
		for _, conn := range connections {
			conn.stop()
		}
	})
	return s.stopErr
}

// WaitStopped waits for the Serve loop and all tracked RPC workers to join.
func (s *IPCServer) WaitStopped(ctx context.Context) error {
	if s == nil || ctx == nil {
		return ErrInvalidConfig
	}
	s.stopMu.Lock()
	if !s.closed {
		s.stopMu.Unlock()
		return ErrFailedPrecondition
	}
	stopDone := s.stopDone
	if stopDone == nil {
		s.stopMu.Unlock()
		return ErrFailedPrecondition
	}
	if s.joined == nil {
		pumps := s.hostEventLifetime
		s.joined = make(chan struct{})
		joined := s.joined
		serveDone := s.serveDone
		go func() {
			<-stopDone
			if serveDone != nil {
				<-serveDone
			}
			s.wg.Wait()
			s.launch.Wait()
			s.closeBootstrapNamespaces()
			if pumps != nil {
				pumps.Wait()
			}
			close(joined)
		}()
	}
	joined := s.joined
	s.stopMu.Unlock()
	select {
	case <-joined:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CleanupOwnedSocket delegates guarded cleanup only after WaitStopped joins.
func (s *IPCServer) CleanupOwnedSocket(ctx context.Context) error {
	if s == nil || ctx == nil {
		return ErrInvalidConfig
	}
	if !s.launch.HasSocketOwner() {
		return ErrFailedPrecondition
	}
	s.stopMu.Lock()
	joined := s.joined
	stopped := s.closed
	s.stopMu.Unlock()
	if !stopped || joined == nil {
		return ErrFailedPrecondition
	}
	select {
	case <-joined:
	default:
		return ErrFailedPrecondition
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return s.launch.CleanupOwnedSocket(ctx)
}

// stoppedLocked reports whether Stop has begun; the launcher transport calls it
// with s.stopMu held.
func (s *IPCServer) stoppedLocked() bool { return s.closed }

// stopped is stoppedLocked for a caller that does not hold s.stopMu.
func (s *IPCServer) stopped() bool {
	s.stopMu.Lock()
	defer s.stopMu.Unlock()
	return s.closed
}

// open takes a launcher connection into the server: it is tracked with the
// other endpoints until its call closes. A stopped server refuses it.
func (s *IPCServer) Open(conn *launchsvc.Conn) (launchsvc.Call, bool) {
	ctx, cancel := context.WithCancel(s.ctx)
	c := &rpcConn{server: s, conn: conn, ctx: ctx, cancel: cancel, peer: conn.Peer, id: s.nextConnID.Add(1), serveDone: make(chan struct{})}
	s.stopMu.Lock()
	if s.closed || s.ctx.Err() != nil {
		s.stopMu.Unlock()
		c.stop()
		c.finishServing()
		return nil, false
	}
	s.activeConns[c] = struct{}{}
	s.stopMu.Unlock()
	return c, true
}

func (c *rpcConn) Answer(message JSONMessage) (any, error) {
	c.requestCtx = withRPCDiag(c.ctx, c.rpcDiag(message.RequestID, message.Method))
	c.started = time.Now()
	return c.dispatch(message)
}

func (c *rpcConn) Answered(message JSONMessage, callErr error) {
	c.server.manager.logRegistrationAuthRefused(c.requestCtx, callErr)
	c.recordInternalError(message.RequestID, message.Method, callErr)
}

func (c *rpcConn) Encoded(callErr error) {
	c.server.manager.logRPCDone(c.requestCtx, callErr, c.started)
}

func (c *rpcConn) Written(message JSONMessage, result any, callErr, writeErr error) {
	if message.Method == api.MethodDeleteDead && callErr == nil && writeErr == nil && c.acceptedDelete != nil {
		if response, ok := result.(api.DeleteDeadResponse); ok {
			c.acceptedDelete.logAnswered(c.requestCtx, response)
		}
	}
}

func (c *rpcConn) Close() {
	c.stop()
	if c.acceptedDelete != nil {
		c.acceptedDelete.release()
	}
	c.finishServing()
}

// dispatch answers the request of a connection: BootstrapEnsureTaskService or
// DeleteDead from a peer with this process's effective UID. Any other method
// is refused.
func (c *rpcConn) dispatch(message JSONMessage) (any, error) {
	switch message.Method {
	case api.MethodDeleteDead:
		if c.peer.UID != uint32(os.Geteuid()) {
			return nil, ErrInvalidOwner
		}
		var payload api.DeleteDeadRequest
		if err := api.DecodeServerPayload(message.Payload, &payload); err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(withRPCDiag(c.ctx, c.rpcDiag(message.RequestID, message.Method)), c.server.manager.cfg.DeadDeleteTimeout)
		defer cancel()
		call, answer, err := c.server.manager.beginDeleteDead(ctx, payload, c.server.lockDeadDelete(payload.SandboxID))
		if err != nil {
			return nil, err
		}
		if answer != nil {
			return *answer, nil
		}
		c.acceptedDelete = call
		return call.await(ctx)
	case api.MethodBootstrapEnsureTaskService:
		if c.peer.UID != uint32(os.Geteuid()) {
			return nil, ErrInvalidOwner
		}
		var payload api.BootstrapEnsureTaskServiceRequest
		if err := api.DecodeServerPayload(message.Payload, &payload); err != nil {
			return nil, err
		}
		c.mu.Lock()
		c.sandbox = payload.SandboxID
		c.mu.Unlock()
		return c.server.dispatchBootstrap(c.ctx, payload)
	default:
		return nil, ErrInvalidOwner
	}
}

// DirectFrontInvoke runs one request of a Front inside this process. The
// error is returned as an RPC code and message. The request is bounded by the
// time an HTTP answer is waited for (timing.Times.HTTPAnswerTime).
// On success the Front takes ownership of the response's reservation.
func (m *Manager) DirectFrontInvoke(ctx context.Context, sandboxID, requestID, inputJSON string) (hostproto.InvokeResult, func(), string, string) {
	ctx, cancel := context.WithTimeout(ctx, m.cfg.Times.HTTPAnswerTime())
	defer cancel()
	output, release, err := m.FrontInvoke(ctx, sandboxID, requestID, inputJSON)
	if err != nil {
		code, message := launchsvc.ErrorCodeAndMessage(err)
		return hostproto.InvokeResult{}, nil, code, message
	}
	return output, release, "", ""
}

// registerOwnerConn indexes a registered endpoint of sandbox under its owner
// session, unless the server has stopped or the sandbox's retirement has begun.
func (s *IPCServer) registerOwnerConn(conn ownerEndpoint, sandbox, session string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.manager.mu.Lock()
	defer s.manager.mu.Unlock()
	lifetime := s.manager.sandboxLifetimes[sandbox]
	if s.stopped() || s.manager.sandboxRetirements[sandbox].SandboxID != "" || lifetime != nil && lifetime.row.Retiring {
		return ErrFailedPrecondition
	}
	s.ownerConns[session] = conn
	return nil
}

func (c *rpcConn) stop() {
	c.conn.Stop(c.cancel)
}

// recordInternalError records the cause of an INTERNAL response in the
// server's internal error log (the client gets only the generic message);
// other outcomes record nothing.
func (c *rpcConn) recordInternalError(requestID, method string, callErr error) {
	if callErr == nil {
		return
	}
	if launchsvc.ErrorCode(callErr) == api.CodeInternal {
		c.server.manager.logRPCInternal(c.rpcDiag(requestID, method), api.CallKindForMethod(method), callErr)
		return
	}
	if method == api.MethodBootstrapEnsureTaskService {
		c.mu.Lock()
		sandbox := c.sandbox
		c.mu.Unlock()
		c.server.manager.logBootstrapRefusal(c.rpcDiag(requestID, method), sandbox, callErr)
	}
}

// lockDeadDelete is a DeleteDead's hold: the server's lock, then the
// Manager's, so that one decision sees the sandbox's task service start, its
// lifetime and its retirement row together. A sandbox's lifetime appears only
// at its first task Create, so a start in progress or done is known here only.
func (s *IPCServer) lockDeadDelete(sandbox string) deadDeleteLock {
	return deadDeleteLock{server: s, sandbox: sandbox}
}
