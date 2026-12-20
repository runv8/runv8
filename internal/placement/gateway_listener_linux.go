package placement

import (
	"context"
	"errors"
	"net"
	"sync"
	"syscall"
	"time"
)

// GatewayActivationACK confirms registration, not merely receipt. A missing ACK
// is ambiguous: registration may have succeeded even if its delivery failed.
const GatewayActivationACK = "OK"

// GatewayActivationHandler owns all FDs as soon as it is called, including on
// error. It returns nil only after registration has completed.
type GatewayActivationHandler func(GatewayActivation, []int) error

// GatewayActivationServer handles one activation per connection. The caller
// validates the private runtime directory and supplies a bind Control that
// restricts the socket mode before bind. Neither Close nor startup unlinks it.
type GatewayActivationServer struct {
	listener    *net.UnixListener
	mu          sync.Mutex
	closed      bool
	connections map[*net.UnixConn]struct{}
	done        chan struct{}
	stopped     chan struct{}
	handlers    sync.WaitGroup
}

// ListenGatewayActivations starts a bounded listener. path and root identify
// the assignment lock directory; socket is inside the validated private runtime.
// Close does not wait for handlers, which must manage their own lifetime.
func ListenGatewayActivations(ctx context.Context, socket, path, root string, control func(string, string, syscall.RawConn) error, limit int, timeout time.Duration, handler GatewayActivationHandler) (*GatewayActivationServer, error) {
	if ctx == nil || ctx.Err() != nil || control == nil || limit <= 0 || timeout <= 0 || handler == nil {
		return nil, errors.New("invalid gateway activation listener configuration")
	}
	l, err := (&net.ListenConfig{Control: control}).Listen(ctx, "unixpacket", socket)
	if err != nil {
		return nil, err
	}
	ul := l.(*net.UnixListener)
	ul.SetUnlinkOnClose(false)
	s := &GatewayActivationServer{listener: ul, connections: make(map[*net.UnixConn]struct{}), done: make(chan struct{}), stopped: make(chan struct{})}
	go func() {
		select {
		case <-ctx.Done():
			s.Close()
		case <-s.done:
		}
	}()
	go s.accept(path, root, limit, timeout, handler)
	return s, nil
}

// Close stops accepting and closes connections; it does not remove the socket.
func (s *GatewayActivationServer) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	close(s.done)
	err := s.listener.Close()
	for c := range s.connections {
		_ = c.Close()
	}
	return err
}

// WaitStopped waits for the accept loop and all activation handlers to finish.
func (s *GatewayActivationServer) WaitStopped(ctx context.Context) error {
	select {
	case <-s.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *GatewayActivationServer) accept(path, root string, limit int, timeout time.Duration, handler GatewayActivationHandler) {
	// The wait for the handlers, which take s.mu as they end, comes after the
	// loop has returned, not in a defer: a panic in the loop, which holds s.mu in
	// places, would else wait for them for ever instead of ending the process.
	s.acceptLoop(path, root, limit, timeout, handler)
	s.handlers.Wait()
	close(s.stopped)
}

func (s *GatewayActivationServer) acceptLoop(path, root string, limit int, timeout time.Duration, handler GatewayActivationHandler) {
	sem := make(chan struct{}, limit)
	for {
		select {
		case sem <- struct{}{}:
		case <-s.done:
			return
		}
		c, err := s.listener.AcceptUnix()
		if err != nil {
			<-sem
			select {
			case <-s.done:
				return
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		_ = c.SetDeadline(time.Now().Add(timeout))
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			c.Close()
			<-sem
			return
		}
		s.connections[c] = struct{}{}
		s.handlers.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.handlers.Done()
			defer func() { c.Close(); s.mu.Lock(); delete(s.connections, c); s.mu.Unlock(); <-sem }()
			a, fds, err := ReceiveGatewayActivation(c, path, root)
			if err == nil && handler(a, fds) == nil {
				_, _ = c.Write([]byte(GatewayActivationACK))
			}
		}()
	}
}
