package manager

import (
	"github.com/runv8/runv8/internal/adapters/linux/files/fsguard"
)

import "context"

// finishServing runs once the connection's request has returned: the
// connection leaves the server's tracking and is joined.
func (c *rpcConn) finishServing() {
	c.server.stopMu.Lock()
	delete(c.server.activeConns, c)
	c.server.stopMu.Unlock()
	close(c.serveDone)
}

// endpoints are the connections the server tracks now.
func (s *IPCServer) endpoints() []ipcEndpoint {
	s.stopMu.Lock()
	defer s.stopMu.Unlock()
	endpoints := make([]ipcEndpoint, 0, len(s.activeConns))
	for conn := range s.activeConns {
		endpoints = append(endpoints, conn)
	}
	return endpoints
}

// The caller has barred new sandbox admission (the sandbox's entry in the
// Manager's live retirement table) and drained CRI responses. No
// server/Manager/connection lock is held while cancelling or joining work.
func (s *IPCServer) quiesceSandboxIPC(ctx context.Context, sandbox string) error {
	if s == nil || ctx == nil || !fsguard.ValidID(sandbox) {
		return ErrFailedPrecondition
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	s.manager.mu.Lock()
	if !s.manager.retirementQuiescenceReadyLocked(sandbox) {
		s.manager.mu.Unlock()
		s.mu.Unlock()
		return ErrFailedPrecondition
	}
	var cancels []context.CancelFunc
	var done []<-chan struct{}
	if retirement := s.manager.taskServiceRetirements[sandbox]; retirement != nil && (retirement.workerStarted || retirement.done != nil) {
		if retirement.cancel == nil || retirement.done == nil {
			s.manager.mu.Unlock()
			s.mu.Unlock()
			return ErrUncertainCleanup
		}
		cancels = append(cancels, retirement.cancel)
		done = append(done, retirement.done)
	}
	s.manager.mu.Unlock()
	if state := s.bootstrap[sandbox]; state != nil {
		state.mu.Lock()
		if state.bodyDone != nil {
			cancels = append(cancels, state.bodyCancel)
			done = append(done, state.bodyDone)
		}
		state.mu.Unlock()
	}
	var connections []ipcEndpoint
	for _, conn := range s.endpoints() {
		if conn.ownedBy(sandbox) {
			connections = append(connections, conn)
			done = append(done, conn.joined())
		}
	}
	s.mu.Unlock()
	for _, cancel := range cancels {
		if cancel != nil {
			cancel()
		}
	}
	for _, conn := range connections {
		conn.stop()
	}
	for _, joined := range done {
		select {
		case <-joined:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
