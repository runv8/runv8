package manager

import (
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
)

// deliverTaskLogs adds a Host's console records to the owner session's
// endpoint if its lease is live.
func (s *IPCServer) deliverTaskLogs(session string, items []logbuf.Item[hostproto.TaskKey]) {
	s.mu.Lock()
	ownerConn := s.ownerConns[session]
	s.mu.Unlock()
	if ownerConn != nil {
		ownerConn.deliverLogs(items)
	}
}

// bindHostEventLifetime is called once the server is attached to its Manager:
// the Host event pumps of the Manager's pool then end with this server's
// context, and joining this server joins them.
func (s *IPCServer) bindHostEventLifetime() {
	if s.manager == nil || s.manager.deps.Hosts == nil {
		return
	}
	if pumps := s.manager.deps.Hosts.HostEvents(); pumps != nil {
		pumps.Bind(s.ctx)
		s.hostEventLifetime = pumps
	}
}
