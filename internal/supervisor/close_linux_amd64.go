//go:build linux && amd64

package supervisor

import (
	"errors"

	"golang.org/x/sys/unix"
)

// Close releases owned pidfds and the pinned cgroup directory descriptors.
// The owner must first stop admission and join every user of the Supervisor.
// Close does not stop or join its callers, signal children, or establish exit
// evidence. If a join times out, the owner must retain the Supervisor instead.
func (s *Supervisor) Close() error {
	if s == nil || s.state == nil {
		return nil
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	if s.state.closed {
		return nil
	}
	s.state.closed = true
	var failures []error
	for _, process := range s.state.active {
		if process != nil && process.pidfd >= 0 {
			fd := process.pidfd
			process.pidfd = -1
			failures = append(failures, unix.Close(fd))
		}
	}
	s.state.active = nil
	if s.state.mount != nil {
		failures = append(failures, s.state.mount.Close())
	}
	if s.state.root != nil && s.state.root != s.state.mount {
		failures = append(failures, s.state.root.Close())
	}
	return errors.Join(failures...)
}
