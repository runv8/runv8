package taskservice

import "sync"

// rootfsLock is one bundle's rootfs lock and the number of Creates holding or
// waiting for it.
type rootfsLock struct {
	mu    sync.Mutex
	users int
}

// withBundle serializes Create reads and publication for the same bundle.
func (s *Service) withBundle(bundleDir string, fn func()) {
	s.rootfsMu.Lock()
	if s.rootfsLocks == nil {
		s.rootfsLocks = make(map[string]*rootfsLock)
	}
	lock := s.rootfsLocks[bundleDir]
	if lock == nil {
		lock = &rootfsLock{}
		s.rootfsLocks[bundleDir] = lock
	}
	lock.users++
	s.rootfsMu.Unlock()
	defer func() {
		s.rootfsMu.Lock()
		if lock.users--; lock.users == 0 {
			delete(s.rootfsLocks, bundleDir)
		}
		s.rootfsMu.Unlock()
	}()
	lock.mu.Lock()
	defer lock.mu.Unlock()
	fn()
}
