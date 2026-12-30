// Package keylock holds a lock for each name somebody is using and keeps
// nothing for a name once its last user has left.
package keylock

import "sync"

// Set is the locks of a set of names. The zero value is ready to use; a Set is
// not copied after its first use.
type Set struct {
	mu    sync.Mutex // a leaf: held only for a map update, never while waiting
	named map[string]*lock
}

// lock is one name's lock. It stays in the Set while users is above zero, so
// whoever holds or waits for a name has the same one.
type lock struct {
	token chan struct{} // holds its one token while nobody holds the lock
	users int           // the holder and the waiters, under Set.mu
}

// Lock waits for name's lock and returns the function that gives it back,
// which is called once.
func (s *Set) Lock(name string) (unlock func()) {
	l := s.use(name)
	<-l.token
	return s.held(name, l)
}

// LockUnless is Lock that gives up when done or stop is closed: then locked is
// false, nothing is held and there is nothing to give back. A nil channel is
// never closed. A lock that becomes free when a channel is already closed is
// not taken.
func (s *Set) LockUnless(name string, done, stop <-chan struct{}) (unlock func(), locked bool) {
	l := s.use(name)
	select {
	case <-l.token:
		// select takes any ready case, so what was closed is looked at again.
		unlock = s.held(name, l)
		if closed(done) || closed(stop) {
			unlock()
			return nil, false
		}
		return unlock, true
	case <-done:
	case <-stop:
	}
	s.leave(name, l)
	return nil, false
}

func closed(channel <-chan struct{}) bool {
	select {
	case <-channel:
		return true
	default:
		return false
	}
}

// use counts the caller as a user of name's lock, before it waits for it.
func (s *Set) use(name string) *lock {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.named[name]
	if l == nil {
		l = &lock{token: make(chan struct{}, 1)}
		l.token <- struct{}{}
		if s.named == nil {
			s.named = make(map[string]*lock)
		}
		s.named[name] = l
	}
	l.users++
	return l
}

// leave ends one use; the last user removes the lock.
func (s *Set) leave(name string, l *lock) {
	s.mu.Lock()
	defer s.mu.Unlock()
	l.users--
	if l.users == 0 {
		delete(s.named, name)
	}
}

// held is the function that gives back the lock its caller now holds.
func (s *Set) held(name string, l *lock) func() {
	given := false
	return func() {
		if given {
			panic("keylock: a lock was given back twice")
		}
		given = true
		l.token <- struct{}{}
		s.leave(name, l)
	}
}
