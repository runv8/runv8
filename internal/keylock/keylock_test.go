package keylock

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func (s *Set) users(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if l := s.named[name]; l != nil {
		return l.users
	}
	return 0
}

func (s *Set) size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.named)
}

// taken says whether somebody holds name's lock. It comes and goes as a user
// that does not wait.
func (s *Set) taken(name string) bool {
	l := s.use(name)
	defer s.leave(name, l)
	select {
	case <-l.token:
		l.token <- struct{}{}
		return false
	default:
		return true
	}
}

// awaitUsers waits until name has n users: a waiter has arrived once it is
// counted.
func awaitUsers(s *Set, name string, n int) {
	for s.users(name) != n {
		runtime.Gosched()
	}
}

// A waiter that arrived before the lock was given back holds the same lock as
// whoever arrives after it: no name ever has two.
func TestOneLockPerNameAcrossAHandOver(t *testing.T) {
	var set Set
	first := set.Lock("a")
	second := make(chan func())
	go func() { second <- set.Lock("a") }()
	awaitUsers(&set, "a", 2)
	first()
	unlock := <-second
	if !set.taken("a") {
		t.Fatal("a later arrival got a second lock while the waiter holds the first")
	}
	if set.users("a") != 1 {
		t.Fatalf("users = %d, want the holder alone", set.users("a"))
	}
	unlock()
	if set.size() != 0 {
		t.Fatalf("%d names kept after the last user left", set.size())
	}
}

// A waiter that gives up leaves the holder's lock in place.
func TestGivingUpLeavesTheHoldersLock(t *testing.T) {
	closed := make(chan struct{})
	close(closed)
	for _, channels := range [][2]<-chan struct{}{{closed, nil}, {nil, closed}} {
		var set Set
		unlock := set.Lock("a")
		if _, locked := set.LockUnless("a", channels[0], channels[1]); locked {
			t.Fatal("a held lock was taken")
		}
		if set.users("a") != 1 || !set.taken("a") {
			t.Fatalf("users = %d after a waiter gave up", set.users("a"))
		}
		unlock()
		if set.size() != 0 {
			t.Fatalf("%d names kept", set.size())
		}
	}
}

// A waiter that is already waiting leaves when done or stop closes.
func TestAWaiterLeavesWhenAChannelCloses(t *testing.T) {
	for _, end := range []int{0, 1} {
		var set Set
		unlock := set.Lock("a")
		channels := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
		took := make(chan bool)
		go func() {
			_, locked := set.LockUnless("a", channels[0], channels[1])
			took <- locked
		}()
		awaitUsers(&set, "a", 2)
		close(channels[end])
		if <-took {
			t.Fatal("a held lock was taken")
		}
		if set.users("a") != 1 {
			t.Fatalf("users = %d after a waiter left", set.users("a"))
		}
		unlock()
		if set.size() != 0 {
			t.Fatalf("%d names kept", set.size())
		}
	}
}

func TestNamesAreSeparateAndForgotten(t *testing.T) {
	var set Set
	a := set.Lock("a")
	b, locked := set.LockUnless("b", nil, nil)
	if !locked || set.size() != 2 {
		t.Fatalf("locked %v, names %d", locked, set.size())
	}
	a()
	if set.size() != 1 || !set.taken("b") {
		t.Fatalf("names %d after one was given back", set.size())
	}
	b()
	if set.size() != 0 {
		t.Fatalf("%d names kept", set.size())
	}
}

func TestGivingBackTwicePanics(t *testing.T) {
	var set Set
	unlock := set.Lock("a")
	unlock()
	held := set.Lock("a")
	defer held()
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
		if !set.taken("a") {
			t.Fatal("the next holder's lock was given back")
		}
	}()
	unlock()
}

// Many users of few names, some giving up: there is never more than one holder
// of a name, and the race detector sees every pair of holders ordered.
func TestOneHolderAtATime(t *testing.T) {
	var set Set
	names := []string{"a", "b", "c"}
	var holders [3]atomic.Int32
	var counts, taken [3]int
	var mu sync.Mutex
	var group sync.WaitGroup
	for worker := range 24 {
		group.Add(1)
		go func() {
			defer group.Done()
			for i := range 200 {
				n := (worker + i) % len(names)
				done := make(chan struct{})
				if i%3 == 0 {
					close(done)
				}
				unlock, locked := set.LockUnless(names[n], done, nil)
				if !locked {
					continue
				}
				if holders[n].Add(1) != 1 {
					t.Errorf("two holders of %s", names[n])
				}
				counts[n]++
				runtime.Gosched()
				holders[n].Add(-1)
				unlock()
				mu.Lock()
				taken[n]++
				mu.Unlock()
			}
		}()
	}
	group.Wait()
	if counts != taken {
		t.Fatalf("counted %v under the locks, took them %v times", counts, taken)
	}
	if set.size() != 0 {
		t.Fatalf("%d names kept", set.size())
	}
}
