package c

import "sync"

type guarded[T any] struct{ mu sync.Mutex }

func (g *guarded[T]) wait() { g.mu.Lock() }

func f() {
	g := &guarded[int]{}
	defer g.wait()
}
