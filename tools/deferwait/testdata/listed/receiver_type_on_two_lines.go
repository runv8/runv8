package c

import "sync"

var mu sync.Mutex

type P[A,
	B any] struct{}

func (p P[A,
	B]) release() {
	defer mu.Lock()
}
