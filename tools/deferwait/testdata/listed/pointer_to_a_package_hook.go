package c

import "sync"

var mu sync.Mutex

var Hook = func() { mu.Lock() }

func f() {
	p := &Hook
	defer (*p)()
}
