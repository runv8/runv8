package c

import "sync"

var mu sync.Mutex

func f() {
	mu.Lock()
	defer mu.Unlock()
}
