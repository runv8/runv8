package c

import "sync"

var mu sync.Mutex

var _ = func() {
	defer mu.Lock()
}

var _ = func() {
	defer mu.Unlock()
}

func init() {
	defer mu.Lock()
}

func init() {
	defer mu.Unlock()
}
