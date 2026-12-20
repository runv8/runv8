package c

import "sync"

var mu sync.Mutex

var g = func() {
	defer mu.Lock()
}
