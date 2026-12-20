package c

import "sync"

var mu sync.Mutex
var ch chan int

func f() {
	defer func() {
		mu.Unlock()
		close(ch)
	}()
}
