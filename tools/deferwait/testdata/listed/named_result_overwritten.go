package c

import "sync"

var mu sync.Mutex

func f() (cancel func()) {
	cancel = mu.Lock
	defer cancel()
	return func() {}
}
