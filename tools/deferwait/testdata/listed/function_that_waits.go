package c

import "sync"

var mu sync.Mutex

func release() { mu.Lock() }

func f() {
	defer release()
}
