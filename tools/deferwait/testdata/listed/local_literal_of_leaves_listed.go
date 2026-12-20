package c

import "sync"

var mu sync.Mutex

func f() {
	release := func() { mu.Unlock() }
	defer release()
}
