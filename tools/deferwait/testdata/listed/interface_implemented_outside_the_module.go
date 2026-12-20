package c

import "sync"

type doer interface{ Do(func()) }

var mu sync.Mutex

func f(d doer) {
	defer d.Do(mu.Lock)
}

func g() { f(&sync.Once{}) }
