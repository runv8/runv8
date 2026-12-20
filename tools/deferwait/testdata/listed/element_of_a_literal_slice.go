package c

import "sync"

var mu sync.Mutex

func f() {
	defer []func(){mu.Lock}[0]()
}
