package c

import "sync"

var mu sync.Mutex

func run[F ~func()](f F) {
	defer f()
}

func g() { run(mu.Lock) }
