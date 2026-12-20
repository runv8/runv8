package c

import "sync"

var wg sync.WaitGroup

func f() {
	defer wg.Wait()
}
