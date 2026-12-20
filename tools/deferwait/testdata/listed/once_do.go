package c

import "sync"

var once sync.Once
var mu sync.Mutex

func f() {
	defer once.Do(func() { mu.Lock() })
}
