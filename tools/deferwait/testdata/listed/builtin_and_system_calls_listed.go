package c

import (
	"os"
	"sync"
)

var mu sync.RWMutex
var ch chan int

func f(path string) {
	defer close(ch)
	defer os.RemoveAll(path)
	defer mu.RUnlock()
}
