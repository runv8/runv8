package c

import "sync"

var mu sync.Mutex

var work = func() {
	defer mu.Lock()
}

var stop = func() {
	defer mu.Lock()
}

var (
	left, right = func() {
		defer mu.Lock()
	}, 1
	other = func() {
		defer mu.Lock()
	}
)
