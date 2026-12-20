package c

import (
	"sync"
	"unsafe"
)

var mu sync.Mutex

const size = unsafe.Sizeof(func() {
	defer mu.Lock()
})

var hook = func() {
	defer mu.Lock()
}

type array [unsafe.Sizeof(func() {
	defer mu.Lock()
})]int
