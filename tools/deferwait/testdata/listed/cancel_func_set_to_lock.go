package c

import (
	"context"
	"sync"
)

var mu sync.Mutex

func f() {
	var cancel context.CancelFunc = mu.Lock
	defer cancel()
}
