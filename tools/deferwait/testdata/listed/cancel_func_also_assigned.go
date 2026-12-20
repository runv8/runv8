package c

import (
	"context"
	"sync"
)

var mu sync.Mutex

func f(ctx context.Context) {
	_, cancel := context.WithCancel(ctx)
	cancel = mu.Lock
	defer cancel()
}
