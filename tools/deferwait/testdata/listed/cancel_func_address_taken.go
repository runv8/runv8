package c

import (
	"context"
	"sync"
)

var mu sync.Mutex

func set(p *context.CancelFunc) { *p = mu.Lock }

func f(ctx context.Context) {
	_, cancel := context.WithCancel(ctx)
	set(&cancel)
	defer cancel()
}
