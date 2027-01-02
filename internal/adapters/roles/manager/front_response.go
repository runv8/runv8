package manager

import (
	"sync"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostpool"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
)

const (
	// DefaultManagerResponseBytes matches the Host client's unapplied output budget.
	DefaultManagerResponseBytes int64 = hostpool.MaxUnappliedOutputBytes
	// MinManagerResponseBytes is the maximum output of a single Invoke.
	MinManagerResponseBytes int64 = hostproto.MaxJSONBytes
)

// frontResponseBudget counts output held by the Manager's HTTP Fronts, across
// Host and Front lifetimes. A reservation belongs to a sandbox ID until returned.
type frontResponseBudget struct {
	limit     int64
	mu        sync.Mutex
	used      int64
	bySandbox map[string]int64
}

// reserve returns the reservation's release function, or nil if it cannot
// take the bytes immediately. Only the owner of a reservation can return it.
func (b *frontResponseBudget) reserve(sandboxID string, size int64) func() {
	b.mu.Lock()
	free := b.limit - b.used
	held := b.bySandbox[sandboxID]
	// After admitting this output, its sandbox may hold at most the space
	// that was free before admission. Subtract to keep the check in int64.
	if size > free || held > free-size {
		b.mu.Unlock()
		return nil
	}
	b.used += size
	b.bySandbox[sandboxID] = held + size
	b.mu.Unlock()
	return func() { b.release(sandboxID, size) }
}

func (b *frontResponseBudget) release(sandboxID string, size int64) {
	b.mu.Lock()
	b.used -= size
	if held := b.bySandbox[sandboxID] - size; held == 0 {
		delete(b.bySandbox, sandboxID)
	} else {
		b.bySandbox[sandboxID] = held
	}
	b.mu.Unlock()
}
