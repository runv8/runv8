// Package logbuf holds a module's console records on one leg of their way to
// the Pod's log: a bounded queue per task, filled without waiting. A record
// that does not fit is not passed on; its number, missing where the records
// reach the log, is the report of its loss. One task's records never take room
// from another's.
package logbuf

import (
	"sync"
	"sync/atomic"
)

// Limits bound one task's queue: records held, and the bytes of their messages.
type Limits struct {
	Lines int
	Bytes int
}

// Item is one console record of the task Key: its stream, its number in the
// task's one sequence across both streams, and its text.
type Item[K comparable] struct {
	Key     K
	Stderr  bool
	Seq     uint64
	Message string
}

type queue[K comparable] struct {
	items  []Item[K]
	head   int
	bytes  int
	queued bool // the key is in the ready list
}

func (q *queue[K]) empty() bool { return q.head == len(q.items) }

// Admit decides, for a task with no queue yet, whether its records are held:
// ok false refuses them; an error refuses them and is returned by Push.
type Admit[K comparable] func(K) (ok bool, err error)

// Buffer is the per-task queues of one leg. Push never waits for the taker;
// Next takes one record, from each task in turn.
//
// A buffer with an Admit holds records only for the tasks it admits, and
// keeps their queues, empty or not, until Retain drops them; one without
// drops a queue once it is empty.
type Buffer[K comparable] struct {
	limits Limits
	admit  Admit[K]
	wake   chan struct{}

	mu     sync.Mutex
	tasks  map[K]*queue[K]
	ready  []K // tasks with something to take, in turn order
	closed bool

	dropped atomic.Uint64 // records this leg did not pass on
}

// New returns an empty buffer with limits per task.
func New[K comparable](limits Limits) *Buffer[K] {
	return &Buffer[K]{limits: limits, wake: make(chan struct{}, 1), tasks: make(map[K]*queue[K])}
}

// NewAdmitted returns an empty buffer that holds records only for the tasks
// admit admits.
func NewAdmitted[K comparable](limits Limits, admit Admit[K]) *Buffer[K] {
	b := New[K](limits)
	b.admit = admit
	return b
}

// Wait is signalled after a record became available or the buffer was closed.
func (b *Buffer[K]) Wait() <-chan struct{} { return b.wake }

func (b *Buffer[K]) poke() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

// Push adds a record; false means it was not held: past the task's limits,
// not admitted, or the buffer closed. An error is the admission's.
func (b *Buffer[K]) Push(item Item[K]) (bool, error) {
	b.mu.Lock()
	q := b.tasks[item.Key]
	if q == nil && b.admit != nil && !b.closed {
		// Admission runs without the lock: it may take its caller's.
		b.mu.Unlock()
		ok, err := b.admit(item.Key)
		if err != nil || !ok {
			b.dropped.Add(1)
			return false, err
		}
		b.mu.Lock()
		q = b.tasks[item.Key]
	}
	if b.closed {
		b.mu.Unlock()
		b.dropped.Add(1)
		return false, nil
	}
	if q == nil {
		q = &queue[K]{}
		b.tasks[item.Key] = q
	}
	if len(q.items)-q.head >= b.limits.Lines || q.bytes+len(item.Message) > b.limits.Bytes {
		b.mu.Unlock()
		b.dropped.Add(1)
		return false, nil
	}
	q.items = append(q.items, item)
	q.bytes += len(item.Message)
	if !q.queued {
		q.queued = true
		b.ready = append(b.ready, item.Key)
	}
	b.mu.Unlock()
	b.poke()
	return true, nil
}

// takeLocked takes the next record of q.
func (b *Buffer[K]) takeLocked(q *queue[K]) (Item[K], bool) {
	if q.empty() {
		return Item[K]{}, false
	}
	item := q.items[q.head]
	q.items[q.head] = Item[K]{}
	q.head++
	q.bytes -= len(item.Message)
	if q.head == len(q.items) {
		q.items, q.head = q.items[:0], 0
	} else if q.head >= 64 && q.head*2 >= len(q.items) {
		n := copy(q.items, q.items[q.head:])
		clear(q.items[n:])
		q.items, q.head = q.items[:n], 0
	}
	return item, true
}

// emptiedLocked takes key's empty queue out of turn, and drops it unless the
// buffer keeps the queues of the tasks it admitted.
func (b *Buffer[K]) emptiedLocked(key K, q *queue[K]) {
	q.queued = false
	if b.admit == nil {
		delete(b.tasks, key)
	}
}

// Next takes the next record of the task whose turn it is.
func (b *Buffer[K]) Next() (Item[K], bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for len(b.ready) > 0 {
		key := b.ready[0]
		var zero K
		b.ready[0] = zero
		b.ready = b.ready[1:]
		q := b.tasks[key]
		if q == nil || !q.queued {
			continue
		}
		item, ok := b.takeLocked(q)
		if q.empty() {
			b.emptiedLocked(key, q)
		} else {
			b.ready = append(b.ready, key)
		}
		if ok {
			return item, true
		}
	}
	b.ready = nil
	return Item[K]{}, false
}

// Take takes every record held for key, in order.
func (b *Buffer[K]) Take(key K) []Item[K] {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.tasks[key]
	if q == nil {
		return nil
	}
	var items []Item[K]
	for {
		item, ok := b.takeLocked(q)
		if !ok {
			break
		}
		items = append(items, item)
	}
	if q.queued {
		for i, k := range b.ready {
			if k == key {
				b.ready = append(b.ready[:i], b.ready[i+1:]...)
				break
			}
		}
	}
	b.emptiedLocked(key, q)
	return items
}

// Retain keeps the queues of the keys live reports, and drops the others with
// what they hold; live is called without the buffer's lock.
func (b *Buffer[K]) Retain(live func([]K) map[K]bool) {
	b.mu.Lock()
	keys := make([]K, 0, len(b.tasks))
	for key := range b.tasks {
		keys = append(keys, key)
	}
	b.mu.Unlock()
	if len(keys) == 0 {
		return
	}
	kept := live(keys)
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, key := range keys {
		q := b.tasks[key]
		if q == nil || kept[key] {
			continue
		}
		b.dropped.Add(uint64(len(q.items) - q.head))
		delete(b.tasks, key)
		if q.queued {
			for i, k := range b.ready {
				if k == key {
					b.ready = append(b.ready[:i], b.ready[i+1:]...)
					break
				}
			}
		}
	}
}

// Close refuses further records; what is held stays to be taken.
func (b *Buffer[K]) Close() {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	b.poke()
}

// Closed reports whether Close was called.
func (b *Buffer[K]) Closed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

// Dropped is the number of records this leg did not pass on.
func (b *Buffer[K]) Dropped() uint64 { return b.dropped.Load() }
