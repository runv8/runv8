package invoke

import "context"

// DispatchOperations supplies the state and transport operations needed to
// dispatch an Invoke. Resolve, Key, TargetChanged and Write run with the state
// lock held. TargetChanged returns the refusal for a different target. Build
// runs outside the lock using the captured key.
type DispatchOperations[Target comparable, Key, Request, Outcome any] struct {
	Lock          func()
	Unlock        func()
	Resolve       func() (Target, error)
	Key           func(Target) Key
	Build         func(Key) (Request, error)
	TargetChanged func() error
	Write         func(Target, Request) (chan Outcome, error)
}

// Dispatch captures the first selection and prepares the request, then writes
// only if the same target is still selected when the lock is taken again.
func Dispatch[Target comparable, Key, Request, Outcome any](ops DispatchOperations[Target, Key, Request, Outcome]) (chan Outcome, error) {
	ops.Lock()
	target, err := ops.Resolve()
	if err != nil {
		ops.Unlock()
		return nil, err
	}
	key := ops.Key(target)
	ops.Unlock()

	request, err := ops.Build(key)
	if err != nil {
		return nil, err
	}

	ops.Lock()
	current, err := ops.Resolve()
	var out chan Outcome
	if err == nil {
		if current == target {
			out, err = ops.Write(target, request)
		} else {
			err = ops.TargetChanged()
		}
	}
	ops.Unlock()
	return out, err
}

type SequenceStatus uint8

const (
	SequenceAccepted SequenceStatus = iota
	SequenceAlreadyIssued
	SequenceReservedForHost
)

// NextSequence chooses the next Manager sequence. A caller-specified sequence
// has to be above every one already issued and below the Host's range.
func NextSequence(requested, issued, firstHost uint64) (uint64, SequenceStatus) {
	if requested == 0 {
		requested = issued + 1
	}
	if requested <= issued {
		return 0, SequenceAlreadyIssued
	}
	if requested >= firstHost {
		return 0, SequenceReservedForHost
	}
	return requested, SequenceAccepted
}

// Deliver hands the result and its reservation to the waiter. If the waiter
// already left a marker in its slot, delivery releases the reservation.
func Deliver[T any](out chan<- T, result T, release func()) {
	select {
	case out <- result:
	default:
		if release != nil {
			release()
		}
	}
}

// Wait receives the outcome from the invocation's single-slot channel. When
// the caller leaves first, it puts a marker in the slot for Deliver to see.
// An outcome already in the slot takes precedence over leaving a marker.
func Wait[T any](ctx context.Context, out chan T) (T, bool) {
	select {
	case result := <-out:
		return result, true
	case <-ctx.Done():
		var marker T
		select {
		case result := <-out:
			return result, true
		case out <- marker:
			return marker, false
		}
	}
}
