package hostclient

// writeQueue holds a stream's requests in the order they are to be written,
// under Client.mu. It takes memory for what is in it, so it is never full, and
// it keeps nothing of a request that ended before the writer took it.
type writeQueue struct {
	// items[head:] are queued; a dropped one is the zero writeRequest.
	items []writeRequest
	head  int
	// taken counts the requests taken from the head in all: with it a
	// request's place, as push gave it, finds its item.
	taken uint64
}

// writeQueueKept is the room an empty queue keeps, so that requests written
// one at a time allocate none.
const writeQueueKept = 64

// push queues write and returns its place, which is not zero.
func (q *writeQueue) push(write writeRequest) uint64 {
	q.items = append(q.items, write)
	return q.taken + uint64(len(q.items)-q.head)
}

// pop takes the request queued longest, and reports whether there was one.
// A dropped one comes out with a nil call.
func (q *writeQueue) pop() (writeRequest, bool) {
	if q.head == len(q.items) {
		return writeRequest{}, false
	}
	write := q.items[q.head]
	q.items[q.head] = writeRequest{}
	q.head++
	q.taken++
	switch {
	case q.head == len(q.items):
		q.items, q.head = q.items[:0], 0
		if cap(q.items) > writeQueueKept {
			q.items = nil
		}
	case q.head > writeQueueKept && q.head > len(q.items)/2:
		// Never empty for long: move what is queued to the front.
		n := copy(q.items, q.items[q.head:])
		clear(q.items[n:])
		q.items, q.head = q.items[:n], 0
	}
	return write, true
}

// closeRoads closes the Host's end of a road still queued, for a stream whose writer will take
// nothing more. Under Client.mu, as pop, so that the writer or this closes it, once.
func (q *writeQueue) closeRoads() {
	for i := q.head; i < len(q.items); i++ {
		if road := q.items[i].road; road != nil {
			_ = road.Close()
			q.items[i] = writeRequest{}
		}
	}
}

// drop empties the item at place, if it was not taken yet. A place of zero,
// of a request never queued, drops nothing.
func (q *writeQueue) drop(place uint64) {
	if place > q.taken {
		q.items[q.head+int(place-q.taken)-1] = writeRequest{}
	}
}
