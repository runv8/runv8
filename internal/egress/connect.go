package egress

import (
	"context"
	"os"
	"time"
)

// connect makes a connection for the Host, which speaks HTTP on it itself, in
// a goroutine of its own, which also answers. It reports whether the message
// could be read. The attempt lives until the Host cancels it, the time the Host
// gave it has passed or its task ends; it is known by its number before the next
// message is read.
func (r *road) connect(number uint64, body []byte) bool {
	read := reader{data: body}
	timeout := time.Duration(read.u32()) * time.Millisecond
	port := read.u16()
	host := read.short()
	key := read.key()
	if read.bad {
		return false
	}
	// One whose task does not run is refused, within the same time.
	t, err := r.taskOf(key)
	within := r.ctx
	if err == nil {
		within = t.ctx
	}
	ctx, cancel := context.WithTimeout(within, timeout)
	r.mu.Lock()
	r.connects[number] = cancel
	r.mu.Unlock()
	go func() {
		defer func() {
			r.mu.Lock()
			delete(r.connects, number)
			r.mu.Unlock()
			cancel()
		}()
		var socket *os.File
		if err == nil {
			// Before the connection is made: the Host then has what to check its
			// peer against by the time it has the connection.
			r.sendRoots(ctx)
			socket, err = r.egress.dial(ctx, t, host, port)
		}
		if err != nil {
			r.send(ctx, roadRefused, kindOf(err), number, nil)
			return
		}
		r.send(ctx, roadOpened, 0, number, socket)
		_ = socket.Close()
	}()
	return true
}
