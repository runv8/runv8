package taskservice

import (
	"net"
	"sync"

	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

// clientWaits lists the Waits of clients under way: one entry for each call
// that waitExit let in, under the whole key of the task it waits for, with the
// connection the call came on. The service's own following of a task is not a
// call. The Manager asks heldAll under its own lock, so mu is taken last and
// nothing that takes a lock of the service or reports is called with it held.
type clientWaits struct {
	mu    sync.Mutex
	calls map[api.TaskKey]map[*clientWait]struct{}
}

type clientWait struct{ conn *net.UnixConn }

func newClientWaits() *clientWaits {
	return &clientWaits{calls: make(map[api.TaskKey]map[*clientWait]struct{})}
}

// add lists a call on conn that waits for key; done takes that entry away.
func (w *clientWaits) add(key api.TaskKey, conn *net.UnixConn) (done func()) {
	call := &clientWait{conn: conn}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.calls[key] == nil {
		w.calls[key] = make(map[*clientWait]struct{})
	}
	w.calls[key][call] = struct{}{}
	return func() { w.remove(key, call) }
}

func (w *clientWaits) remove(key api.TaskKey, call *clientWait) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.calls[key], call)
	if len(w.calls[key]) == 0 {
		delete(w.calls, key)
	}
}

// heldAll reports that each task of keys has a client's Wait under way on a
// connection that has not been hung up.
func (w *clientWaits) heldAll(keys []api.TaskKey) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, key := range keys {
		if !w.heldLocked(key) {
			return false
		}
	}
	return true
}

func (w *clientWaits) heldLocked(key api.TaskKey) bool {
	for call := range w.calls[key] {
		if notHungUp(call.conn) {
			return true
		}
	}
	return false
}

// notHungUp asks the kernel, without waiting, whether conn is still whole: not
// closed here, and no hang-up of either side or error seen on it.
func notHungUp(conn *net.UnixConn) bool {
	raw, err := conn.SyscallConn()
	if err != nil {
		return false
	}
	whole := false
	// Control fails for a closed conn, and keeps the descriptor for the call.
	err = raw.Control(func(fd uintptr) {
		polled := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLRDHUP}}
		for {
			_, err := unix.Poll(polled, 0)
			if err == unix.EINTR {
				continue
			}
			whole = err == nil && polled[0].Revents&(unix.POLLRDHUP|unix.POLLHUP|unix.POLLERR|unix.POLLNVAL) == 0
			return
		}
	})
	return err == nil && whole
}
