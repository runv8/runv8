package podfront

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"sync"
	"testing"

	"github.com/runv8/runv8/internal/childtest"
)

// The Front answers HTTP in the Manager's own process, and net/http recovers a
// panic of its handler and goes on serving. A request that panics while the
// Manager holds a lock would leave the process alive with the lock held: every
// later request would wait for it. The process must end at once instead, by
// itself.
var panicSiteCases = map[string]childtest.Case{
	"http_invoke_panics_under_lock": {Frame: "podfront.damageUnderLock", Run: func() {
		var lock sync.Mutex
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			panic(err)
		}
		serveHTTPWith(listener, &httpFront{sandboxID: "sb", direct: func(context.Context, string, string, string) (json.RawMessage, string, string) {
			damageUnderLock(&lock)
			return nil, "", ""
		}})
		_, _ = http.Get("http://" + listener.Addr().String() + "/")
		// Still alive: the next request needs the lock.
		lock.Lock()
	}},
}

// damageUnderLock is where the request panics: with the lock held, a nil map
// written to. The case names its frame, so that a panic from anywhere else (the
// listener failing to open, say) does not pass.
//
//go:noinline
func damageUnderLock(lock *sync.Mutex) {
	lock.Lock() // the Manager's lock, held when the request panics
	var damaged map[string]int
	damaged["x"] = 1
	lock.Unlock()
}

func TestPanicInInvokeEndsTheProcess(t *testing.T) {
	childtest.Child("RUNV8_PANIC_SITE", panicSiteCases)
	childtest.Run(t, "RUNV8_PANIC_SITE", panicSiteCases, false)
}
