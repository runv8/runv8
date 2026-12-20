package stdio

import (
	"context"
	"testing"

	"github.com/runv8/runv8/internal/childtest"
)

// The sink's writer ends by steps that take s.mu (endDrain, cleanupFDs). A
// panic of the writer's loop while it holds s.mu must end the process with its
// own stack: a deferred step would wait for the lock the loop still holds.
var panicSiteCases = map[string]childtest.Case{
	// A damaged queued record with no destination: delivering it is
	// unavailable, and cutting off its destination writes through nil under s.mu.
	"sink_cut_off_panics_under_lock": {Frame: "stdio.(*linuxSink).cutOff", Run: func() {
		ctx, cancel := context.WithCancel(context.Background())
		s := &linuxSink{
			ctx: ctx, cancel: cancel, rootFD: -1,
			wake: make(chan struct{}, 1), done: make(chan struct{}),
			queue: []*queuedEvent{{message: []byte("x\n")}},
		}
		s.wake <- struct{}{}
		s.run()
	}},
}

func TestPanicInTheSinkWriterEndsTheProcess(t *testing.T) {
	childtest.Child("RUNV8_PANIC_SITE", panicSiteCases)
	childtest.Run(t, "RUNV8_PANIC_SITE", panicSiteCases, false)
}
