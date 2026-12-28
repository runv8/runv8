package taskservice

import (
	"context"
	"errors"
	"time"

	"github.com/containerd/ttrpc"
)

// drainInterval is how often drainServer has the connections looked at.
const drainInterval = 10 * time.Millisecond

// drainServer is server.Shutdown(ctx) that sees sooner that the connections
// have drained. Shutdown closes the idle connections and, while one is active,
// looks again only 200 ms later (ttrpc v1.2.7); the Manager keeps the sandbox's
// group closed to new sandboxes until this run has ended. Ending a call early
// and calling Shutdown again looks again: the server stays closed, and an active
// connection is left alone until ctx ends.
//
// ttrpc judges a connection by the requests it had counted when it last
// finished an answer, so a look can cut a request that came since. That is so
// for the first look too, and a shim's caller has to expect it: a shim that was
// told to shut down is gone.
//
// Shutdown reports a listener's close error only from a call that drains, and
// only the first call finds the listeners. The one listener served here is a
// taskServiceListener, whose Close reports none, so no call has one to lose.
func drainServer(ctx context.Context, server *ttrpc.Server) error {
	for {
		look, cancel := context.WithTimeout(ctx, drainInterval)
		err := server.Shutdown(look)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}
