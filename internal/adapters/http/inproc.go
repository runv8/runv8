package podfront

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/settings/timing"
)

// DirectInvoke runs one Front request for sandboxID in the Manager's own
// process. The Front owns any returned output reservation. A non-empty code
// is an RPC error code with its message.
type DirectInvoke func(ctx context.Context, sandboxID, requestID, inputJSON string) (output hostproto.InvokeResult, release func(), code, message string)

var errInvalidFront = errors.New("invalid Front configuration")

// FrontConfig is one sandbox's Front: the Pod network namespace it listens in
// (empty for none) and the Manager call that answers its requests.
type FrontConfig struct {
	Runner    *rolerun.Runner
	SandboxID string
	NetNSPath string
	// NetNS, when not zero, is the identity the file at NetNSPath must have; a
	// Front never listens in any other namespace.
	NetNS  NetNSIdentity
	Invoke DirectInvoke
	// ListenPodHTTP, when set, supplies the listener instead of opening one in
	// NetNSPath; it receives the identity to check, which is zero for a Pod
	// trusted by its name.
	ListenPodHTTP func(sandboxID, netns string, want NetNSIdentity) (net.Listener, error)
	// Listening, when set, is told of the listener while the Front serves; the
	// returned function is called as it stops.
	Listening func(net.Listener) (done func())
	// Ending is called once, as a started Front ends, stopped or by itself, before its
	// listener and connections close. The Front returns only once the channel it
	// returns, unless nil, is closed. It may be called before the Front is ready.
	Ending func(rolerun.Identity) <-chan struct{}
	// Times are those in force: how long the header of a request can take and
	// how long its answer is waited for.
	Times timing.Times
}

// endingListener runs the Front's end before net/http learns that the accepting has failed:
// Serve closes its listener as it returns.
type endingListener struct {
	net.Listener
	end func() <-chan struct{}
}

func (l *endingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		// Every error that net/http does not try again.
		if failure, ok := err.(net.Error); !ok || !failure.Temporary() {
			l.end()
		}
	}
	return conn, err
}

// awaitFrontEnd is a started Front's body after it is ready: it returns nil
// when the Front is stopped (ctx ends), and an error when its HTTP accepting
// ended before that, which is the Front's own end (a Front that accepts
// nothing is not alive). A stop that comes together with the accepting's end
// is a stop.
func awaitFrontEnd(ctx context.Context, accepting <-chan error) error {
	select {
	case <-ctx.Done():
		return nil
	case err := <-accepting:
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("HTTP accepting ended: %w", err)
	}
}

// closeServing closes server and returns once served is closed, that is once
// the accepting has ended. Close closes a listener that Serve has taken; one it
// has not taken yet is closed by Serve itself.
func closeServing(server io.Closer, served <-chan error) {
	_ = server.Close()
	for range served {
	}
}

// StartFront starts a sandbox's Front as a run of the Manager and returns its
// handle once it serves. The listener is opened inside the Pod's network
// namespace by a locked OS thread that returns to its own namespace
// afterwards; requests go to Invoke directly. The run ends when it is stopped,
// or by itself, with an error, when its HTTP accepting ends.
//
// A start that fails or is canceled returns its error as soon as the attempt's
// context ends or the run fails, without waiting for the run. Then the handle
// is nil when no run was reserved, and otherwise names the run, which may
// still be running, marked stopping: the caller settles its end with Stop (the
// Runner's shutdown joins it otherwise) before it reports the Front as ended.
func StartFront(ctx context.Context, cfg FrontConfig) (*rolerun.Handle, error) {
	if cfg.Runner == nil || cfg.Invoke == nil || cfg.Ending == nil || bundle.ValidateID(cfg.SandboxID) != nil ||
		cfg.NetNSPath != "" && !filepath.IsAbs(cfg.NetNSPath) {
		return nil, errInvalidFront
	}
	handle, err := cfg.Runner.Launch(ctx, rolerun.RoleFront, cfg.SandboxID, func(ctx context.Context, identity rolerun.Identity, ready func()) error {
		// end is the one way a Front ends, stopped or by itself, ahead of anything of it
		// that closes.
		end := sync.OnceValue(func() <-chan struct{} { return cfg.Ending(identity) })
		// accepting ends only with the HTTP accepting: a nil channel never
		// receives, so a Front without a listener ends only when it is stopped.
		var accepting <-chan error
		var closing io.Closer
		if cfg.NetNSPath != "" {
			var listener net.Listener
			var err error
			if cfg.ListenPodHTTP != nil {
				listener, err = cfg.ListenPodHTTP(cfg.SandboxID, cfg.NetNSPath, cfg.NetNS)
			} else {
				listener, err = listenInNetNS(cfg.NetNSPath, cfg.NetNS, HTTPPort)
			}
			if err != nil {
				if listener != nil {
					_ = listener.Close()
				}
				return err
			}
			if listener == nil {
				return errors.New("pod HTTP listener is nil")
			}
			socket := newSocket(listener)
			socket.run, socket.end = identity.RunID, end
			if cfg.Listening != nil {
				done := cfg.Listening(socket)
				defer done()
			}
			reporting := &reportingListener{Listener: socket, runs: cfg.Runner, identity: identity, every: acceptReportInterval}
			server, served := serveHTTPWith(&endingListener{Listener: reporting, end: end},
				&httpFront{sandboxID: cfg.SandboxID, direct: cfg.Invoke, answerTime: cfg.Times.HTTPAnswerTime()},
				cfg.Times.ReadHeaderTimeout)
			accepting, closing = served, server
			// The run ends only after the accepting has ended.
			defer closeServing(server, served)
		}
		ready()
		ended := awaitFrontEnd(ctx, accepting)
		// Stopped, or ended by itself, in which case end has run already.
		released := end()
		if closing != nil {
			_ = closing.Close()
		}
		// Not ended by ctx: a run that has ended says that no Host has the socket.
		if released != nil {
			<-released
		}
		return ended
	}, nil)
	if err != nil {
		return nil, err
	}
	if err := handle.WaitReady(ctx); err != nil {
		return handle, err
	}
	return handle, nil
}
