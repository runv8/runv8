package podfront

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/podcgroup"
	"github.com/runv8/runv8/internal/rolerun"
)

// failingListener is a listener whose accepting fails for good once fail is
// closed. Until then it waits, so the Front is up (and Ensure has returned)
// before the failure.
type failingListener struct {
	net.Listener
	err  error
	fail <-chan struct{}
	stop chan struct{}
	once *sync.Once
}

func (l failingListener) Accept() (net.Conn, error) {
	select {
	case <-l.fail:
		return nil, l.err
	case <-l.stop:
		return nil, net.ErrClosed
	}
}

func (l failingListener) Close() error {
	l.once.Do(func() { close(l.stop) })
	return l.Listener.Close()
}

func TestAwaitFrontEnd(t *testing.T) {
	failed := make(chan error, 1)
	failed <- errors.New("accept failed")
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, test := range []struct {
		name      string
		ctx       context.Context
		accepting <-chan error
		wantErr   bool
	}{
		{"the accepting ended while the Front runs", context.Background(), failed, true},
		{"the Front is stopped", cancelled, make(chan error), false},
		{"the Front is stopped as the accepting ends", cancelled, func() <-chan error {
			ended := make(chan error, 1)
			ended <- errors.New("accept failed")
			return ended
		}(), false},
		{"a Front without a listener is stopped", cancelled, nil, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() { done <- awaitFrontEnd(test.ctx, test.accepting) }()
			select {
			case err := <-done:
				if (err != nil) != test.wantErr {
					t.Fatalf("error = %v, want error %v", err, test.wantErr)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the Front did not end")
			}
		})
	}
	t.Run("a Front without a listener runs until it is stopped", func(t *testing.T) {
		ctx, stop := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- awaitFrontEnd(ctx, nil) }()
		select {
		case err := <-done:
			t.Fatalf("ended by itself: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		stop()
		if err := <-done; err != nil {
			t.Fatalf("stopped with %v", err)
		}
	})
}

type frontTestEnv struct {
	registry *Registry
	runs     *rolerun.Runner
	listener func() net.Listener // the listener the Front was given
	failures chan FrontIdentity
}

// newFrontTestEnv has a Registry whose Fronts listen on listen's result.
func newFrontTestEnv(t *testing.T, listen func() (net.Listener, error)) *frontTestEnv {
	t.Helper()
	runs, err := rolerun.New("boot", nil)
	if err != nil {
		t.Fatal(err)
	}
	life, cancel := context.WithCancel(context.Background())
	var mu sync.Mutex
	var given net.Listener
	registry, err := NewRegistry(RegistryConfig{ManagerBootID: "boot"}, RegistryDependencies{
		Runs:            runs,
		LifetimeContext: life,
		ListenPodHTTP: func(string, string, NetNSIdentity) (net.Listener, error) {
			l, err := listen()
			mu.Lock()
			given = l
			mu.Unlock()
			return l, err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	env := &frontTestEnv{registry: registry, runs: runs, failures: make(chan FrontIdentity, 4)}
	env.listener = func() net.Listener {
		mu.Lock()
		defer mu.Unlock()
		return given
	}
	if err := registry.SetFailureHandler(func(_ context.Context, identity FrontIdentity) error {
		env.failures <- identity
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := registry.SetInvoke(func(context.Context, string, string, string) (json.RawMessage, string, string) {
		return json.RawMessage(`{}`), "", ""
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		ctx, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		_ = registry.WaitStopped(ctx)
	})
	return env
}

func localListener() (net.Listener, error) { return net.Listen("tcp", "127.0.0.1:0") }

// closeSignal is a server whose Close is seen as the closing of the channel.
type closeSignal chan struct{}

func (c closeSignal) Close() error { close(c); return nil }

// A Front's end closes its server and returns only once the accepting has ended,
// which for a listener that Serve has not taken yet is after the close. A
// second value is taken only by an end that reads on until the channel is closed.
func TestCloseServingWaitsForTheAccepting(t *testing.T) {
	closed, served, returned := make(closeSignal), make(chan error), make(chan struct{})
	go func() {
		closeServing(closed, served)
		close(returned)
	}()
	bound := time.After(5 * time.Second)
	select {
	case <-closed:
	case <-bound:
		t.Fatal("the server was not closed")
	}
	for range 2 {
		select {
		case served <- http.ErrServerClosed:
		case <-returned:
			t.Fatal("returned before the accepting ended")
		case <-bound:
			t.Fatal("the result of the accepting is not taken")
		}
	}
	close(served)
	select {
	case <-returned:
	case <-bound:
		t.Fatal("did not return after the accepting ended")
	}
}

// A Front whose accepting ends is a Front that ended on its own: its run is
// ended and the Registry reports its loss. A stopped Front is not reported.
func TestFrontAcceptingEnd(t *testing.T) {
	pod := &podcgroup.Target{NetworkNSPath: "/proc/self/ns/net"}
	acceptFails := make(chan struct{})
	for _, test := range []struct {
		name     string
		listen   func() (net.Listener, error)
		act      func(env *frontTestEnv, identity FrontIdentity)
		wantLost bool
	}{
		{"the listening socket is closed from outside", localListener,
			func(env *frontTestEnv, _ FrontIdentity) { _ = env.listener().Close() }, true},
		{"the accepting fails for good", func() (net.Listener, error) {
			l, err := localListener()
			return failingListener{Listener: l, err: errors.New("the socket is not listening"),
				fail: acceptFails, stop: make(chan struct{}), once: new(sync.Once)}, err
		}, func(*frontTestEnv, FrontIdentity) { close(acceptFails) }, true},
		{"the Front is stopped", localListener,
			func(env *frontTestEnv, identity FrontIdentity) {
				if err := env.registry.Stop(context.Background(), identity.SubjectID); err != nil {
					t.Errorf("Stop: %v", err)
				}
			}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := newFrontTestEnv(t, test.listen)
			identity, err := env.registry.Ensure(context.Background(), "sandbox", pod)
			if err != nil {
				t.Fatal(err)
			}
			test.act(env, identity)
			if test.wantLost {
				select {
				case lost := <-env.failures:
					if lost != identity {
						t.Fatalf("lost %v, want %v", lost, identity)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("the loss of the Front was not reported")
				}
				if _, ended := env.runs.Ended(identity); !ended {
					t.Fatal("the Front's run has not ended")
				}
				if current, _ := env.registry.loadFront("sandbox"); current.State != frontStateFencedUnexpected {
					t.Fatalf("state %q, want %q", current.State, frontStateFencedUnexpected)
				}
				return
			}
			if _, ended := env.runs.Ended(identity); !ended {
				t.Fatal("the stopped Front's run has not ended")
			}
			select {
			case lost := <-env.failures:
				t.Fatalf("a stop was reported as the loss of %v", lost)
			case <-time.After(300 * time.Millisecond):
			}
		})
	}
}
