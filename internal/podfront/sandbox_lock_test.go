package podfront

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/podcgroup"
)

func keptSandboxLocks(r *Registry) int {
	return reflect.ValueOf(&r.sandboxLocks).Elem().FieldByName("named").Len()
}

// Nothing is kept for a sandbox whose Front was released and forgotten, nor for
// one that was only asked about.
func TestSandboxLocksAreForgotten(t *testing.T) {
	env := newFrontTestEnv(t, localListener)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	identity, err := env.registry.Ensure(ctx, "sandbox", &podcgroup.Target{NetworkNSPath: "/proc/self/ns/net"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.registry.Resolve(ctx, "sandbox"); err != nil {
		t.Fatal(err)
	}
	if _, err := env.registry.Resolve(ctx, "other"); !errors.Is(err, ErrFrontNotFound) {
		t.Fatalf("Resolve: %v", err)
	}
	if err := env.registry.Stop(ctx, "sandbox"); err != nil {
		t.Fatal(err)
	}
	if err := env.registry.Release(ctx, "sandbox"); err != nil {
		t.Fatal(err)
	}
	if err := env.registry.ForgetRetired(ctx, identity); err != nil {
		t.Fatal(err)
	}
	// Join every worker of the Registry: an observer takes the lock when its
	// Front ends.
	env.registry.BeginShutdown()
	if err := env.registry.WaitStopped(ctx); err != nil {
		t.Fatal(err)
	}
	if kept := keptSandboxLocks(env.registry); kept != 0 {
		t.Fatalf("%d sandbox locks kept", kept)
	}
}

// A call for a held sandbox lock ends with the caller's context or with the
// Registry, whether it was waiting yet or not, and says which, without taking
// the holder's lock away.
func TestSandboxLockWaitEnds(t *testing.T) {
	for _, test := range []struct {
		name string
		end  func(cancel context.CancelFunc, r *Registry)
		want error
	}{
		{"the caller leaves", func(cancel context.CancelFunc, _ *Registry) { cancel() }, context.Canceled},
		{"the Registry stops", func(_ context.CancelFunc, r *Registry) { r.BeginShutdown() }, ErrRegistryStopping},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := newFrontTestEnv(t, localListener)
			unlock := env.registry.sandboxLocks.Lock("sandbox")
			ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
			defer cancel()
			ended := make(chan error, 1)
			go func() {
				_, err := env.registry.lockSandboxContext(ctx, "sandbox")
				ended <- err
			}()
			test.end(cancel, env.registry)
			if err := <-ended; !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
			if kept := keptSandboxLocks(env.registry); kept != 1 {
				t.Fatalf("%d sandbox locks while one is held", kept)
			}
			unlock()
			if kept := keptSandboxLocks(env.registry); kept != 0 {
				t.Fatalf("%d sandbox locks kept", kept)
			}
		})
	}
}
