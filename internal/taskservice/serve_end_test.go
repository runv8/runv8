package taskservice

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/containerd/ttrpc"
)

// The run of a TaskService does not end while its accepting goes on: however
// it ends, it waits for Serve's result, and reports the failure that result
// holds. A listener that was closed for the end is not a failure.
func TestTaskServiceEndWaitsForServe(t *testing.T) {
	failure := errors.New("accept failed")
	for _, test := range []struct {
		name   string
		result error
		want   error
	}{
		{"accepting failed", failure, failure},
		{"the server was closed", ttrpc.ErrServerClosed, nil},
		{"the listener was closed", net.ErrClosed, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			server, err := ttrpc.NewServer()
			if err != nil {
				t.Fatal(err)
			}
			listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(t.TempDir(), "s"), Net: "unix"})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			service := &Service{clientGone: make(chan struct{}), retire: make(chan struct{}, 1)}
			stopped, stop := context.WithCancel(context.Background())
			stop()
			// Unbuffered: the result can be sent only while the end waits for it.
			serveResult := make(chan error)
			done := make(chan error, 1)
			go func() {
				done <- awaitManagedTaskService(stopped, service, listener, socketIdentity{}, server, serveResult)
			}()
			// Accepting fails once the end has closed the listener: from then
			// on the end has taken the stop, and only Serve's result is left.
			if err := listener.SetDeadline(time.Now().Add(5 * time.Second)); err != nil && !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
			if _, err := listener.Accept(); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("the listener was not closed: %v", err)
			}
			// The second value is taken only by an end that reads on until the
			// channel is closed.
			for _, result := range []error{test.result, ttrpc.ErrServerClosed} {
				select {
				case serveResult <- result:
				case err := <-done:
					t.Fatalf("ended before Serve returned: %v", err)
				case <-time.After(5 * time.Second):
					t.Fatal("the result of Serve is not taken")
				}
			}
			close(serveResult)
			select {
			case err := <-done:
				if test.want == nil && err != nil || test.want != nil && !errors.Is(err, test.want) {
					t.Fatalf("end = %v, want %v", err, test.want)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the TaskService did not end")
			}
		})
	}
}
