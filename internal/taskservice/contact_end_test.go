package taskservice

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/runv8/runv8/internal/api"
)

type endedManagerClient struct {
	ManagerClient
	done chan struct{}
}

func (c endedManagerClient) TaskServiceContact(context.Context, api.TaskServiceContactRequest) error {
	return net.ErrClosed
}
func (c endedManagerClient) Done() <-chan struct{} { return c.done }
func (c endedManagerClient) Close() error          { return nil }

// A disconnect that cannot be reported because the Manager's session had ended
// before is the Manager's end, not a failure of the TaskService, also while the
// session's last events are still being forwarded. One that finds the session
// open is a failure.
func TestDisconnectAfterTheManagerSessionEnded(t *testing.T) {
	client := endedManagerClient{done: make(chan struct{})}
	contacts := newManagedTaskContacts(client)
	contacts.service = &Service{clientGone: make(chan struct{})}
	if err := contacts.report("live", "disconnect", 0); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("disconnect in a live session = %v, want %v", err, net.ErrClosed)
	}
	close(client.done)
	if err := contacts.report("ended", "disconnect", 0); err != nil {
		t.Fatalf("disconnect after the session ended = %v", err)
	}
}
