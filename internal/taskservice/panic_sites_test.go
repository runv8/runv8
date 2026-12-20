package taskservice

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/containerd/containerd/api/runtime/task/v2"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/childtest"
)

// Every case panics on purpose, in a goroutine of its own, while the Service
// holds s.mu: a nil map or a damaged record. A step that runs at the end of the
// request (the task transition's release, the end of the Create's admission)
// takes s.mu again. The process must end, promptly, by itself, with one panic
// whose stack shows the function that held the lock.

// managerThatAborts is a Manager client whose AbortCreate damages the flight it
// aborts (its done channel is gone) and answers; no other method is used.
type managerThatAborts struct {
	ManagerClient
	service *Service
}

func (m managerThatAborts) AbortCreate(context.Context, string, uint64, string) error {
	for _, flight := range m.service.creates {
		flight.done = nil
	}
	return nil
}

func (m managerThatAborts) LookupTask(context.Context, string) (api.Snapshot, error) {
	return api.Snapshot{}, api.ErrUnknownTask
}

func infraBundle() string {
	dir, err := os.MkdirTemp("", "panic-bundle")
	if err != nil {
		panic(err)
	}
	config := `{"ociVersion":"1.0.2","root":{"path":"rootfs"},"process":{"args":["x"]},"annotations":{"io.kubernetes.cri.container-type":"sandbox","io.kubernetes.cri.sandbox-id":"sb"}}`
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(config), 0o600); err != nil {
		panic(err)
	}
	return dir
}

var panicSiteCases = map[string]childtest.Case{
	// Create: createTask writes the flight into a nil map under s.mu; the end of
	// the Create's admission and the transition's release take s.mu.
	"create_end_admission": {Frame: "(*Service).createTask", Run: func() {
		s := &Service{sandboxID: "sb"}
		s.Create(context.Background(), &task.CreateTaskRequest{ID: "t1", Bundle: infraBundle()})
	}},
	// Delete and Shutdown: the abort of a pending Create closes a flight whose
	// record is damaged, under s.mu; the transition's release takes s.mu.
	"delete_abort_pending": {Frame: "(*Service).abortOrIgnorePending", Run: func() {
		s := &Service{sandboxID: "sb", creates: map[string]*createFlight{"t1": {uncertain: true, sequence: 1}}}
		s.manager = managerThatAborts{service: s}
		s.Delete(context.Background(), &task.DeleteRequest{ID: "t1"})
	}},
	"shutdown_abort_pending": {Frame: "(*Service).abortOrIgnorePending", Run: func() {
		s := &Service{sandboxID: "sb", creates: map[string]*createFlight{"t1": {uncertain: true, sequence: 1}}}
		s.manager = managerThatAborts{service: s}
		s.Shutdown(context.Background(), &task.ShutdownRequest{ID: "t1"})
	}},
}

func TestPanicUnderServiceLockEndsTheProcess(t *testing.T) {
	childtest.Child("RUNV8_PANIC_SITE", panicSiteCases)
	childtest.Run(t, "RUNV8_PANIC_SITE", panicSiteCases, panicGuardKills)
}
