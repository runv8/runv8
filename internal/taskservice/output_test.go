//go:build linux

package taskservice

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/containerd/containerd/api/runtime/task/v2"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/logbuf"
	"github.com/runv8/runv8/internal/stdio"
)

var outputKey = api.TaskKey{TaskID: "app", Generation: api.Generation{BootID: "boot", OwnerSession: "owner", CreateSequence: 1}}

// outputManager is a Manager client of one app task whose end carries exit.
type outputManager struct {
	ManagerClient
	before      api.Snapshot
	exit        api.Exit
	stateErr    error
	finalizeErr error
}

func (m *outputManager) LookupTask(context.Context, string) (api.Snapshot, error) {
	return m.before, nil
}
func (m *outputManager) Delete(context.Context, api.TaskKey) error       { return nil }
func (m *outputManager) FinalizeTask(context.Context, api.TaskKey) error { return m.finalizeErr }
func (m *outputManager) Wait(context.Context, api.TaskKey) (api.Exit, error) {
	return m.exit, nil
}
func (m *outputManager) State(context.Context, api.TaskKey) (api.Snapshot, error) {
	if m.stateErr != nil {
		return api.Snapshot{}, m.stateErr
	}
	exit := m.exit
	return api.Snapshot{Key: outputKey, State: api.StateStopped, TaskKind: api.TaskApp, Exit: &exit}, nil
}

// outputFIFO is a FIFO in a private root, with a reader, and a sink that
// writes both streams into it.
func outputFIFO(t *testing.T) (*stdio.Sink, *os.File) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "root")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "out")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	reader, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	sink, err := stdio.Open(context.Background(), stdio.Paths{Root: root, Stdout: path, Stderr: path})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	return sink, reader
}

// readAll is what the reader gets up to the end of file: the sink has closed
// its writer.
func readAll(t *testing.T, reader *os.File) string {
	t.Helper()
	if err := reader.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatal(err)
	}
	content, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read the output to its end: %v (got %q)", err, content)
	}
	return string(content)
}

// outputService is a Service with the one published task outputKey.
func outputService(manager ManagerClient, sink *stdio.Sink) *Service {
	entry := &taskEntry{key: outputKey, sink: sink, drops: &entryDrops{}}
	return &Service{
		manager: manager, sandboxID: "sb",
		tasks:             map[string]*taskEntry{outputKey.TaskID: entry},
		byKey:             map[api.TaskKey]*taskEntry{outputKey: entry},
		outputGrace:       outputExitGrace,
		outputDrainBudget: outputDrainBudget,
	}
}

// Whatever order containerd's calls come in, the records after the last one
// that reached the sink are reported, once, from the exit's last number.
func TestTailLossIsReportedWhateverComesFirst(t *testing.T) {
	remove := func(s *Service) error {
		_, err := s.Delete(context.Background(), &task.DeleteRequest{ID: outputKey.TaskID})
		return err
	}
	shutdown := func(s *Service) error {
		_, err := s.Shutdown(context.Background(), &task.ShutdownRequest{ID: outputKey.TaskID})
		return err
	}
	state := func(s *Service) error {
		_, err := s.State(context.Background(), &task.StateRequest{ID: outputKey.TaskID})
		return err
	}
	wait := func(s *Service) error {
		_, err := s.Wait(context.Background(), &task.WaitRequest{ID: outputKey.TaskID})
		return err
	}
	last := uint64(3)
	for _, test := range []struct {
		name  string
		calls []func(*Service) error
	}{
		{"delete", []func(*Service) error{remove}},
		{"shutdown", []func(*Service) error{shutdown}},
		{"state then delete", []func(*Service) error{state, remove}},
		{"wait then delete", []func(*Service) error{wait, remove}},
		{"delete then shutdown", []func(*Service) error{remove, shutdown}},
	} {
		t.Run(test.name, func(t *testing.T) {
			sink, reader := outputFIFO(t)
			manager := &outputManager{
				before: api.Snapshot{Key: outputKey, State: api.StateStopped, TaskKind: api.TaskApp},
				exit:   api.Exit{Confirmed: true, ExitedAt: time.Now(), LogSeq: &last},
			}
			service := outputService(manager, sink)
			if err := sink.Write(stdio.LogEvent{Level: api.LogStdout, Seq: 1, Message: "one"}); err != nil {
				t.Fatal(err)
			}
			for _, call := range test.calls {
				if err := call(service); err != nil {
					t.Fatal(err)
				}
			}
			if got, want := readAll(t, reader), "one\n[runv8] dropped=2\n"; got != want {
				t.Fatalf("output = %q, want %q", got, want)
			}
		})
	}
}

// A Delete whose State fails still ends the outputs: with the last number of
// the exit seen before it, when there was one.
func TestDeleteWithoutItsStateStillEndsTheOutputs(t *testing.T) {
	last := uint64(3)
	exit := api.Exit{Confirmed: true, ExitedAt: time.Now(), LogSeq: &last}
	for _, test := range []struct {
		name string
		seen *api.Exit
		want string
	}{
		{"no exit seen", nil, "one\n"},
		{"exit seen before", &exit, "one\n[runv8] dropped=2\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			sink, reader := outputFIFO(t)
			service := outputService(&outputManager{
				before:   api.Snapshot{Key: outputKey, State: api.StateStopped, TaskKind: api.TaskApp, Exit: test.seen},
				stateErr: errors.New("state failed"),
			}, sink)
			if err := sink.Write(stdio.LogEvent{Level: api.LogStdout, Seq: 1, Message: "one"}); err != nil {
				t.Fatal(err)
			}
			if _, err := service.Delete(context.Background(), &task.DeleteRequest{ID: outputKey.TaskID}); err == nil {
				t.Fatal("Delete succeeded without a State")
			}
			if got := readAll(t, reader); got != test.want {
				t.Fatalf("output = %q, want %q", got, test.want)
			}
		})
	}
}

// A Shutdown that deleted the task and cannot finalize it ends the outputs all
// the same: nothing else may come to end them.
func TestShutdownThatCannotFinalizeStillEndsTheOutputs(t *testing.T) {
	sink, reader := outputFIFO(t)
	last := uint64(3)
	service := outputService(&outputManager{
		before:      api.Snapshot{Key: outputKey, State: api.StateStopped, TaskKind: api.TaskApp},
		exit:        api.Exit{Confirmed: true, ExitedAt: time.Now(), LogSeq: &last},
		finalizeErr: errors.New("finalize failed"),
	}, sink)
	if err := sink.Write(stdio.LogEvent{Level: api.LogStdout, Seq: 1, Message: "one"}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Shutdown(context.Background(), &task.ShutdownRequest{ID: outputKey.TaskID}); err == nil {
		t.Fatal("Shutdown succeeded without finalizing the task")
	}
	if got, want := readAll(t, reader), "one\n[runv8] dropped=2\n"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}

// failedStartManager fails a Start of a task that logged before it exited.
type failedStartManager struct {
	*outputManager
	log func()
}

func (m failedStartManager) Start(context.Context, api.TaskKey) error {
	m.log()
	return api.ErrFailedPrecondition
}

// containerd closes its end of an output as soon as a Start fails, without
// reading it to its end: a failed Start answers only once the outputs of its
// exited task have ended.
func TestFailedStartAnswersAfterItsOutputEnds(t *testing.T) {
	sink, reader := outputFIFO(t)
	last := uint64(1)
	service := outputService(failedStartManager{
		outputManager: &outputManager{
			before: api.Snapshot{Key: outputKey, State: api.StateCreated, TaskKind: api.TaskApp},
			exit:   api.Exit{Code: 1, Confirmed: true, ExitedAt: time.Now(), LogSeq: &last},
		},
		log: func() {
			if err := sink.Write(stdio.LogEvent{Level: api.LogStderr, Seq: 1, Message: "one"}); err != nil {
				t.Error(err)
			}
		},
	}, sink)
	// The test is the forwarder: it holds the finishing at its barrier. The
	// long budget keeps the finishing, and the Start's wait, from running out
	// while it is held.
	service.outputBarriers = make(chan *outputBarrier)
	service.forwardDone = make(chan struct{})
	service.outputDrainBudget = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// answered says whether the outputs had ended when the Start answered.
	answered := make(chan bool, 1)
	go func() {
		if _, err := service.Start(ctx, &task.StartRequest{ID: outputKey.TaskID}); err == nil {
			t.Error("the Start succeeded")
		}
		select {
		case <-sink.Done():
			answered <- true
		default:
			answered <- false
		}
	}()
	var barrier *outputBarrier
	select {
	case barrier = <-service.outputBarriers:
	case <-answered:
		t.Fatal("the Start answered without ending the outputs")
	case <-time.After(30 * time.Second):
		t.Fatal("the outputs are not being ended")
	}
	// A Start that waits cannot answer here, however long this looks.
	select {
	case <-answered:
		t.Fatal("the Start answered while the outputs were being ended")
	case <-time.After(10 * time.Millisecond):
	}
	// The forwarder has returned: no barrier is waited for after this one.
	close(service.forwardDone)
	close(barrier.released)
	select {
	case ended := <-answered:
		if !ended {
			t.Fatal("the Start answered before the outputs had ended")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the Start does not answer")
	}
	if got, want := readAll(t, reader), "one\n"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}

// startingManager answers a Create as if the task had been started before the
// Create returned: its records arrive while the Create is still pending.
type startingManager struct {
	ManagerClient
	t       *testing.T
	service *Service
	reader  *os.File
}

func (m *startingManager) Create(_ context.Context, request api.CreateRequest) (api.Generation, error) {
	key := api.TaskKey{TaskID: request.TaskID, Generation: api.Generation{BootID: "boot", OwnerSession: request.OwnerSession, CreateSequence: request.CreateSequence}}
	other := key
	other.Generation.CreateSequence++
	m.service.routeLog(logbuf.Item[api.TaskKey]{Key: other, Seq: 1, Message: "not this task's"})
	m.service.routeLog(logbuf.Item[api.TaskKey]{Key: key, Seq: 1, Message: "early"})
	if err := m.reader.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		m.t.Error(err)
	}
	buffer := make([]byte, 128)
	n, err := m.reader.Read(buffer)
	if got := string(buffer[:n]); got != "early\n" {
		m.t.Errorf("output during the Create = %q (%v), want %q", got, err, "early\n")
	}
	return api.Generation{}, errors.New("end the Create here")
}

func (m *startingManager) AbortCreate(context.Context, string, uint64, string) error { return nil }

// A record that arrives before its task's Create published the entry goes to
// the sink the Create opened.
func TestRecordsBeforeTheCreateReturnsReachTheOutput(t *testing.T) {
	root := filepath.Join(t.TempDir(), "root")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "out")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	reader, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	manager := &startingManager{t: t, reader: reader}
	service := &Service{
		manager: manager, sandboxID: "sb", ctx: context.Background(),
		owner: api.OwnerRegistration{Session: "owner"}, stdioRoots: []string{root},
		creates: map[string]*createFlight{},
	}
	manager.service = service
	if _, err := service.createTask(context.Background(), "app", "", nil, bundleDirectoryIdentity{}, bundle.Bundle{}, api.TaskApp, path, path, "fingerprint"); err == nil {
		t.Fatal("the Create succeeded")
	}
}

// A Delete whose caller leaves while the outputs are being finished stops
// waiting and ends nothing: the records still on their way reach the output,
// which ends after them.
func TestCanceledDeleteLeavesTheOutputsToTheirFinishing(t *testing.T) {
	sink, reader := outputFIFO(t)
	last := uint64(2)
	service := outputService(&outputManager{
		before: api.Snapshot{Key: outputKey, State: api.StateStopped, TaskKind: api.TaskApp},
		exit:   api.Exit{Confirmed: true, ExitedAt: time.Now(), LogSeq: &last},
	}, sink)
	// The test is the forwarder: it holds the finishing at its barrier. The
	// long budget keeps the finishing from running out while it is held.
	service.outputBarriers = make(chan *outputBarrier)
	service.forwardDone = make(chan struct{})
	service.outputDrainBudget = time.Hour
	if err := sink.Write(stdio.LogEvent{Level: api.LogStdout, Seq: 1, Message: "one"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	deleted := make(chan error, 1)
	go func() {
		_, err := service.Delete(ctx, &task.DeleteRequest{ID: outputKey.TaskID})
		deleted <- err
	}()
	barrier := <-service.outputBarriers
	cancel()
	if err := <-deleted; err != nil {
		t.Fatal(err)
	}
	service.routeLog(logbuf.Item[api.TaskKey]{Key: outputKey, Seq: 2, Message: "two"})
	// The forwarder has returned: no barrier is waited for after this one.
	close(service.forwardDone)
	close(barrier.released)
	if got, want := readAll(t, reader), "one\ntwo\n"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}
