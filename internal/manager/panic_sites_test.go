package manager

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/childtest"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/launchsvc"
	"github.com/runv8/runv8/internal/rolerun"
)

// Every case panics on purpose, in a goroutine of its own, while the code under
// test holds m.mu: a nil map, a nil interface or a damaged record, as a corrupt
// Manager has. A step that runs at the end of the transition (a deferred
// release, a cleanup) takes m.mu again. The process must end, promptly, by
// itself, with one panic whose stack shows the function that held the lock: a
// hang, a normal return or a second panic fails.

// retirementsThatPanic is a retirement server that panics at every method.
type retirementsThatPanic struct{ retirementServer }

func (retirementsThatPanic) belongsTo(*Manager) bool { return true }

// contextThatPanicsUnderLock is the context of a retirement worker whose wait
// takes m.mu and panics while it holds it, as a damaged dependency of the worker
// does: nothing releases the lock on the way out of the panic, so a step of the
// worker that takes m.mu again, in a defer, waits for ever.
type contextThatPanicsUnderLock struct {
	context.Context
	m *Manager
}

func (c contextThatPanicsUnderLock) Done() <-chan struct{} {
	c.m.mu.Lock()
	var damaged map[string]int
	damaged["x"] = 1
	return nil
}

// retirementWorkerWaiting runs the retirement worker of a sandbox's TaskService
// socket whose run has not ended, with a context whose Done panics under m.mu.
func retirementWorkerWaiting() {
	runner, err := rolerun.New("boot", nil)
	if err != nil {
		panic(err)
	}
	handle, err := runner.Start(context.Background(), rolerun.RoleTaskService, "sb", func(ctx context.Context, _ rolerun.Identity, ready func()) error {
		ready()
		<-ctx.Done()
		return nil
	})
	if err != nil {
		panic(err)
	}
	m := &Manager{deps: Dependencies{Runs: runner}}
	socket := TaskServiceSocketRecord{Identity: handle.Identity(), Retiring: true}
	m.finishTaskServiceSocketRetirement(contextThatPanicsUnderLock{context.Background(), m}, retirementsThatPanic{}, "sb", socket, nil, time.Now().Add(time.Minute))
}

// frontsThatRelease also releases the sandbox's Front.
type frontsThatRelease struct{ frontsThatAnswer }

func (frontsThatRelease) Release(context.Context, string) error { return nil }

// assignmentsThatPanic is a Gateway assignment check that panics (the nil
// interface it embeds).
type assignmentsThatPanic struct{ GatewayAssignments }

// childSocketPath is the path of a case's IPC socket, directly in the child's
// temporary directory, which childtest makes for the case and removes. It is
// as short as it can be: a Unix socket path has a low limit.
func childSocketPath() string { return filepath.Join(os.TempDir(), "m.sock") }

// serveWhoseStoppedCheckPanics runs an IPC server whose "stopped" check panics,
// as a damaged server does: the check runs under the server's lock, which is the
// accept loop's gate. One connection makes the loop ask. The server's end
// (Close) takes that lock and waits for the loop, so it must not run before the
// panic has ended the process.
func serveWhoseStoppedCheckPanics() {
	path := childSocketPath()
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		panic(err)
	}
	server := newIPCServerTransport(&Manager{}, listener)
	server.launch = launchsvc.NewServer(server, &server.mu, func() bool {
		var damaged map[string]int
		damaged["x"] = 1
		return false
	}, listener, nil)
	go server.ServeWithReady(context.Background(), nil)
	conn, err := net.Dial("unix", path)
	if err != nil {
		panic(err)
	}
	api.ReadReplyFrame(conn)
	time.Sleep(2 * childtest.Timeout)
}

// deleteDeadOverTheSocket sends one DeleteDead to an IPC server of m, as
// containerd's delete launcher does, and waits for the answer.
func deleteDeadOverTheSocket(m *Manager) {
	path := childSocketPath()
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		panic(err)
	}
	server := newIPCServerTransport(m, listener)
	go server.launch.Serve(context.Background())
	payload, _ := json.Marshal(api.DeleteDeadRequest{
		SandboxID: "sb", TaskID: "t1", GatewayAssignmentID: "a", GatewayGeneration: "g",
		BundleIdentity: api.BundleIdentity{Directory: api.BundleFileIdentity{Inode: 1}, Config: api.BundleFileIdentity{Inode: 2}},
	})
	frame, err := api.EncodeClientFrame(api.Message{Version: api.ProtocolVersion, Kind: api.MessageRequest, RequestID: "r1", Method: api.MethodDeleteDead, Payload: payload})
	if err != nil {
		panic(err)
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		panic(err)
	}
	conn.Write(frame)
	// The connection ends before the answer, whichever way the request ends; the
	// process must not outlive the panic of the request, so wait for it here, for
	// longer than the harness does.
	api.ReadReplyFrame(conn)
	time.Sleep(2 * childtest.Timeout)
}

var panicSiteCases = map[string]childtest.Case{
	// createTask and Delete: the transition's last steps run after a normal return.
	"create_record_task_lock_handed_in": {Frame: "(*createCall).recordTaskLocked", Run: func() {
		m, ctx, request := createFixture(TaskInfra, "tasks")
		m.createTask(ctx, request)
	}},
	"create_reserve_counting": {Frame: "(*createCall).reserveLocked", Run: func() {
		m, ctx, request := createFixture(TaskApp, "groupUsage")
		m.createTask(ctx, request)
	}},
	"create_place_infra_pending_start": {Frame: "(*createCall).placeInfra", Run: func() {
		m, ctx, request := createFixture(TaskInfra, "")
		m.deps.Sandboxes = frontsThatBreakTheRecord(m, FrontIdentity{}, pendingFrontStart{})
		m.createTask(ctx, request)
	}},
	"create_place_infra_fail_create": {Frame: "(*Manager).failCreate", Run: func() {
		m, ctx, request := createFixture(TaskInfra, "")
		m.deps.Sandboxes = frontsThatBreakTheRecord(m, FrontIdentity{}, errors.New("front start failed"))
		m.createTask(ctx, request)
	}},
	"create_place_infra_commit": {Frame: "(*createCall).placeInfra", Run: func() {
		m, ctx, request := createFixture(TaskInfra, "")
		m.deps.Sandboxes = frontsThatBreakTheRecord(m, validFront, nil)
		m.createTask(ctx, request)
	}},
	"create_place_app_join_under_lock": {Frame: "(*createCall).placeApp", Run: func() {
		m, ctx, request := createFixture(TaskApp, "")
		m.createTask(ctx, request)
	}},
	"delete_infra_tail": {Frame: "(*Manager).recordDeleteRequestLocked", Run: func() {
		m, ctx, key := deleteFixture()
		m.Delete(ctx, key)
	}},
	// The deletion worker and the final retirement worker take m.mu in their
	// deferred cleanup (a scan and a record that holds the lock by hand).
	"worker_final_retirement_scan": {Frame: "(*Manager).runFinalSandboxRetirement", Run: func() {
		m := &Manager{
			sandboxLifetimes:    map[string]*sandboxLifetime{"sb": {}},
			taskServiceContacts: map[taskServiceContactKey]*taskServiceContact{{}: nil},
		}
		m.runFinalSandboxRetirement("sb")
	}},
	"worker_finish_requested_tasks": {Frame: "(*Manager).finishRequestedTasks", Run: func() {
		m, _, key := deleteFixture()
		lifetime := m.sandboxLifetimes["sb"]
		m.tombstones = nil
		m.deleteRequests = map[hostproto.TaskKey]deleteRequestRow{key: {SandboxID: "sb"}}
		m.tasks[key].Finalized = true
		m.runSandboxDeletion("sb", lifetime)
	}},
	"worker_retire_final_sandbox": {Frame: "(*Manager).retireFinalSandbox", Run: func() {
		m := &Manager{
			ready:              true,
			retirementIPC:      retirementsThatPanic{},
			sandboxRetirements: map[string]sandboxRetirement{"sb": {SandboxID: "sb", Phase: sandboxRetirementCleanup, Orphan: true}},
			tasks:              map[hostproto.TaskKey]*taskRecord{{}: nil},
		}
		m.runFinalSandboxRetirement("sb")
	}},
	// The retirement worker's last step takes m.mu after a normal return.
	"worker_socket_retirement_wait": {Frame: "(*Manager).retireTaskServiceSocketSteps", Run: retirementWorkerWaiting},
	// The launcher transport closes the connection's call when the request ends:
	// the call takes the Manager's and the server's locks.
	"launch_first_decision": {Frame: "(*Manager).deleteDeadAssignmentMatches", Run: func() {
		m := &Manager{ready: true, cfg: Config{DeadDeleteTimeout: 10 * time.Second}, deps: Dependencies{GatewayAssignments: assignmentsThatPanic{}}}
		deleteDeadOverTheSocket(m)
	}},
	// The server's end takes the lock the accept loop holds when it asks whether
	// the server is stopped.
	"ipc_serve_stopped_check_panics_under_gate": {Frame: "launchsvc.(*Server).admit", Run: serveWhoseStoppedCheckPanics},
	// Stop and FinalizeTask of an infra task hold the sandbox's transition across
	// their holds of m.mu.
	"infra_stop": {Frame: "(*Manager).stopTask", Run: func() {
		m, ctx, key := deleteFixture()
		m.tasks[key].State = StateRunning
		m.Stop(ctx, key, StopRequest{Signal: uint32(syscall.SIGTERM)})
	}},
	"infra_finalize_task": {Frame: "(*Manager).finalizeTaskLocked", Run: func() {
		m, ctx, key := deleteFixture()
		m.deps.Sandboxes = frontsThatRelease{}
		m.tombstones = nil
		m.tasks[key].BundleIdentity = nil // a task of the inline kind: its tombstone is valid
		m.tasks[key].State = StateStopped
		m.FinalizeTask(ctx, key)
	}},
}

func TestPanicUnderManagerLockEndsTheProcess(t *testing.T) {
	childtest.Child("RUNV8_PANIC_SITE", panicSiteCases)
	childtest.Run(t, "RUNV8_PANIC_SITE", panicSiteCases, panicGuardKills)
}
