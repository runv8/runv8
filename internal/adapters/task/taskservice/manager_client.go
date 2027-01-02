package taskservice

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// managerWriteTimeout bounds the write of the launcher's one request.
const managerWriteTimeout = time.Second

// ManagerClient is the Manager as the Service calls it: the Manager's
// in-process handle, wrapped by observedManagerClient.
type ManagerClient interface {
	Create(context.Context, api.CreateRequest) (api.Created, error)
	Start(context.Context, api.TaskKey) error
	Stop(context.Context, api.TaskKey, api.StopRequest) error
	AbortCreate(context.Context, string, uint64, string) error
	State(context.Context, api.TaskKey) (api.Snapshot, error)
	Wait(context.Context, api.TaskKey) (api.Exit, error)
	// AwaitTaskGone waits until the Manager has ended the task's record. It
	// asks nothing of the task.
	AwaitTaskGone(context.Context, api.TaskKey) error
	Delete(context.Context, api.TaskKey) error
	FinalizeTask(context.Context, api.TaskKey) error
	LookupTask(context.Context, string) (api.Snapshot, error)
	Stats(context.Context, api.TaskKey) (api.AppStats, error)
	Logs() *logbuf.Buffer[api.TaskKey]
	PublishTaskServiceSocket(context.Context, string, uint64, uint64) error
	BeginTaskServiceSocketRetirement(context.Context) (api.TaskServiceSocketRecord, error)
	BeginTaskServiceSocketRetirementRetained(ctx context.Context, sandboxEnding bool) <-chan api.TaskServiceRetirementOutcome
	ClearTaskServiceSocket(context.Context, api.TaskServiceSocketRecord) error
	TaskServiceContact(context.Context, api.TaskServiceContactRequest) error
	Done() <-chan struct{}
	Close() error
	PodCgroupClient
	logDropSource
}

// managerRPCAttemptKey numbers an AbortCreate sent again on the same flight;
// the call records carry it.
type managerRPCAttemptKey struct{}

// managerRPCSocketCheckKey carries the Service's socket check for diagnostics.
// The Service still decides whether to act on the record it receives.
type managerRPCSocketCheckKey struct{}

type managerRPCDiagnostics struct {
	writer  *diaglog.Writer
	sandbox string
	conn    int64
	summary *managerSummaryCounters
}

type managerSummaryCounters struct {
	connectionsLost atomic.Uint64
}

// bootstrapEnsureTaskService sends one bootstrap request to the selected
// endpoint. placement is the route's (launcherRoute.placement): whether this
// Pod goes through placement, so whether the answer may be "placed".
func bootstrapEnsureTaskService(ctx context.Context, managerSocket, sandboxID, bundleDir string, debug bool, placement bool, assignmentID, generation string, identity *socketIdentity, sent *bool) (api.BootstrapEnsureTaskServiceResponse, error) {
	var response api.BootstrapEnsureTaskServiceResponse
	if err := validateManagerEndpoint(managerSocket, sandboxID); err != nil {
		return response, err
	}
	if !filepath.IsAbs(bundleDir) || filepath.Clean(bundleDir) != bundleDir || len(bundleDir) > 4096 || !utf8.ValidString(bundleDir) {
		return response, errors.New("invalid bootstrap bundle path")
	}
	if identity != nil {
		if err := verifyBootstrapSocket(managerSocket, *identity); err != nil {
			return response, err
		}
	}
	conn, err := dialManager(ctx, managerSocket)
	if err != nil {
		return response, launchError("manager_unreachable", err)
	}
	if identity != nil {
		if err := verifyBootstrapSocket(managerSocket, *identity); err != nil {
			conn.Close()
			return response, err
		}
	}
	request := api.BootstrapEnsureTaskServiceRequest{SandboxID: sandboxID, BundleDir: bundleDir, RuntimeHandler: runtimeHandler(), GatewayAssignmentID: assignmentID, GatewayGeneration: generation}
	if debug {
		request.LogLevel = "debug"
	}
	accept := func() bool {
		return (response.LogLevel == "" || response.LogLevel == "debug") && (response.Placed && placement && identity == nil && response.Address == "" && response.SocketDev == 0 && response.SocketIno == 0 || !response.Placed && filepath.IsAbs(response.Address) && len(response.Address) <= 4096 && utf8.ValidString(response.Address) && !strings.ContainsAny(response.Address, "\x00\r\n"))
	}
	if err := callManagerOnceSent(ctx, conn, api.MethodBootstrapEnsureTaskService, request, &response, accept, sent); err != nil {
		return response, err
	}
	return response, nil
}

func validateManagerEndpoint(socket, sandboxID string) error {
	if err := validateSandboxID(sandboxID); err != nil {
		return err
	}
	if !filepath.IsAbs(socket) || filepath.Clean(socket) != socket || len(socket) > 4096 || !utf8.ValidString(socket) || strings.ContainsRune(socket, 0) {
		return errors.New("invalid manager socket path")
	}
	return nil
}

func dialManager(ctx context.Context, path string) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return (&net.Dialer{}).DialContext(ctx, "unix", path)
}

// callManagerOnce sends the launcher's one request on conn, reads its one
// reply and closes conn. A refusal keeps the Manager's wire code
// (rpcCodeError); a reply that fails to decode or accept is ErrProtocol; a
// connection that ends first returns the read error.
func callManagerOnce(ctx context.Context, conn net.Conn, method string, payload, destination any, accept func() bool) error {
	return callManagerOnceSent(ctx, conn, method, payload, destination, accept, nil)
}

func callManagerOnceSent(ctx context.Context, conn net.Conn, method string, payload, destination any, accept func() bool, sent *bool) error {
	defer conn.Close()
	if ctx == nil {
		ctx = context.Background()
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return fmt.Errorf("create manager RPC nonce: %w", err)
	}
	id := "task-service." + hex.EncodeToString(nonce[:]) + ".1"
	message := api.Message{Version: api.ProtocolVersion, Kind: api.MessageRequest, RequestID: id, Method: method}
	var err error
	if message.Payload, err = json.Marshal(payload); err != nil {
		return err
	}
	frame, err := api.EncodeClientFrame(message)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline := time.Now().Add(managerWriteTimeout)
	if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(deadline) {
		deadline = callerDeadline
	}
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	// The caller's end interrupts the write or the read; registered after the
	// write deadline so that it cannot be overwritten.
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stop()
	for len(frame) > 0 {
		n, err := conn.Write(frame)
		frame = frame[n:]
		if err != nil {
			if callerErr := callerWriteTermination(ctx, err); callerErr != nil {
				return callerErr
			}
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	if sent != nil {
		*sent = true
	}
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		return callerOr(ctx, err)
	}
	body, err := api.ReadReplyFrame(conn)
	if err != nil {
		return callerOr(ctx, err)
	}
	reply, err := api.DecodeClientMessage(body)
	if err != nil {
		return err
	}
	if reply.Kind != api.MessageResponse || reply.RequestID != id {
		return api.ErrProtocol
	}
	if reply.Error != nil {
		remote := api.ErrorFromRPC(reply.Error)
		if reply.Error.Code != "" {
			// Keep the wire code: the launcher reports it and decides on a retry by it.
			return &rpcCodeError{code: reply.Error.Code, err: remote}
		}
		return remote
	}
	if len(reply.Result) == 0 || !json.Valid(reply.Result) || api.DecodeClientResult(reply.Result, destination) != nil || accept != nil && !accept() {
		return api.ErrProtocol
	}
	return nil
}

// callerWriteTermination classifies a write failure against the caller's
// context state and absolute deadline, even when a custom context's Done
// notification has not fired yet.
func callerWriteTermination(ctx context.Context, writeErr error) error {
	if ctx == nil || writeErr == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		if errors.Is(writeErr, err) || isWriteTimeout(writeErr) {
			return err
		}
		return nil
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Now().Before(deadline) || !isWriteTimeout(writeErr) {
		return nil
	}
	return context.DeadlineExceeded
}

func isWriteTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// callerOr is the caller's own end when it caused err, else err.
func callerOr(ctx context.Context, err error) error {
	if callerErr := ctx.Err(); callerErr != nil {
		return callerErr
	}
	return err
}

// snapshotQueuedClient serializes State/LookupTask/Stats calls made by the
// public TaskService. Contact reports also share the raw Snapshot slot and
// wait for it. Other raw callers report overlap as busy; concurrent
// public Wait/State/Connect calls instead queue here, bounded by each
// caller's own context, so overlap never reaches the connection. A forwarded
// call also waits for the connection's slot (api.WithSnapshotSlotWait), which a
// cancelled earlier call holds until the Manager answers it.
type snapshotQueuedClient struct {
	ManagerClient
	gate chan struct{}
}

func queueSnapshotCalls(client ManagerClient) ManagerClient {
	if client == nil {
		return nil
	}
	return &snapshotQueuedClient{ManagerClient: client, gate: make(chan struct{}, 1)}
}

func (c *snapshotQueuedClient) DroppedLogEvents() uint64 {
	return c.ManagerClient.DroppedLogEvents()
}

func (c *snapshotQueuedClient) DeliveredLogEvents() uint64 {
	return c.ManagerClient.DeliveredLogEvents()
}

// snapshotSlot is the hold on the snapshot gate that acquire returns; the zero
// value holds nothing.
type snapshotSlot struct{ gate chan struct{} }

// release gives the gate's token back; it takes the token this slot's acquire
// put in, so it does not wait.
func (s snapshotSlot) release() {
	if s.gate != nil {
		<-s.gate
	}
}

func (c *snapshotQueuedClient) acquire(ctx context.Context) (snapshotSlot, error) {
	select {
	case c.gate <- struct{}{}:
		return snapshotSlot{gate: c.gate}, nil
	case <-ctx.Done():
		return snapshotSlot{}, ctx.Err()
	}
}

func (c *snapshotQueuedClient) State(ctx context.Context, key api.TaskKey) (api.Snapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	slot, err := c.acquire(ctx)
	defer slot.release()
	if err != nil {
		return api.Snapshot{}, err
	}
	return c.ManagerClient.State(api.WithSnapshotSlotWait(ctx), key)
}

func (c *snapshotQueuedClient) LookupTask(ctx context.Context, taskID string) (api.Snapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	slot, err := c.acquire(ctx)
	defer slot.release()
	if err != nil {
		return api.Snapshot{}, err
	}
	return c.ManagerClient.LookupTask(api.WithSnapshotSlotWait(ctx), taskID)
}

func (c *snapshotQueuedClient) Stats(ctx context.Context, key api.TaskKey) (api.AppStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	slot, err := c.acquire(ctx)
	defer slot.release()
	if err != nil {
		return api.AppStats{}, err
	}
	return c.ManagerClient.Stats(api.WithSnapshotSlotWait(ctx), key)
}

func (c *snapshotQueuedClient) ReadPodCgroup(ctx context.Context, key api.TaskKey, operation string) (api.PodCgroupResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	slot, err := c.acquire(ctx)
	defer slot.release()
	if err != nil {
		return api.PodCgroupResult{}, err
	}
	return c.ManagerClient.ReadPodCgroup(api.WithSnapshotSlotWait(ctx), key, operation)
}

// rpcCodeError keeps the Manager's API code with the client's error value.
type rpcCodeError struct {
	code string
	err  error
}

func (e *rpcCodeError) Error() string { return e.err.Error() }
func (e *rpcCodeError) Unwrap() error { return e.err }

// runtimeHandler is the containerd runtime handler that started this launcher,
// read from its executable name containerd-shim-<handler>-v2 (each handler's
// runtime_path names its own copy of the binary).
func runtimeHandler() string {
	name := filepath.Base(os.Args[0])
	if !strings.HasPrefix(name, "containerd-shim-") || !strings.HasSuffix(name, "-v2") {
		return ""
	}
	handler := strings.TrimSuffix(strings.TrimPrefix(name, "containerd-shim-"), "-v2")
	if len(handler) > 63 {
		return ""
	}
	return handler
}
