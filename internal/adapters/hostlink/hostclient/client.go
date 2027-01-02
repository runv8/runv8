package hostclient

import (
	"container/heap"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/runv8/runv8/internal/adapters/hostlink/grant"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
	"github.com/runv8/runv8/internal/adapters/settings/timing"
)

// MaxPendingRequests is how many seats each stream has, the control stream
// (Prepare, End, Forget, Stats) and the invoke stream (Initialize, Invoke)
// apart, matching the requests the Host keeps in flight on each of its
// connections, which leaves one more for the client's Check (check.go), that
// takes no seat: Invokes that fill their stream do not keep a control call
// from being written. On the invoke stream Invokes take at most
// MaxPendingRequests-InitializeSeats seats, and their inputs come to at most
// MaxPendingInputBytes. A task's Invoke is admitted only while what the task
// then holds, of seats and of input bytes, is no more than what is free of
// each: a task that holds none is admitted while there is room for it, and
// tasks whose calls are not answered leave room for the others. An Initialize
// without a seat, or behind another waiting Initialize, stays pending without
// a seat; freed seats go to the waiting Initializes oldest first, and while
// any waits no Invoke is admitted. A refused call is never written. Waiting
// does not extend an Initialize's wire deadline nor start its answer clock.
// An Initialize observed at or past its wire deadline before the writer takes
// it is withdrawn as NotWritten (ErrDeadlineBeforeWrite); taking the request
// commits the writer to completing its frame or failing the stream. Only an
// Initialize that waited has a timer for its deadline; one seated at once is
// checked when the writer takes it. The Manager asks at most one Initialize
// per task generation, so its tasks bound the Initializes waiting.
const MaxPendingRequests = 4096

// InitializeSeats is how many of the invoke stream's seats Invokes leave to
// Initializes.
const InitializeSeats = 32

// MaxPendingInputBytes is how many bytes of input the pending Invokes carry at
// most. The Host holds the input of an Invoke that waits for its worker
// outside its heaps' limits, so the inputs are bounded apart from their number.
const MaxPendingInputBytes = 224 << 20

// MaxUnappliedOutputBytes is how many bytes of Invoke output the client holds at
// most in results whose applier has not returned: answers are read whether or
// not appliers get on. A success answer to an Invoke takes room only while what
// its task then holds is no more than what is free; one there is no room for is
// dropped, and its call alone gets too_large, as from a Host that had no room
// for it.
const MaxUnappliedOutputBytes = 224 << 20

// recentRequestIDs is how many ended calls' IDs are kept, to refuse a caller's
// ID used again soon and to ignore a response repeated soon. A written call
// ends only with its response or its stream, so this does not have to cover
// the calls in flight.
const recentRequestIDs = 512

var (
	ErrConnectionClosed   = errors.New("host client is closed")
	ErrConnectionLost     = errors.New("host connection lost")
	ErrTooManyPending     = errors.New("host client pending request limit reached")
	ErrDuplicateRequestID = errors.New("duplicate request_id")
	ErrEventBackpressure  = errors.New("host event consumer is too slow to retain DestroyAck")
	ErrProtocolViolation  = errors.New("host protocol violation")
	ErrUnknownResponseID  = errors.New("response has no matching request")
	ErrRequestIDExhausted = errors.New("host request ID sequence exhausted")
	// ErrNotSent marks a call whose request was never written: the Host saw
	// nothing of it.
	ErrNotSent = errors.New("host request was not sent")
	// ErrCallOverdue marks a connection failed because a request written on
	// it was not answered within its time (answerWithin; a Check: within the
	// check interval), as answerReader counts it, or because a Check was
	// answered that a call the Host accepted itself is overdue. It comes
	// wrapped with ErrConnectionLost.
	ErrCallOverdue = errors.New("host request was not answered in time")
	// ErrDeadlineBeforeWrite marks an Initialize never written because its
	// wire deadline came first, while it waited for a seat or for the
	// writer: the Host saw nothing of it.
	ErrDeadlineBeforeWrite = errors.New("host request's deadline passed before it was written")
	// ErrHostRefused marks a call refused before anything of it was written
	// because its Host is ending or has failed: here an Invoke asked of a
	// banned client, and in hostpool a call its gate refused.
	ErrHostRefused = errors.New("host call refused: the Host incarnation is ending or its transport failed")
)

// Outcome is how a call ended. Every call ends in exactly one.
type Outcome uint8

const (
	// Answered: the reader read the Host's answer, a success or an error
	// (with or without a receipt).
	Answered Outcome = iota + 1
	// NotWritten: the request was never written and the Host saw nothing of
	// it. It was refused at admission (closed client, failed stream, no
	// seat for a call that does not wait, invalid request), or its write
	// could not be queued, its caller's context ended, an Initialize's
	// deadline passed, its stream failed or the client closed before the
	// writer took it.
	NotWritten
	// StreamFailed: the request's write had begun, and its stream failed
	// unexpectedly before its answer was read: lost, broke the protocol,
	// failed a write, or left a request overdue.
	StreamFailed
	// Closed: the request's write had begun, and the client's own Close
	// ended its stream before its answer was read.
	Closed
)

// Result is a call's one result.
type Result struct {
	Outcome Outcome
	// Response is the answer when Outcome is Answered, its RequestID the
	// caller's. A success answer to an Invoke comes without its Result, which
	// is bytes of the frame read, or as the error too_large when there was no
	// room for its output (MaxUnappliedOutputBytes).
	Response hostproto.Response
	// Decoded is what hostproto.DecodeResult made of a success answer's
	// result, which the reader decodes to check it: an applier need not decode
	// it again. Nil for every other result.
	Decoded any
	// Cause is why the call ended without an answer.
	Cause error
}

// Err is the error r stands for, as host_call.done records it: nil for an
// answer (the Host's error answer is in Response), Cause joined with
// ErrNotSent for a request never written, and Cause otherwise.
func (r Result) Err() error {
	switch r.Outcome {
	case Answered:
		return nil
	case NotWritten:
		if errors.Is(r.Cause, ErrNotSent) {
			return r.Cause
		}
		return errors.Join(ErrNotSent, r.Cause)
	default:
		return r.Cause
	}
}

// An Applier receives a call's Result, exactly once per call. Every applier
// runs on the client's apply goroutine, one at a time, in the order the
// results were queued: an admitted call's in the hold that resolves it, so
// admitted calls are applied in the order they were resolved; a refusal at
// admission when the refusing caller queues it, which may be after other
// results queued since its refusal was decided. Never on the goroutine that
// called, nor on a stream's reader or writer, so an applier may take locks
// its caller held, and one that waits delays only the appliers after it,
// not the reading of answers or the clock. An applier must not call Close,
// nor wait for another call's result, which is applied after it.
// Close returns after the applier of every call the client admitted before
// it has returned; the applier of a refusal that raced Close may run after.
type Applier func(Result)

// queuedApply is one result waiting for its applier.
type queuedApply struct {
	apply  Applier
	result Result
	// held is the call whose output's room is given back once apply returns;
	// nil when the result holds none.
	held *Call
}

type Client struct {
	hostCalls HostCallLog
	// times are those in force, of which the client reads the ones of the watch
	// on its Host; never changed after newClient.
	times   timing.Times
	control *stream
	invoke  *stream

	mu                sync.Mutex
	pending           map[string]*Call
	activeCallerIDs   map[string]string
	recentCallerIDs   map[string]struct{}
	recentCallerOrder []string
	recentWireIDs     map[string]struct{}
	recentWireOrder   []string
	sessionID         string
	sequence          atomic.Uint64
	closed            bool
	roadOpened        bool // under mu: the road was made
	// grants is the table of words this Host reads, nil until asked for; banned is that no
	// word of it may count any more, also when it is made later, and that no further Invoke
	// is admitted. Both under mu. banSignal is closed in the hold that sets banned.
	grants    *grant.Table
	banned    bool
	banSignal chan struct{}

	// The apply queue, under applyMu (taken after mu when both are held):
	// results in the order their calls were resolved, run by one goroutine
	// that is started when the queue becomes nonempty and ends when it is
	// empty again (applyIdle is signalled then). The client does not bound
	// its length: the callers' own count of their calls does. The Invoke
	// outputs in it are bounded apart (MaxUnappliedOutputBytes).
	applyMu      sync.Mutex
	applyIdle    *sync.Cond
	applyQueue   []queuedApply
	applyRunning bool

	events               chan hostproto.Event
	transportFailure     chan struct{}
	transportFailureOnce sync.Once
	done                 chan struct{}
	closeOnce            sync.Once
	workers              sync.WaitGroup

	logs     *logbuf.Buffer[hostproto.TaskKey]
	logAdmit atomic.Pointer[LogAdmit]
}

type stream struct {
	conn net.Conn
	// writes holds the requests the writer has not taken, under Client.mu;
	// ready, of room one, has a value when writes was added to since the
	// writer last found it empty.
	writes   writeQueue
	ready    chan struct{}
	done     chan struct{}
	failOnce sync.Once
	errMu    sync.RWMutex
	err      error
	// pending counts the calls admitted on this stream and not yet resolved,
	// but for a Check and those waiting, under Client.mu; waiting holds the
	// writes of the Initializes waiting for a seat, the longest waiting
	// first; invokes counts the Invokes among the pending calls, inputBytes
	// their inputs' bytes, outputBytes the bytes of the outputs not yet
	// applied, and taskInvokes all three by task, with no entry for a task
	// that has none of them; written holds the pending calls whose request was
	// written, the one due first at its head.
	pending     int
	invokes     int
	inputBytes  int
	outputBytes int
	taskInvokes map[hostproto.TaskKey]heldInvokes
	waiting     []writeRequest
	written     dueCalls
}

// heldInvokes is what one task's Invokes hold: its pending ones, and the
// outputs of those answered and not yet applied.
type heldInvokes struct {
	calls       int
	inputBytes  int
	outputBytes int
}

// dueCalls is a heap of calls by their due, so that the read deadline is found
// without looking at every pending call.
type dueCalls []*Call

// dueBy reports whether any of the calls is due by t.
func (d dueCalls) dueBy(t time.Time) bool { return len(d) > 0 && !d[0].due.After(t) }

func (d dueCalls) Len() int           { return len(d) }
func (d dueCalls) Less(i, j int) bool { return d[i].due.Before(d[j].due) }
func (d dueCalls) Swap(i, j int) {
	d[i], d[j] = d[j], d[i]
	d[i].dueIndex, d[j].dueIndex = i, j
}

func (d *dueCalls) Push(x any) {
	call := x.(*Call)
	call.dueIndex = len(*d)
	*d = append(*d, call)
}

func (d *dueCalls) Pop() any {
	calls := *d
	last := len(calls) - 1
	call := calls[last]
	calls[last] = nil
	*d = calls[:last]
	return call
}

// A Call is one admitted request. It stays in Client.pending from its
// admission until it is resolved, also after its caller stopped waiting:
// once its request is written the Host owes the answer, and a waiting
// Initialize is pending in the client alone. It holds one of its stream's
// MaxPendingRequests seats while it is pending, but for a Check, which takes
// none, and an Initialize while it waits for a seat. Its removal from pending
// under Client.mu is its resolution: whoever removes it (the reader with its
// answer, the failure or close of its stream, or the withdrawal of a request
// not yet written) queues its Result for its applier in the same hold, so no
// call is resolved twice and none is left unresolved. A seat it frees is given
// to a waiting Initialize only after its Result is queued.
type Call struct {
	client          *Client
	stream          *stream
	method          hostproto.Method
	taskKey         hostproto.TaskKey
	wireRequestID   string
	callerRequestID string
	// wireDeadline is an Initialize's or Invoke's deadline from its payload;
	// zero for a control call.
	wireDeadline time.Time
	// inputSize is an Invoke's input's length in bytes; zero for other calls.
	inputSize int
	// outputSize is the room an Invoke's output took when it was answered,
	// set under Client.mu; zero for a call that took none.
	outputSize int
	// due is when the judgement of the written request's answer may begin
	// (answerReader), one check interval before its time to be answered ends,
	// on the monotonic clock, set under Client.mu once the write completed;
	// zero before. dueIndex is then the call's place in its stream's written.
	due      time.Time
	dueIndex int
	apply    Applier
	// logCtx is the context the call's host_call.done is recorded with, when
	// its result is applied; started is when it was asked.
	logCtx  context.Context
	started time.Time
	// stopWatch stops the watch of the caller's context, set under
	// Client.mu with the call's admission, before the request is queued;
	// nil when the context cannot end. The call's resolution stops it.
	stopWatch func() bool
	// write is the request's write state: writeQueued -> writeWriting
	// (writer, by compare-and-swap, before it writes) -> writeWritten
	// (writer, stored after it); writeQueued -> writeWithdrawn (by
	// compare-and-swap, before the writer took it: the caller's context, an
	// Initialize's deadline, a stream failure or Close).
	write atomic.Uint32
	// place is the request's place in its stream's writes, set under
	// Client.mu when it is queued; zero before.
	place uint64
	// waiting is set, under Client.mu, while an admitted Initialize waits
	// for a seat on its stream.
	waiting bool
	// stopExpiry stops the timer that withdraws a waiting Initialize at its
	// wire deadline, set under Client.mu when it starts to wait; nil for a
	// call that never waited. The call's resolution stops it.
	stopExpiry func() bool
}

const (
	writeQueued uint32 = iota
	writeWriting
	writeWritten
	writeWithdrawn
)

// Values of host_call.done's write field.
const (
	writeObservedWritten    = "written"
	writeObservedNotWritten = "not_written"
	writeObservedUnknown    = "unknown"
)

// writeObservation is what call observed of its request's write when its
// result came: written for an answer or a completed write, not_written for a
// request never written, and unknown while the frame may be in flight.
func writeObservation(call *Call, result Result) string {
	switch result.Outcome {
	case Answered:
		return writeObservedWritten
	case NotWritten:
		return writeObservedNotWritten
	}
	switch call.write.Load() {
	case writeQueued, writeWithdrawn:
		return writeObservedNotWritten
	case writeWritten:
		return writeObservedWritten
	}
	return writeObservedUnknown
}

// writeRequest is one request queued for its write: an encoded body, or a
// request built once (built), written under the call's wire request ID.
type writeRequest struct {
	body  []byte
	built *hostproto.BuiltRequest
	ctx   context.Context
	call  *Call
	// road, when set, is the Host's end of the road (road.go); the rest is then
	// unset.
	road *os.File
}

// DialWithLog connects to a Host's control and invoke sockets and logs its calls with hostCalls.
// times are those in force, which have passed their Check.
// maxTasks is the most tasks the Host holds; the client holds twice as many
// of the Host's DestroyAck events for its consumer. The Host keeps one
// receipt per task and sends each receipt's event once, so the events of the
// tasks it holds fit in maxTasks. A task whose receipt came first in an
// answer can be forgotten, and its place taken by another task, while its
// event still waits here: the second maxTasks is room for those. More than
// that means the consumer stopped taking events or the Host sends events it
// should not, and the client fails the stream (ErrEventBackpressure).
func DialWithLog(ctx context.Context, controlPath, invokePath string, hostCalls HostCallLog, maxTasks int, times timing.Times) (*Client, error) {
	if ctx == nil {
		return nil, errors.New("dial context is nil")
	}
	if maxTasks <= 0 {
		return nil, errors.New("the Host's task bound is required")
	}
	if controlPath == "" || invokePath == "" {
		return nil, errors.New("control and invoke socket paths are required")
	}
	dialer := net.Dialer{}
	controlConn, err := dialer.DialContext(ctx, "unix", controlPath)
	if err != nil {
		return nil, fmt.Errorf("dial control socket: %w", err)
	}
	invokeConn, err := dialer.DialContext(ctx, "unix", invokePath)
	if err != nil {
		_ = controlConn.Close()
		return nil, fmt.Errorf("dial invoke socket: %w", err)
	}
	client, err := newClient(controlConn, invokeConn, 2*maxTasks, times)
	if client != nil {
		client.hostCalls = hostCalls
	}
	if err != nil {
		_ = controlConn.Close()
		_ = invokeConn.Close()
		return nil, err
	}
	return client, nil
}

// newClient starts a client on two connected streams.
func newClient(controlConn, invokeConn net.Conn, eventCapacity int, times timing.Times) (*Client, error) {
	session := make([]byte, 8)
	if _, err := rand.Read(session); err != nil {
		return nil, fmt.Errorf("create request id session: %w", err)
	}
	client := &Client{
		times:            times,
		pending:          make(map[string]*Call),
		activeCallerIDs:  make(map[string]string),
		recentCallerIDs:  make(map[string]struct{}),
		recentWireIDs:    make(map[string]struct{}),
		sessionID:        hex.EncodeToString(session),
		events:           make(chan hostproto.Event, eventCapacity),
		transportFailure: make(chan struct{}),
		done:             make(chan struct{}),
		banSignal:        make(chan struct{}),
	}
	client.applyIdle = sync.NewCond(&client.applyMu)
	client.logs = logbuf.NewAdmitted(LogLimits, client.admitLog)
	client.control = client.newStream(controlConn)
	client.invoke = client.newStream(invokeConn)
	client.startStream(client.control)
	client.startStream(client.invoke)
	return client, nil
}

func (c *Client) newStream(conn net.Conn) *stream {
	return &stream{
		conn:        conn,
		ready:       make(chan struct{}, 1),
		done:        make(chan struct{}),
		taskInvokes: make(map[hostproto.TaskKey]heldInvokes),
	}
}

func (c *Client) startStream(s *stream) {
	c.workers.Add(2)
	go c.readLoop(s)
	go c.writeLoop(s)
}

// Call sends req and hands its result to apply, exactly once, on the apply
// goroutine (Applier). It returns once the request is queued for its write,
// waiting for a seat (an Initialize), or refused; apply may have run by
// then. Call never waits for a seat, a write or an answer, so a caller may
// call it while it holds its own lock. An Initialize without an available
// seat is admitted and waits apart from its caller, in FIFO order. Other
// calls without a seat are refused as NotWritten (ErrTooManyPending).
// An Initialize observed at or past its wire deadline before the writer
// takes it is withdrawn as NotWritten (ErrDeadlineBeforeWrite); once the
// writer takes a request it writes the frame whole or fails the stream.
// The caller's ctx counts only until the writer
// takes the request: ended before, the call is NotWritten; ended after, it
// changes nothing of the call, whose result still comes to apply. The
// returned Call is nil when the request was refused at admission.
func (c *Client) Call(ctx context.Context, req hostproto.Request, apply Applier) *Call {
	if apply == nil {
		panic("hostclient: Call without an applier")
	}
	return c.start(ctx, req, apply)
}

// CallBuilt is Call for a request built and checked once
// (hostproto.BuildRequest): it is written under a fresh wire request ID, with
// nothing built or checked again, and like Call it never waits and hands its
// result to apply exactly once.
func (c *Client) CallBuilt(ctx context.Context, built *hostproto.BuiltRequest, apply Applier) *Call {
	if apply == nil {
		panic("hostclient: Call without an applier")
	}
	if built == nil {
		c.Refuse(apply, errors.New("built request is nil"))
		return nil
	}
	if ctx == nil {
		c.Refuse(apply, errors.New("request context is nil"))
		return nil
	}
	if err := ctx.Err(); err != nil {
		c.Refuse(apply, err)
		return nil
	}
	s, err := c.streamFor(built.Method())
	if err != nil {
		c.Refuse(apply, err)
		return nil
	}
	wireRequestID, err := c.nextRequestID()
	if err != nil {
		c.Refuse(apply, err)
		return nil
	}
	call := &Call{
		client:          c,
		stream:          s,
		method:          built.Method(),
		taskKey:         built.TaskKey(),
		wireRequestID:   wireRequestID,
		callerRequestID: wireRequestID,
		wireDeadline:    built.Deadline(),
		inputSize:       built.InputSize(),
		apply:           apply,
		logCtx:          ctx,
		started:         time.Now(),
	}
	return c.queue(ctx, s, call, writeRequest{built: built, ctx: ctx, call: call})
}

// start admits and queues req (queue).
func (c *Client) start(ctx context.Context, req hostproto.Request, apply Applier) *Call {
	refuse := func(err error) *Call {
		c.Refuse(apply, err)
		return nil
	}
	if ctx == nil {
		return refuse(errors.New("request context is nil"))
	}
	if err := ctx.Err(); err != nil {
		return refuse(err)
	}
	s, err := c.streamFor(req.Method)
	if err != nil {
		return refuse(err)
	}
	callerRequestID := req.RequestID
	if callerRequestID != "" {
		if err := hostproto.ValidateRequest(req); err != nil {
			return refuse(err)
		}
	}
	wireRequestID, err := c.nextRequestID()
	if err != nil {
		return refuse(err)
	}
	if callerRequestID == "" {
		callerRequestID = wireRequestID
	}
	req.RequestID = wireRequestID
	wireDeadline, inputSize, err := wireDeadlineOf(req)
	if err != nil {
		return refuse(err)
	}
	body, err := hostproto.MarshalRequest(req)
	if err != nil {
		return refuse(err)
	}
	call := &Call{
		client:          c,
		stream:          s,
		method:          req.Method,
		taskKey:         req.TaskKey,
		wireRequestID:   wireRequestID,
		callerRequestID: callerRequestID,
		wireDeadline:    wireDeadline,
		inputSize:       inputSize,
		apply:           apply,
		logCtx:          ctx,
		started:         time.Now(),
	}
	return c.queue(ctx, s, call, writeRequest{body: body, ctx: ctx, call: call})
}

// queue admits call, made for write, as pending, and queues write on s, or,
// for an Initialize without a seat, adds it to the stream's waiting
// Initializes. A refusal is queued for apply as NotWritten.
func (c *Client) queue(ctx context.Context, s *stream, call *Call, write writeRequest) *Call {
	wireRequestID, callerRequestID := call.wireRequestID, call.callerRequestID
	refuse := func(err error) *Call {
		c.Refuse(c.loggedApply(call), err)
		return nil
	}
	invoke := call.method == hostproto.MethodInvoke
	c.mu.Lock()
	// Ban takes the same lock: an Invoke is admitted before the ban or refused
	// by it, also while its stream still takes writes.
	if invoke && c.banned {
		c.mu.Unlock()
		return refuse(ErrHostRefused)
	}
	if c.closed {
		c.mu.Unlock()
		return refuse(ErrConnectionClosed)
	}
	if err := s.failure(); err != nil {
		c.mu.Unlock()
		return refuse(err)
	}
	if _, exists := c.activeCallerIDs[callerRequestID]; exists {
		c.mu.Unlock()
		return refuse(ErrDuplicateRequestID)
	}
	if _, exists := c.recentCallerIDs[callerRequestID]; exists {
		c.mu.Unlock()
		return refuse(ErrDuplicateRequestID)
	}
	if invoke && !s.roomForInvokeLocked(call) {
		c.mu.Unlock()
		return refuse(ErrTooManyPending)
	}
	wait := false
	if s.pending >= MaxPendingRequests || len(s.waiting) > 0 {
		if call.method != hostproto.MethodInitialize {
			c.mu.Unlock()
			return refuse(ErrTooManyPending)
		}
		wait = true
	}
	if wait {
		call.waiting = true
		s.waiting = append(s.waiting, write)
		// One that waits past its wire deadline is withdrawn then, so it
		// stops holding Invokes back; one given a seat by then is still
		// withdrawn if the writer has not taken it.
		expiry := time.AfterFunc(time.Until(call.wireDeadline), func() { call.Withdraw(ErrDeadlineBeforeWrite) })
		call.stopExpiry = expiry.Stop
	} else {
		s.pending++
		if invoke {
			s.countInvokeLocked(call, 1)
		}
	}
	c.pending[wireRequestID] = call
	c.activeCallerIDs[callerRequestID] = wireRequestID
	// From here on the call is pending: whatever ends it resolves it, and
	// its resolution stops the watch of its context (endLocked). The
	// watch is set in this hold, before any resolution can read it and
	// before the request is queued, so the writer always sees it.
	if ctx.Done() != nil {
		call.stopWatch = context.AfterFunc(ctx, func() { call.Withdraw(ctx.Err()) })
	}
	// A waiting one's write is queued with the seat it is given
	// (admitWaitingLocked).
	if !wait {
		s.queueWriteLocked(write)
	}
	c.mu.Unlock()
	return call
}

// roomForInvokeLocked reports whether call, an Invoke, is admitted: what its
// task holds with it, of the Invoke seats and of the input bytes, is no more
// than what is free of each now.
func (s *stream) roomForInvokeLocked(call *Call) bool {
	held := s.taskInvokes[call.taskKey]
	return held.calls+1 <= MaxPendingRequests-InitializeSeats-s.invokes &&
		held.inputBytes+call.inputSize <= MaxPendingInputBytes-s.inputBytes
}

// countInvokeLocked adds call, an Invoke, to the stream's counts and its
// task's (by is 1), or takes it away (-1).
func (s *stream) countInvokeLocked(call *Call, by int) {
	s.invokes += by
	s.inputBytes += by * call.inputSize
	held := s.taskInvokes[call.taskKey]
	held.calls += by
	held.inputBytes += by * call.inputSize
	s.keepInvokesLocked(call.taskKey, held)
}

// keepInvokesLocked sets what key's task holds, with no entry for nothing.
func (s *stream) keepInvokesLocked(key hostproto.TaskKey, held heldInvokes) {
	if held == (heldInvokes{}) {
		delete(s.taskInvokes, key)
		return
	}
	s.taskInvokes[key] = held
}

// holdOutputLocked takes room for size bytes of output answered to call, an
// Invoke, and reports whether there was room: what its task holds with them is
// no more than what is free now.
func (s *stream) holdOutputLocked(call *Call, size int) bool {
	held := s.taskInvokes[call.taskKey]
	if held.outputBytes+size > MaxUnappliedOutputBytes-s.outputBytes {
		return false
	}
	call.outputSize = size
	s.outputBytes += size
	held.outputBytes += size
	s.keepInvokesLocked(call.taskKey, held)
	return true
}

// releaseOutput gives back the room call's output took, once it was applied.
func (c *Client) releaseOutput(call *Call) {
	c.mu.Lock()
	defer c.mu.Unlock()
	call.stream.releaseOutputLocked(call)
}

func (s *stream) releaseOutputLocked(call *Call) {
	s.outputBytes -= call.outputSize
	held := s.taskInvokes[call.taskKey]
	held.outputBytes -= call.outputSize
	call.outputSize = 0
	s.keepInvokesLocked(call.taskKey, held)
}

// queueWriteLocked queues write for s's writer and tells it, under Client.mu.
// The writer takes from writes until it finds it empty under that mutex, so a
// request queued after that leaves a value in ready, and none is missed.
func (s *stream) queueWriteLocked(write writeRequest) {
	write.call.place = s.writes.push(write)
	select {
	case s.ready <- struct{}{}:
	default:
	}
}

// wireDeadlineOf is an Initialize's or Invoke's deadline from its payload,
// zero for a control call, and an Invoke's input's length in bytes.
func wireDeadlineOf(req hostproto.Request) (time.Time, int, error) {
	if req.Method != hostproto.MethodInitialize && req.Method != hostproto.MethodInvoke {
		return time.Time{}, 0, nil
	}
	var payload struct {
		DeadlineUnixMS int64  `json:"deadline_unix_ms"`
		InputJSON      string `json:"input_json"`
	}
	if err := json.Unmarshal(req.Payload, &payload); err != nil || payload.DeadlineUnixMS <= 0 {
		return time.Time{}, 0, fmt.Errorf("%s has no wire deadline", req.Method)
	}
	return time.UnixMilli(payload.DeadlineUnixMS), len(payload.InputJSON), nil
}

// Withdraw keeps the call's request from being written if the writer has
// not taken it yet, and reports whether it did; the call then ends as
// NotWritten, with cause unless a failure of its stream that raced it
// resolves the call first with its own. A request the writer took is not
// affected: its result still comes to the call's applier.
func (call *Call) Withdraw(cause error) bool {
	if !call.write.CompareAndSwap(writeQueued, writeWithdrawn) {
		return false
	}
	call.client.resolve(call, Result{Outcome: NotWritten, Cause: cause})
	return true
}

// resolve ends call with result if it is still pending, and reports whether
// it did: only the one that removes the call from pending queues its result.
func (c *Client) resolve(call *Call, result Result) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if current, ok := c.pending[call.wireRequestID]; !ok || current != call {
		return false
	}
	c.resolveLocked(call, result)
	if !call.due.IsZero() {
		c.armClockLocked(call.stream)
	}
	return true
}

// resolveLocked ends call with result (endLocked), then gives a seat it
// freed to the waiting Initializes (admitWaitingLocked), in the same hold of
// mu: results are applied in the order their calls were resolved.
func (c *Client) resolveLocked(call *Call, result Result) {
	if c.endLocked(call, result) {
		c.admitWaitingLocked(call.stream)
	}
}

// endLocked removes call from pending and queues its result, and reports
// whether it freed a seat. The watch of the call's context and its expiry
// stop here: also for a request the writer never took (a failed stream, the
// client's close).
func (c *Client) endLocked(call *Call, result Result) bool {
	if call.stopWatch != nil {
		call.stopWatch()
	}
	if call.stopExpiry != nil {
		call.stopExpiry()
	}
	seated := c.removeLocked(call)
	item := queuedApply{apply: c.loggedApply(call), result: result}
	if call.outputSize > 0 {
		item.held = call
	}
	c.enqueueApply(item)
	return seated
}

// loggedApply is call's applier; for a call with logCtx set it first records
// the call's host_call.done.
func (c *Client) loggedApply(call *Call) Applier {
	if call.logCtx == nil || !c.hostCalls.logged(call.method) {
		return call.apply
	}
	return func(result Result) {
		c.hostCalls.done(call.logCtx, call.method, call.taskKey, call.wireRequestID, call.started,
			result.Response, result.Err(), writeObservation(call, result))
		call.apply(result)
	}
}

// Refuse hands NotWritten with cause to apply on the apply goroutine, for a
// call refused before the client admitted it. It is applied in the order it
// is queued here, and Close does not wait for it.
func (c *Client) Refuse(apply Applier, cause error) {
	c.enqueueApply(queuedApply{apply: apply, result: Result{Outcome: NotWritten, Cause: cause}})
}

func (c *Client) enqueueApply(item queuedApply) {
	c.applyMu.Lock()
	c.applyQueue = append(c.applyQueue, item)
	if !c.applyRunning {
		c.applyRunning = true
		go c.runApplies()
	}
	c.applyMu.Unlock()
}

// runApplies runs the queued appliers one at a time until the queue is
// empty.
func (c *Client) runApplies() {
	for {
		c.applyMu.Lock()
		if len(c.applyQueue) == 0 {
			c.applyRunning = false
			c.applyIdle.Broadcast()
			c.applyMu.Unlock()
			return
		}
		next := c.applyQueue[0]
		c.applyQueue[0] = queuedApply{}
		c.applyQueue = c.applyQueue[1:]
		c.applyMu.Unlock()
		next.apply(next.result)
		if next.held != nil {
			c.releaseOutput(next.held)
		}
	}
}

func (c *Client) streamFor(method hostproto.Method) (*stream, error) {
	switch method {
	case hostproto.MethodPrepare, hostproto.MethodEnd, hostproto.MethodForget, hostproto.MethodStats:
		return c.control, nil
	case hostproto.MethodInitialize, hostproto.MethodInvoke:
		return c.invoke, nil
	default:
		return nil, hostproto.ErrUnknownMethod
	}
}

func (c *Client) nextRequestID() (string, error) {
	for {
		current := c.sequence.Load()
		if current == ^uint64(0) {
			return "", ErrRequestIDExhausted
		}
		next := current + 1
		if c.sequence.CompareAndSwap(current, next) {
			return "go-" + c.sessionID + "-" + strconv.FormatUint(next, 10), nil
		}
	}
}

// removeLocked removes call from pending, and from its stream's waiting
// Initializes or its seat, and reports whether it freed a seat.
func (c *Client) removeLocked(call *Call) bool {
	s := call.stream
	delete(c.pending, call.wireRequestID)
	if !call.due.IsZero() {
		heap.Remove(&s.written, call.dueIndex)
	}
	s.writes.drop(call.place)
	// A Check holds no seat, and no caller's ID: that of a caller's call may
	// be the same as its wire ID, and stays as it is.
	if call.method == hostproto.MethodCheck {
		rememberBoundedID(c.recentWireIDs, &c.recentWireOrder, call.wireRequestID)
		return false
	}
	delete(c.activeCallerIDs, call.callerRequestID)
	c.rememberRequestIDsLocked(call.callerRequestID, call.wireRequestID)
	if call.waiting {
		call.waiting = false
		for i := range s.waiting {
			if s.waiting[i].call == call {
				last := len(s.waiting) - 1
				copy(s.waiting[i:], s.waiting[i+1:])
				// The vacated end keeps nothing of a call that has ended.
				s.waiting[last] = writeRequest{}
				s.waiting = s.waiting[:last]
				break
			}
		}
		return false
	}
	s.pending--
	if call.method == hostproto.MethodInvoke {
		s.countInvokeLocked(call, -1)
	}
	return true
}

// admitWaitingLocked gives the free seats of s to the Initializes that have
// waited longest, and queues their writes. One whose wire deadline has
// passed ends as NotWritten (ErrDeadlineBeforeWrite) with its result queued
// at once, and its seat goes to the next one in the same loop: results stay
// in the order the calls were resolved.
func (c *Client) admitWaitingLocked(s *stream) {
	for s.pending < MaxPendingRequests && len(s.waiting) > 0 && !c.closed && s.failure() == nil {
		write := s.waiting[0]
		s.waiting[0] = writeRequest{}
		s.waiting = s.waiting[1:]
		call := write.call
		call.waiting = false
		s.pending++
		if !pastWireDeadline(call, time.Now()) {
			s.queueWriteLocked(write)
			continue
		}
		// A withdrawal that won first resolves the call and frees its seat.
		if call.write.CompareAndSwap(writeQueued, writeWithdrawn) {
			c.endLocked(call, Result{Outcome: NotWritten, Cause: ErrDeadlineBeforeWrite})
		}
	}
}

// pastWireDeadline reports whether call is an Initialize whose wire deadline
// has come at now: not written then, since the Host could only refuse it.
func pastWireDeadline(call *Call, now time.Time) bool {
	return call.method == hostproto.MethodInitialize && !now.Before(call.wireDeadline)
}

// armClockLocked sets the stream's read deadline to the earliest due of the
// requests written on it and still unanswered (none: no deadline). A read that
// passes it has the reader start to judge the requests due by then, or, with a
// judgement under way, go back to its period's end (answerReader).
func (c *Client) armClockLocked(s *stream) {
	var earliest time.Time
	if len(s.written) > 0 {
		earliest = s.written[0].due
	}
	_ = s.conn.SetReadDeadline(earliest)
}

func (c *Client) rememberRequestIDsLocked(callerID, wireID string) {
	rememberBoundedID(c.recentCallerIDs, &c.recentCallerOrder, callerID)
	rememberBoundedID(c.recentWireIDs, &c.recentWireOrder, wireID)
}

func rememberBoundedID(ids map[string]struct{}, order *[]string, id string) {
	if _, exists := ids[id]; exists {
		return
	}
	ids[id] = struct{}{}
	*order = append(*order, id)
	if len(*order) > recentRequestIDs {
		oldest := (*order)[0]
		*order = (*order)[1:]
		delete(ids, oldest)
	}
}

func (c *Client) readLoop(s *stream) {
	defer c.workers.Done()
	answers := &answerReader{client: c, stream: s}
	for {
		answers.frameHandled()
		body, err := hostproto.ReadFrame(answers)
		if err != nil {
			switch {
			case errors.Is(err, ErrCallOverdue):
				c.failStream(s, fmt.Errorf("%w: %w", ErrConnectionLost, err), false)
			case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
				c.failStream(s, fmt.Errorf("%w: %v", ErrConnectionLost, err), false)
			default:
				c.failStream(s, fmt.Errorf("%w: %v", ErrProtocolViolation, err), false)
			}
			return
		}
		// Most messages are a successful Invoke's answer as the Host writes
		// it, which is read in one pass; every other message goes through the
		// general decoding below.
		if response, result, ok := hostproto.DecodeInvokeAnswer(body); ok {
			if err := c.deliverResponse(s, response, &result); err != nil {
				c.failStream(s, err, false)
				return
			}
			continue
		}
		var header struct {
			Event     json.RawMessage `json:"event"`
			RequestID json.RawMessage `json:"request_id"`
		}
		if err := json.Unmarshal(body, &header); err != nil {
			c.failStream(s, fmt.Errorf("%w: %v", ErrProtocolViolation, err), false)
			return
		}
		if len(header.Event) > 0 {
			event, err := hostproto.DecodeEvent(body)
			if err != nil {
				c.failStream(s, fmt.Errorf("%w: %v", ErrProtocolViolation, err), false)
				return
			}
			if err := c.deliverEvent(s, event); err != nil {
				c.failStream(s, err, false)
				return
			}
			continue
		}
		if len(header.RequestID) == 0 {
			c.failStream(s, fmt.Errorf("%w: message is neither event nor response", ErrProtocolViolation), false)
			return
		}
		response, err := hostproto.DecodeResponse(body)
		if err != nil {
			c.failStream(s, fmt.Errorf("%w: %v", ErrProtocolViolation, err), false)
			return
		}
		if err := c.deliverResponse(s, response, nil); err != nil {
			c.failStream(s, err, false)
			return
		}
	}
}

func (c *Client) deliverEvent(s *stream, event hostproto.Event) error {
	if event.Name == hostproto.EventLog {
		return c.deliverLog(s, event)
	}
	select {
	case c.events <- event:
		return nil
	default:
		return ErrEventBackpressure
	}
}

// deliverResponse resolves the call the answer is for. An answer the call
// cannot have is the stream's failure, which resolves the call instead, and so
// is a Check's answer that a call is overdue.
// invoked, when not nil, is response's result already decoded and checked as an
// Invoke's (hostproto.DecodeInvokeAnswer): a call of another method decodes
// the result as its own.
func (c *Client) deliverResponse(s *stream, response hostproto.Response, invoked *hostproto.InvokeResult) error {
	c.mu.Lock()
	call, ok := c.pending[response.RequestID]
	if !ok {
		_, lateOrDuplicate := c.recentWireIDs[response.RequestID]
		c.mu.Unlock()
		if lateOrDuplicate {
			return nil
		}
		return fmt.Errorf("%w: %s", ErrUnknownResponseID, response.RequestID)
	}
	if call.stream != s {
		c.mu.Unlock()
		return fmt.Errorf("%w: response arrived on wrong connection", ErrProtocolViolation)
	}
	var answered any
	if invoked != nil && call.method == hostproto.MethodInvoke {
		answered = *invoked
	} else if response.Error == nil {
		decoded, err := hostproto.DecodeResult(call.method, response.Result)
		answered = decoded
		if err != nil && call.method == hostproto.MethodStats {
			// Stats only observes: a result it cannot read (a Host of another
			// build answers in another shape) costs that call its answer, as
			// the Host's own stats_unavailable would, and not the stream.
			answered = nil
			response.Result = nil
			response.Error = &hostproto.RemoteError{Code: "stats_unavailable", Message: "statistics result is not readable"}
		} else if err != nil {
			c.mu.Unlock()
			return fmt.Errorf("%w: invalid %s result: %v", ErrProtocolViolation, call.method, err)
		} else if ended, ok := decoded.(hostproto.EndResult); ok && ended.Receipt != nil && ended.Receipt.Key != call.taskKey {
			c.mu.Unlock()
			return fmt.Errorf("%w: End answered the receipt of another task", ErrProtocolViolation)
		} else if checked, ok := decoded.(hostproto.CheckResult); ok && checked.Overdue {
			// The reader fails the stream with it at once, so that no end of the
			// stream read after this answer takes the reason's place. The Check
			// is still pending and ends with the stream.
			c.mu.Unlock()
			return fmt.Errorf("%w: %w: a call the Host accepted itself", ErrConnectionLost, ErrCallOverdue)
		}
	} else if !hostproto.ErrorCodeOf(call.method, response.Error.Code) {
		c.mu.Unlock()
		return fmt.Errorf("%w: %s cannot answer error %q", ErrProtocolViolation, call.method, response.Error.Code)
	} else if err := hostproto.ValidateErrorReceipt(call.method, call.taskKey, *response.Error); err != nil {
		c.mu.Unlock()
		return fmt.Errorf("%w: %v", ErrProtocolViolation, err)
	}
	response.RequestID = call.callerRequestID
	if call.method == hostproto.MethodInvoke && response.Error == nil {
		// Result is bytes of the frame: nothing queued keeps it.
		response.Result = nil
		encoded, hasBody := answered.(hostproto.EncodedInvokeResult)
		var size int
		if hasBody {
			size = encoded.OutputSize()
		} else {
			size = len(answered.(hostproto.InvokeResult).OutputJSON)
		}
		if !s.holdOutputLocked(call, size) {
			answered = nil
			response.Error = &hostproto.RemoteError{Code: "too_large", Message: "no room for the output among the answers not yet applied"}
		} else if hasBody {
			result, err := encoded.DecodeBody()
			if err != nil {
				s.releaseOutputLocked(call)
				c.mu.Unlock()
				return fmt.Errorf("%w: invalid %s result: %v", ErrProtocolViolation, call.method, err)
			}
			answered = result
		}
	}
	c.resolveLocked(call, Result{Outcome: Answered, Response: response, Decoded: answered})
	if !call.due.IsZero() {
		c.armClockLocked(s)
	}
	c.mu.Unlock()
	return nil
}

// writeLoop writes s's queued requests, the longest queued first, until the
// stream or the client ends.
func (c *Client) writeLoop(s *stream) {
	defer c.workers.Done()
	for {
		select {
		case <-s.ready:
		case <-s.done:
			return
		case <-c.done:
			return
		}
		for {
			select {
			case <-s.done:
				return
			case <-c.done:
				return
			default:
			}
			c.mu.Lock()
			job, queued := s.writes.pop()
			c.mu.Unlock()
			if !queued {
				break
			}
			if job.road != nil {
				if !c.writeRoad(s, job.road) {
					return
				}
				continue
			}
			// One without a call ended while it was queued.
			if job.call != nil && !c.writeTaken(s, job) {
				return
			}
		}
	}
}

// writeTaken writes one request taken from s's queue, unless it was
// withdrawn, and reports whether the stream still takes writes.
func (c *Client) writeTaken(s *stream, job writeRequest) bool {
	call := job.call
	if call.stopWatch != nil {
		call.stopWatch()
	}
	// A request whose caller's context has ended, or an Initialize whose wire
	// deadline has come, is withdrawn, and one already withdrawn is not
	// written.
	if err := job.ctx.Err(); err != nil {
		call.Withdraw(err)
	} else if pastWireDeadline(call, time.Now()) {
		call.Withdraw(ErrDeadlineBeforeWrite)
	}
	if !call.write.CompareAndSwap(writeQueued, writeWriting) {
		return true
	}
	// From here on the caller's context changes nothing: the frame is written
	// whole, or the stream has failed.
	var frame net.Buffers
	var err error
	if job.built != nil {
		frame, err = hostproto.BuiltFrame(job.built, call.wireRequestID)
	} else {
		frame, err = hostproto.Frame(job.body)
	}
	if err == nil {
		err = writeWhole(s.conn, frame, nil, c.times.CheckInterval)
		_ = s.conn.SetWriteDeadline(time.Time{})
	}
	if err != nil {
		// A failed write may have left part of a frame: the stream is broken,
		// a transport failure like any other.
		c.failStream(s, fmt.Errorf("%w: write failed: %v", ErrConnectionLost, err), false)
		return false
	}
	written := time.Now()
	c.mu.Lock()
	if current, ok := c.pending[call.wireRequestID]; ok && current == call {
		// What is left to the wire deadline, a time of the wall clock, is
		// counted from here on the monotonic clock.
		var left time.Duration
		if !call.wireDeadline.IsZero() {
			left = max(call.wireDeadline.Sub(written), 0)
		}
		// Its time short of the last check interval, which answerReader counts in
		// periods; a Check's time is that interval alone.
		var clocked time.Duration
		if call.method != hostproto.MethodCheck {
			clocked = c.answerWithin(call.method) - c.times.CheckInterval
		}
		call.due = written.Add(left).Add(clocked)
		heap.Push(&s.written, call)
		c.armClockLocked(s)
	}
	call.write.Store(writeWritten)
	c.mu.Unlock()

	c.hostCalls.written(job.ctx, call.method, call.taskKey, call.wireRequestID)
	return true
}

// answerWithin is how long a written request, a Check apart, may stay
// unanswered before the connection fails: a control call's from when its write
// completed, an Initialize's or Invoke's from its wire deadline, or from when
// its write completed if that is later. An Invoke can wait after it entered,
// which its wire deadline bounds, and has the time of a request that can wait
// (timing.Times.AnswerGrace); every other request has that of a command
// (ControlAnswerTimeout). The last check interval of it is counted in periods
// that the stream's reader is there for, and more of them follow while bytes
// still wait to be read, for as many again at most (answerReader). A Check
// alone has its own time, the check interval; it carries AnswerGrace to the
// Host, for the calls the Host accepted itself past their entry deadline.
func (c *Client) answerWithin(method hostproto.Method) time.Duration {
	if method == hostproto.MethodInvoke {
		return c.times.AnswerGrace()
	}
	return c.times.ControlAnswerTimeout
}

// failStream ends the stream once, with cause, closes a road still queued on
// it, and resolves every call pending on it: NotWritten for a request the writer
// had not taken, and for the others Closed when the client's Close ends the
// stream (deliberate) and StreamFailed otherwise. Only a failure that is not
// deliberate signals
// TransportFailure, before any call is resolved.
func (c *Client) failStream(s *stream, cause error, deliberate bool) {
	s.failOnce.Do(func() {
		s.errMu.Lock()
		s.err = cause
		s.errMu.Unlock()
		// Before anyone is told of the failure.
		c.Ban()
		if !deliberate {
			c.signalTransportFailure()
		}
		close(s.done)
		_ = s.conn.Close()
		ended := Closed
		if !deliberate {
			ended = StreamFailed
		}
		c.mu.Lock()
		s.writes.closeRoads()
		for _, call := range c.pending {
			if call.stream != s {
				continue
			}
			outcome := ended
			if call.write.CompareAndSwap(writeQueued, writeWithdrawn) || call.write.Load() == writeWithdrawn {
				outcome = NotWritten
			}
			c.resolveLocked(call, Result{Outcome: outcome, Cause: cause})
		}
		c.mu.Unlock()
	})
}

func (c *Client) signalTransportFailure() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.transportFailureOnce.Do(func() { close(c.transportFailure) })
}

func (s *stream) failure() error {
	select {
	case <-s.done:
	default:
		return nil
	}
	s.errMu.RLock()
	defer s.errMu.RUnlock()
	if s.err == nil {
		return ErrConnectionLost
	}
	return s.err
}

func (c *Client) Events() <-chan hostproto.Event {
	return c.events
}

// TransportFailure is closed once when a stream ends through a transport or
// protocol failure, or a request or call that is overdue (ErrCallOverdue),
// before any call is resolved by that failure. The client's own Close does not signal it, and a
// caller's cancellation never ends a stream. The Manager treats it only as a
// cleanup trigger and obtains process-exit authority from Supervisor.
func (c *Client) TransportFailure() <-chan struct{} {
	return c.transportFailure
}

// Close ends both streams deliberately: every pending call is resolved
// (Closed, or NotWritten for a request not yet written), and Close returns
// once the applier of every call the client admitted before it has
// returned. The applier of a refusal that raced Close (Refuse, or a refusal
// at admission) may still run after Close returns.
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		close(c.done)
		c.failStream(c.control, ErrConnectionClosed, true)
		c.failStream(c.invoke, ErrConnectionClosed, true)
		c.workers.Wait()
		// No call is pending now: every admitted call's result is queued.
		c.applyMu.Lock()
		for c.applyRunning {
			c.applyIdle.Wait()
		}
		c.applyMu.Unlock()
		close(c.events)
		c.logs.Close()
	})
	return nil
}
