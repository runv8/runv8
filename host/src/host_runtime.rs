use std::collections::{HashMap, HashSet, VecDeque};
use std::env;
use std::ffi::OsString;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, TryLockError, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::deadline::{
    BeginOutcome, DeadlineRegistry, ExecutionStartGate, MAX_WAITING_PER_TASK, ScheduledInvoke,
    WorkerInvokeQueue, WorkerQueueAdmission,
};
use crate::diag_log::{
    ConnectionEvent, Emitter, HostCounters, Invocation, InvokeEvent, WireDirection,
};
use crate::log_queue::{LogQueue, LogRecord};
use crate::net;
use crate::times::{self, Times};
use crate::worker::{
    GatedInitializationEntry, GatedInvokeEntry, TurnInput, UsageBoard, Worker, initialize_v8,
};
use command_queue::{CommandReceiver, CommandSender};
use room::{Hold, Room, Seat, Seats, TaskRoom};
use runv8_host::wire::{
    self, CheckResult, EndMode, EndResult, EndState, ForgetResult, InitializeResult, InvokeResult,
    LogEventPayload, Method, PreparePayload, PrepareResult, Request, RequestPayload, Response,
    StatsResult, TerminationMode, WireError,
};
use runv8_host::{DestroyAck, DestroyCause, DestroyExecutionKind, EngineError, TaskKey};
use serde::Serialize;
use waiting::{TurnOf, WaitingCalls, WorkerShared};

mod command_queue;
pub(crate) mod front;
pub(crate) mod room;
mod waiting;

const DEFAULT_WORKER_COUNT: usize = 2;
const MAX_WORKER_COUNT: usize = 64;
const MAX_TASKS: usize = 512;
const MAX_ACCEPTED_INVOKES_PER_TASK: usize = 65;
/// A batch of console records the invoke connection's writer takes at once:
/// at most this many, or about this many bytes of their messages. Responses
/// and acknowledgments go first; a batch's frame already begun is the most of
/// it that can be in front of one.
const LOG_BATCH_RECORDS: usize = 16;
const LOG_BATCH_BYTES: usize = 16 << 10;
const LOG_HELD_WAIT: Duration = Duration::from_micros(250);
const CONTROL_OWNER_OPERATION_CAPACITY: usize = 2 * MAX_TASKS;
const ERROR_PUBLICATION_TIMEOUT: Duration = Duration::from_millis(100);
const MANAGED_READY_PUBLICATION_TIMEOUT: Duration = Duration::from_millis(100);
// How long a Host that a Manager started waits for the two connections, from
// shortly before its READY. The Manager connects within its startup budget (5 s
// at most) or not at all, and nothing else may know of a Host it left
// unconnected.
const MANAGER_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
struct HostError {
    code: &'static str,
    message: &'static str,
}

pub(crate) enum InvokeOutput {
    Json(String),
    Bytes { metadata: String, body: Vec<u8> },
}

enum WorkerResult {
    Unit,
    /// The task's worker, and whether its module may use `fetch()`.
    Initialized(u16, bool),
    Output(InvokeOutput),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ErrorPublicationKind {
    QueueDeadlineExceeded,
    ActiveDeadlineExceeded,
}

#[derive(Clone, Copy)]
struct ErrorPublication {
    kind: ErrorPublicationKind,
    deadline: Instant,
}

impl ErrorPublication {
    fn classified(kind: ErrorPublicationKind, at: Instant) -> Self {
        Self {
            kind,
            deadline: at + ERROR_PUBLICATION_TIMEOUT,
        }
    }

    fn error(self) -> HostError {
        match self.kind {
            ErrorPublicationKind::QueueDeadlineExceeded => queue_deadline_exceeded(),
            ErrorPublicationKind::ActiveDeadlineExceeded => HostError {
                code: "deadline_exceeded",
                message: "execution deadline elapsed",
            },
        }
    }
}

struct WorkerReply {
    result: Result<WorkerResult, HostError>,
    error_publication: Option<ErrorPublication>,
    /// The receipt of the task this call ended, recorded by this call.
    receipt: Option<DestroyAck>,
    /// The room its output takes until the answer is written or dropped.
    held: Option<Hold>,
}

impl WorkerReply {
    fn plain(result: Result<WorkerResult, HostError>) -> Self {
        Self {
            result,
            error_publication: None,
            receipt: None,
            held: None,
        }
    }

    /// A call's output, with the room it took as it was made.
    fn output(output: String, held: Hold) -> Self {
        Self {
            held: Some(held),
            ..Self::plain(Ok(WorkerResult::Output(InvokeOutput::Json(output))))
        }
    }

    fn output_bytes(metadata: String, body: Vec<u8>, held: Hold) -> Self {
        Self {
            held: Some(held),
            ..Self::plain(Ok(WorkerResult::Output(InvokeOutput::Bytes {
                metadata,
                body,
            })))
        }
    }

    fn queued_expiry(classified_at: Instant) -> Self {
        Self {
            result: Err(queue_deadline_exceeded()),
            error_publication: Some(ErrorPublication::classified(
                ErrorPublicationKind::QueueDeadlineExceeded,
                classified_at,
            )),
            receipt: None,
            held: None,
        }
    }

    /// The one way an execution's reply takes the receipt its call recorded,
    /// the receipt of the task that call ended: the reply carries it in
    /// every form of its failure, queue_deadline_exceeded too, so a reply
    /// without one says the call produced none. A call that ended its task
    /// failed; an ok reply with a receipt cannot carry it, and the Host ends
    /// (every stream fails) rather than answer without it.
    fn with_receipt(mut self, receipt: Option<DestroyAck>) -> Self {
        if let Some(receipt) = receipt {
            assert!(
                self.result.is_err(),
                "an execution that ended its task cannot answer ok"
            );
            self.receipt = Some(receipt);
        }
        self
    }
}

/// One destruction of an idle task. It is reserved by an End before it
/// answers `accepted` for an idle task, by the worker as the task's last run
/// ends there under an End, or by the connection's completion of the last
/// Invoke a term left to enter when that Invoke never reached the worker.
/// Its worker carries it out at its next turn; the cause is chosen when the
/// receipt is published, a kill asked meanwhile overriding a term.
struct DestroyRequest {
    key: TaskKey,
    cause: DestroyCause,
    kill_override: Arc<AtomicBool>,
}

/// A worker's reserved destructions. At most one per task (the task's phase
/// is Terminating while it waits), so it never holds more than MAX_TASKS and
/// never refuses one.
type SharedDestroyLane = Arc<Mutex<VecDeque<DestroyRequest>>>;

enum InvokeAdmissionError {
    Host(HostError),
    /// As `Host`, for want of room: invoke.rejected has recorded it.
    Rejected(HostError),
    QueueExpired(ErrorPublication),
}

impl From<HostError> for InvokeAdmissionError {
    fn from(error: HostError) -> Self {
        Self::Host(error)
    }
}

struct TerminalReceipt {
    ack: DestroyAck,
    event_sent: bool,
    event_claimed: bool,
}

impl TerminalReceipt {
    fn new(ack: DestroyAck) -> Self {
        Self {
            ack,
            event_sent: false,
            event_claimed: false,
        }
    }
}

type SharedTerminalReceipts = Arc<Mutex<HashMap<TaskKey, TerminalReceipt>>>;

type ReplySender = SyncSender<WorkerReply>;
type SharedInvokeQueue = Arc<Mutex<WorkerInvokeQueue<QueuedInvoke>>>;
type EnteredInvokeReservation = Arc<Mutex<Option<ScheduledInvoke>>>;

struct InvokeTicket {
    key: TaskKey,
    invoke_sequence: u64,
    worker_id: u16,
    gate: Arc<ExecutionStartGate>,
    entered_reservation: EnteredInvokeReservation,
    response: Receiver<WorkerReply>,
    /// The seat of a call of the Manager's connection, given back where the ticket goes. The
    /// net thread keeps that of its own call beside the ticket.
    _seat: Option<Seat>,
}

struct QueuedInvoke {
    invoke_sequence: u64,
    input_json: String,
    deadline: Instant,
    gate: Arc<ExecutionStartGate>,
    entered_reservation: EnteredInvokeReservation,
    reply: ReplySender,
    wake: Option<CallerWake>,
}

/// Who waits for an Invoke's reply: a connection of the Manager's, or the net thread for a
/// connection the Host accepted.
enum CallerWake {
    Connection(ResponseWake),
    Front(Arc<front::FrontWake>),
}

/// The caller's departure flag, without keeping its wake or connection alive.
pub(crate) enum CallerWakeWeak {
    Connection(Weak<AtomicBool>),
    Front(Weak<front::FrontWake>),
}

impl CallerWakeWeak {
    pub(crate) fn reader_ended(&self) -> bool {
        match self {
            Self::Connection(ended) => ended
                .upgrade()
                .is_none_or(|ended| ended.load(Ordering::Acquire)),
            Self::Front(wake) => wake.upgrade().is_none_or(|wake| wake.gone()),
        }
    }
}

impl CallerWake {
    fn downgrade(&self) -> CallerWakeWeak {
        match self {
            Self::Connection(wake) => {
                CallerWakeWeak::Connection(Arc::downgrade(&wake.reader_ended))
            }
            Self::Front(wake) => CallerWakeWeak::Front(Arc::downgrade(wake)),
        }
    }

    fn wake(&self) {
        match self {
            Self::Connection(wake) => wake.wake(),
            Self::Front(wake) => wake.wake(),
        }
    }

    fn reader_ended(&self) -> bool {
        match self {
            Self::Connection(wake) => wake.reader_ended(),
            Self::Front(wake) => wake.gone(),
        }
    }

    /// Keeps a caller the Host accepted from leaving while what it returns is held, so that
    /// what is read of it still holds at an entry that follows. A connection of the Manager's
    /// is only looked at.
    fn stays(&self) -> Option<MutexGuard<'_, ()>> {
        match self {
            Self::Connection(_) => None,
            Self::Front(wake) => Some(wake.stays()),
        }
    }
}

impl QueuedInvoke {
    // Sends the worker's reply, then wakes the connection's response loop so it
    // publishes the reply now instead of at its next poll.
    fn send_reply(&self, reply: WorkerReply) {
        let _ = self.reply.send(reply);
        if let Some(wake) = &self.wake {
            wake.wake();
        }
    }
}

// ResponseWake puts at most one Wake into a connection's response queue:
// `pending` is set while a Wake is queued, and the loop clears it when it
// takes that Wake, before it polls its tickets. A reply sent before the clear
// is found by that poll; one sent after it queues a new Wake. So the queue
// holds one Wake beside one work item per request in flight. The sender is
// dropped when the reader ends, so a queued invoke holding this never keeps
// the loop from seeing the connection's senders close.
#[derive(Clone)]
struct ResponseWake {
    pending: Arc<AtomicBool>,
    sender: Arc<Mutex<Option<mpsc::Sender<ConnectionResponseWork>>>>,
    /// The connection's reader has ended: nobody waits for what is not answered yet.
    reader_ended: Arc<AtomicBool>,
}

impl ResponseWake {
    fn reader_ended(&self) -> bool {
        self.reader_ended.load(Ordering::Acquire)
    }

    fn wake(&self) {
        if !self.pending.swap(true, Ordering::AcqRel) {
            let sender = self
                .sender
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let queued = sender
                .as_ref()
                .is_some_and(|sender| sender.send(ConnectionResponseWork::Wake).is_ok());
            if !queued {
                // Closed: the loop has ended, or its reader has and the loop
                // polls on its own until its tickets are answered. No Wake
                // is queued.
                self.pending.store(false, Ordering::Release);
            }
        }
    }

    fn close(&self) {
        self.sender
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
    }
}

// A ticket's `sequence` is its request's place among the connection's, set
// by the writer when it takes the ticket (see `OutboundGroup::sequence`).
struct InvokeResponseTicket {
    request_id: String,
    deadline: Option<Instant>,
    ticket: InvokeTicket,
    sequence: u64,
    /// The writer has seen the Invoke entered. That does not change back, and
    /// nothing is left for the writer to do by the clock: a pass over many
    /// waiting calls asks each only for its reply.
    entered: bool,
}

// An Initialize admitted to its task's worker: the worker completes it, task
// state included, and sends the reply here; the reader has gone on.
struct InitializeResponseTicket {
    request_id: String,
    deadline: Option<Instant>,
    worker_id: u16,
    response: Receiver<WorkerReply>,
    sequence: u64,
}

/// The one control operation a worker carries out for a connection: a task's
/// Prepare.
struct ControlOperationToken {
    key: TaskKey,
    worker_id: u16,
    expected_phase: TaskPhase,
    phase_version: u64,
    operation_id: u64,
    outcome: OnceLock<PrepareOutcome>,
}

#[derive(Clone, Copy)]
enum PrepareOutcome {
    Prepared,
    Failed,
}

struct ControlResponseTicket {
    request_id: String,
    priority_at: Instant,
    response: Receiver<WorkerReply>,
    response_published: bool,
    sequence: u64,
}

enum ControlAdmission {
    Direct(Response),
    Pending(ControlResponseTicket),
}

enum AnswerOrder {
    Deadline(Option<Instant>),
    /// The fixed rank assigned when Prepare, End, Forget or Stats is read.
    Control(Instant),
}

/// A Check, which the net thread answers.
struct CheckTicket {
    request_id: String,
    /// When the request was read. It only orders the answer.
    read_at: Instant,
    /// Whether a call is overdue.
    answer: Receiver<bool>,
    sequence: u64,
}

enum ConnectionResponseWork {
    Check(CheckTicket),
    Invoke(InvokeResponseTicket),
    Initialize(InitializeResponseTicket),
    InvokeDirect {
        request_id: String,
        response: Response,
        deadline: Option<Instant>,
        publication: Option<ErrorPublication>,
    },
    Control(ControlResponseTicket),
    Wake,
    Direct {
        request_id: String,
        method: Option<Method>,
        response: Response,
        order: AnswerOrder,
    },
}

enum WorkerCommand {
    Prepare {
        code_utf8: String,
        heap_bytes: u64,
        env: Option<HashMap<String, String>>,
        bindings: Vec<String>,
        owner_token: Arc<ControlOperationToken>,
        reply: ReplySender,
    },
    Initialize {
        key: TaskKey,
        deadline: Instant,
        gate: Arc<ExecutionStartGate>,
        reply: ReplySender,
        wake: Option<ResponseWake>,
    },
    Invoke {
        key: TaskKey,
        scheduled: ScheduledInvoke,
    },
    /// The turn of an Invoke that a later one replaced. The queue makes it;
    /// it is never sent.
    ReplacedInvoke,
    /// Wakes the worker to carry out its reserved destructions.
    Wake,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TaskPhase {
    Preparing,
    Prepared,
    Initializing,
    Invoking,
    Terminating,
    Terminated,
}

struct TaskEntry {
    worker_id: u16,
    phase: TaskPhase,
    termination: Option<TerminationMode>,
    initialized: bool,
    active_gate: Option<Arc<ExecutionStartGate>>,
    invoke_gates: Vec<Arc<ExecutionStartGate>>,
    accepted_invokes: usize,
    /// A turn of an Invoke of the task runs on its worker: set at its entry and
    /// cleared as it ends, both by the worker in the lifecycle hold. Its gate
    /// and count stay until its answer is completed on the connection.
    invoke_running: bool,
    /// The gate of the running turn, when that is a waiting Invoke's timer.
    turn_gate: Option<Arc<ExecutionStartGate>>,
    /// Its worker holds Invokes of the task that wait for a timer or for
    /// another call of the task.
    waiting: bool,
    phase_version: u64,
    owner_operation: Option<Arc<ControlOperationToken>>,
    /// Set by a kill asked of the task; a reserved destruction reads it when
    /// it chooses its receipt's cause. A receipt published by the run that a
    /// kill or a deadline ends takes its cause from that run.
    kill_override: Arc<AtomicBool>,
    /// The output bytes of the task's answers not yet written (`room.rs`).
    unsent_bytes: Arc<AtomicUsize>,
}

impl TaskEntry {
    /// Reflects the outcome in the entry and releases its owner slot. A failed
    /// Prepare removes the entry, so it returns false for that outcome.
    fn retain_after_prepare(&mut self, key: &TaskKey, pending: &mut HashSet<u64>) -> bool {
        let Some(token) = self.owner_operation.as_ref().filter(|token| {
            token.key == *key
                && token.worker_id == self.worker_id
                && token.expected_phase == self.phase
                && token.phase_version == self.phase_version
        }) else {
            return true;
        };
        let Some(outcome) = token.outcome.get().copied() else {
            return true;
        };
        if !pending.remove(&token.operation_id) {
            return true;
        }
        match outcome {
            PrepareOutcome::Prepared => {
                self.phase = TaskPhase::Prepared;
                self.owner_operation = None;
                true
            }
            PrepareOutcome::Failed => false,
        }
    }
}

struct Registry {
    tasks: HashMap<TaskKey, TaskEntry>,
    next_worker: usize,
    next_control_operation_id: u64,
    pending_owner_operations: HashSet<u64>,
}

impl Registry {
    /// Reflects a single task's Prepare before admission. Returns whether a
    /// failed Prepare removed the task.
    fn apply_prepare_result(&mut self, key: &TaskKey) -> bool {
        let pending = &mut self.pending_owner_operations;
        if !pending.is_empty()
            && self
                .tasks
                .get_mut(key)
                .is_some_and(|entry| !entry.retain_after_prepare(key, pending))
        {
            self.tasks.remove(key);
            return true;
        }
        false
    }

    /// Prepare admission counts the tasks and owner slots across all workers.
    fn apply_prepare_results(&mut self) {
        let pending = &mut self.pending_owner_operations;
        if !pending.is_empty() {
            self.tasks
                .retain(|key, entry| entry.retain_after_prepare(key, pending));
        }
    }
}

type SharedRegistry = Arc<Mutex<Registry>>;

/// The worker a new task goes to: the first one with the least load, looking
/// from `next_worker` (the one after the last chosen) on and around. With no
/// difference in load this is round-robin.
fn least_loaded_worker(load: &[usize], next_worker: usize) -> usize {
    (0..load.len())
        .map(|step| (next_worker % load.len() + step) % load.len())
        .min_by_key(|&worker| load[worker])
        .unwrap_or(0)
}

fn try_lock_control<'a, T>(
    mutex: &'a Mutex<T>,
    busy_message: &'static str,
) -> Result<MutexGuard<'a, T>, HostError> {
    match mutex.try_lock() {
        Ok(guard) => Ok(guard),
        Err(TryLockError::Poisoned(poisoned)) => Ok(poisoned.into_inner()),
        Err(TryLockError::WouldBlock) => Err(HostError {
            code: "worker_busy",
            message: busy_message,
        }),
    }
}

/// Wakes the invoke connection's writer when a worker publishes the receipt
/// of a reserved destruction. The receipt's ack is claimed by the next
/// outbound group selected for writing on either connection, as every ack
/// is; the woken writer, once it has nothing else to write, sends any ack
/// still unclaimed on its own, so it never waits for the next call. Without
/// an invoke connection the ack waits for the next group selected.
#[derive(Default)]
struct AckWake {
    waiting: AtomicBool,
    writer: Mutex<Option<ResponseWake>>,
}

impl AckWake {
    fn set_writer(&self, writer: Option<ResponseWake>) {
        *self
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = writer;
    }

    fn notify(&self) {
        self.waiting.store(true, Ordering::Release);
        if let Some(writer) = self
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            writer.wake();
        }
    }

    fn take(&self) -> bool {
        self.waiting.swap(false, Ordering::AcqRel)
    }
}

struct Host {
    workers: Vec<CommandSender>,
    usage: UsageBoard,
    invoke_queues: Vec<SharedInvokeQueue>,
    destroy_lanes: Vec<SharedDestroyLane>,
    ack_wake: Arc<AckWake>,
    logs: Arc<LogQueue>,
    terminal_receipts: SharedTerminalReceipts,
    registry: SharedRegistry,
    /// The sizes of the Host's rooms.
    rooms: net::Sizes,
    /// The Manager's connection can receive the byte response format.
    invoke_response_bytes: bool,
    /// Taken in a hold of the lifecycle lock, given back in one or out of it.
    seats: Arc<Seats>,
    diagnostics: Option<Emitter>,
    /// One way (`Host::shut`): the Host accepts no further request itself.
    shut: AtomicBool,
    /// What the net thread is asked, and where it takes that from once it is started.
    asks: net::AskSender,
    asked: Mutex<Option<net::AskReceiver>>,
}

impl Host {
    fn new_invoke_queues(
        worker_count: usize,
        counters: Option<&Arc<HostCounters>>,
    ) -> Vec<SharedInvokeQueue> {
        (0..worker_count)
            .map(|_| {
                Arc::new(Mutex::new(WorkerInvokeQueue::new_with_counters(
                    counters.cloned(),
                )))
            })
            .collect()
    }

    /// Starts the net thread on the road the Manager passed. One that cannot be
    /// started closes the road, and nothing answers what it was to be asked.
    fn open_road(self: &Arc<Self>, road: OwnedFd) {
        let Some(asked) = self
            .asked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        else {
            return;
        };
        let host = Arc::downgrade(self);
        net::open(
            road,
            self.workers.len(),
            front::FrontHost::new(Arc::downgrade(self)),
            self.rooms,
            Box::new(move |worker| {
                if let Some(host) = host.upgrade()
                    && let Some(sender) = host.workers.get(usize::from(worker))
                {
                    sender.nudge();
                }
            }),
            asked,
        );
    }

    fn ask(&self, ask: net::Ask) {
        // It fails only when the net thread could not be started, which closed the road.
        let _ = self.asks.send(ask);
    }

    fn new_destroy_lanes(worker_count: usize) -> Vec<SharedDestroyLane> {
        (0..worker_count)
            .map(|_| Arc::new(Mutex::new(VecDeque::with_capacity(MAX_TASKS))))
            .collect()
    }

    fn new_shared(
        workers: Vec<CommandSender>,
        usage: UsageBoard,
        logs: Arc<LogQueue>,
        terminal_receipts: SharedTerminalReceipts,
        registry: SharedRegistry,
        invoke_queues: Vec<SharedInvokeQueue>,
        destroy_lanes: Vec<SharedDestroyLane>,
        ack_wake: Arc<AckWake>,
        rooms: net::Sizes,
        invoke_response_bytes: bool,
    ) -> Self {
        let (asks, asked) = net::asks();
        Self {
            invoke_queues,
            destroy_lanes,
            ack_wake,
            workers,
            usage,
            logs,
            terminal_receipts,
            registry,
            rooms,
            invoke_response_bytes,
            seats: rooms.seats(),
            diagnostics: None,
            shut: AtomicBool::new(false),
            asks,
            asked: Mutex::new(Some(asked)),
        }
    }

    /// Run on noticing the end of the road, or of the control or invoke stream: the Manager can
    /// no longer follow what the Host does, so from here on it accepts no more requests itself.
    /// This stops new ones only: those already accepted go on.
    fn shut(&self) {
        self.shut.store(true, Ordering::SeqCst);
        // By the asks' channel, so the drain does not wait behind the workers' commands.
        self.ask(net::Ask::Drain);
    }

    fn registry(&self) -> MutexGuard<'_, Registry> {
        self.registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn try_registry(&self) -> Result<MutexGuard<'_, Registry>, HostError> {
        match self.registry.try_lock() {
            Ok(registry) => Ok(registry),
            Err(TryLockError::Poisoned(poisoned)) => Ok(poisoned.into_inner()),
            Err(TryLockError::WouldBlock) => Err(HostError {
                code: "worker_busy",
                message: "host control state is busy",
            }),
        }
    }

    /// Admits an Initialize to its task's worker and returns at once. The
    /// task enters Initializing and the command is queued in one hold of the
    /// lifecycle lock, so a refusal leaves the task as it was. The worker
    /// completes the task's state and sends the reply; `wake` wakes the
    /// connection's writer for it.
    fn admit_initialize(
        &self,
        request_id: String,
        key: TaskKey,
        deadline: Option<Instant>,
        wake: Option<ResponseWake>,
    ) -> Result<InitializeResponseTicket, HostError> {
        let mut registry = self.registry();
        registry.apply_prepare_result(&key);
        let entry = registry.tasks.get_mut(&key).ok_or(HostError {
            code: "unknown_task",
            message: "unknown task",
        })?;
        if entry.phase != TaskPhase::Prepared {
            return Err(HostError {
                code: "task_busy",
                message: "task state transition is in progress",
            });
        }
        if entry.termination.is_some() {
            return Err(HostError {
                code: "task_terminating",
                message: "task is terminating",
            });
        }
        if entry.initialized {
            return Err(HostError {
                code: "task_already_initialized",
                message: "task module is already initialized",
            });
        }
        let worker_id = entry.worker_id;
        let gate = Arc::new(ExecutionStartGate::new());
        let (reply, response) = mpsc::sync_channel(1);
        self.send(
            worker_id,
            WorkerCommand::Initialize {
                key,
                deadline: deadline.unwrap_or_else(Instant::now),
                gate: Arc::clone(&gate),
                reply,
                wake,
            },
        )?;
        entry.phase = TaskPhase::Initializing;
        entry.active_gate = Some(gate);
        Ok(InitializeResponseTicket {
            request_id,
            deadline,
            worker_id,
            response,
            sequence: 0,
        })
    }

    fn admit_control(
        &self,
        request: Request,
        priority_at: Instant,
    ) -> Result<ControlAdmission, HostError> {
        let request_id = request.request_id;
        match (request.method, request.key, request.payload) {
            (Method::Prepare, key, RequestPayload::Prepare(payload)) => {
                self.admit_prepare(request_id, key, payload, priority_at)
            }
            (Method::End, key, RequestPayload::End(payload)) => {
                self.admit_end(request_id, key, payload.mode)
            }
            (Method::Forget, key, RequestPayload::ForgetReceipt(receipt)) => {
                self.admit_forget_receipt(request_id, key, receipt)
            }
            (Method::Stats, key, RequestPayload::Empty) => self.admit_stats(request_id, key),
            _ => Err(HostError {
                code: "invalid_request",
                message: "request payload does not match method",
            }),
        }
    }

    fn reserve_control_operation(registry: &mut Registry) -> Result<u64, HostError> {
        if registry.pending_owner_operations.len() >= CONTROL_OWNER_OPERATION_CAPACITY {
            return Err(HostError {
                code: "worker_busy",
                message: "host control operation capacity is full",
            });
        }
        let operation_id = registry
            .next_control_operation_id
            .checked_add(1)
            .ok_or(HostError {
                code: "worker_busy",
                message: "host control operation identity space is exhausted",
            })?;
        registry.next_control_operation_id = operation_id;
        registry.pending_owner_operations.insert(operation_id);
        Ok(operation_id)
    }

    fn admit_prepare(
        &self,
        request_id: String,
        key: TaskKey,
        payload: PreparePayload,
        priority_at: Instant,
    ) -> Result<ControlAdmission, HostError> {
        let mut registry = self.try_registry()?;
        registry.apply_prepare_results();
        if registry.tasks.contains_key(&key) {
            return Err(HostError {
                code: "duplicate_task",
                message: "task key is already prepared",
            });
        }
        if registry.tasks.len() >= MAX_TASKS {
            return Err(HostError {
                code: "host_capacity",
                message: "host task capacity is full",
            });
        }
        let previous_operation_id = registry.next_control_operation_id;
        // A worker's load, as of now: the Invokes accepted for its tasks and
        // not yet answered, and its tasks being initialized. A task stays on
        // the worker chosen here.
        let mut load = vec![0; self.workers.len()];
        for entry in registry.tasks.values() {
            load[usize::from(entry.worker_id)] +=
                entry.accepted_invokes + usize::from(entry.phase == TaskPhase::Initializing);
        }
        let worker_id = least_loaded_worker(&load, registry.next_worker) as u16;
        let worker_sender = self
            .workers
            .get(usize::from(worker_id))
            .ok_or_else(internal_worker_error)?;
        let operation_id = Self::reserve_control_operation(&mut registry)?;
        let phase_version = 1;
        let token = Arc::new(ControlOperationToken {
            key: key.clone(),
            worker_id,
            expected_phase: TaskPhase::Preparing,
            phase_version,
            operation_id,
            outcome: OnceLock::new(),
        });
        registry.tasks.insert(
            key.clone(),
            TaskEntry {
                worker_id,
                phase: TaskPhase::Preparing,
                termination: None,
                initialized: false,
                active_gate: None,
                invoke_gates: Vec::new(),
                accepted_invokes: 0,
                invoke_running: false,
                turn_gate: None,
                waiting: false,
                phase_version,
                owner_operation: Some(Arc::clone(&token)),
                kill_override: Arc::new(AtomicBool::new(false)),
                unsent_bytes: Arc::default(),
            },
        );
        let (reply, response) = mpsc::sync_channel(1);
        let command = WorkerCommand::Prepare {
            code_utf8: payload.code_utf8,
            heap_bytes: payload.heap_bytes,
            env: payload.env,
            bindings: payload.bindings,
            owner_token: token,
            reply,
        };
        if worker_sender.send(command).is_err() {
            registry.tasks.remove(&key);
            registry.pending_owner_operations.remove(&operation_id);
            registry.next_control_operation_id = previous_operation_id;
            return Err(worker_unavailable());
        }
        // The queued command pins this Preparing entry and its owner slot
        // until the worker publishes its outcome. Only applying that outcome
        // can change or remove the entry.
        registry.next_worker = usize::from(worker_id) + 1;
        Ok(ControlAdmission::Pending(ControlResponseTicket {
            request_id,
            priority_at,
            response,
            response_published: false,
            sequence: 0,
        }))
    }

    /// End(key, mode), for any entry. The answer is decided in one hold of
    /// the lifecycle and receipt locks: `ended` with a copy of the task's
    /// receipt if it exists, else `accepted`, which means a receipt will
    /// exist: an idle task's destruction is reserved before the answer. A
    /// running one's is reserved by the worker as its last run ends there, a
    /// term's once no Invoke of it waits either; a kill does not wait for the
    /// waiting ones, which the worker ends before the destruction;
    /// when a term leaves accepted Invokes to enter, by the worker as the
    /// last of them ends there, or, if that one never reaches the worker, by
    /// its completion on the connection. A
    /// kill overrides a term until the receipt's cause is chosen. An
    /// Initialize that has not crossed its entry gate does not cross it.
    fn admit_end(
        &self,
        request_id: String,
        key: TaskKey,
        mode: EndMode,
    ) -> Result<ControlAdmission, HostError> {
        let mode = match mode {
            EndMode::Term => TerminationMode::Drain,
            EndMode::Kill => TerminationMode::Kill,
        };
        let mut registry = self.try_registry()?;
        registry.apply_prepare_result(&key);
        let entry = registry.tasks.get(&key).ok_or(HostError {
            code: "unknown_task",
            message: "unknown task",
        })?;
        let worker_id = entry.worker_id;
        let raised = Some(match (entry.termination, mode) {
            (Some(TerminationMode::Kill), _) | (_, TerminationMode::Kill) => TerminationMode::Kill,
            _ => TerminationMode::Drain,
        });
        let kill = raised == Some(TerminationMode::Kill);
        // The Initialize gate, when there is one, comes first: its entry is
        // decided in this hold, together with the answer.
        let initialize_gate = entry.active_gate.is_some();
        let gate_arcs: Vec<_> = if kill {
            entry
                .active_gate
                .iter()
                .chain(entry.invoke_gates.iter())
                .chain(entry.turn_gate.iter())
                .cloned()
                .collect()
        } else {
            entry.active_gate.iter().cloned().collect()
        };
        let queue = self
            .invoke_queues
            .get(usize::from(worker_id))
            .ok_or_else(internal_worker_error)?;
        let mut queue = try_lock_control(queue, "worker scheduler is busy")?;
        let mut gate_guards = Vec::with_capacity(gate_arcs.len());
        for gate in &gate_arcs {
            gate_guards.push(gate.try_lock_for_control().map_err(|_| HostError {
                code: "worker_busy",
                message: "worker execution gate is busy",
            })?);
        }
        let mut deadline_guard = if gate_guards.iter().any(|guard| guard.token().is_some()) {
            Some(
                DeadlineRegistry::global()
                    .try_lock_for_control()
                    .map_err(|_| HostError {
                        code: "worker_busy",
                        message: "execution deadline state is busy",
                    })?,
            )
        } else {
            None
        };
        let receipts = try_lock_control(
            &self.terminal_receipts,
            "host terminal receipt state is busy",
        )?;
        if let Some(receipt) = receipts.get(&key) {
            let result = EndResult {
                state: EndState::Ended,
                receipt: Some(receipt.ack.clone()),
            };
            return Ok(ControlAdmission::Direct(success_response(
                &request_id,
                &result,
            )?));
        }
        let entry = registry
            .tasks
            .get_mut(&key)
            .expect("validated task remains");
        if matches!(entry.phase, TaskPhase::Preparing | TaskPhase::Terminated) {
            // Preparing: another call owns the entry now.
            // Terminated without a receipt does not occur.
            return Err(HostError {
                code: "task_busy",
                message: "task state transition is in progress",
            });
        }
        entry.termination = raised;
        let mut active_tokens = Vec::new();
        let mut cancelled_invokes = Vec::new();
        let mut reservation_freed = false;
        if kill {
            // Read when the receipt's cause is chosen, under the receipt lock
            // held here: a destruction not yet published ends as a kill.
            entry.kill_override.store(true, Ordering::Release);
            for guard in &mut gate_guards {
                if let Some(published) = guard.request_kill_pending() {
                    active_tokens.push(published.token);
                }
            }
            // Its Invokes that have not entered never enter: the waiting ones
            // and the one scheduled to the worker, whose command may wait
            // behind other tasks' work there.
            (cancelled_invokes, reservation_freed) = queue.cancel_not_entered(&key, |_| true);
        }
        // An Initialize that has not crossed its entry gate never crosses it
        // now: a kill is pending on its gate, or a term cancels it here. The
        // worker that would run it checks the task before entry, under the
        // lifecycle lock held here.
        // Whether it is held off is whether it has entered, nothing else: a
        // token already retired by a missed deadline needs no cancelling.
        let initialize_held_off = initialize_gate
            && entry.phase == TaskPhase::Initializing
            && gate_guards.first_mut().is_some_and(|guard| {
                if guard.has_entered() {
                    return false;
                }
                if !kill {
                    let _ = guard.cancel_before_entry(deadline_guard.as_mut());
                }
                true
            });
        let idle = entry.phase == TaskPhase::Prepared
            && entry.accepted_invokes == 0
            && entry.active_gate.is_none();
        // No Invoke of the task runs and none may enter (a kill cancelled
        // them above): nothing of the task runs again. Invokes that ended,
        // or were cancelled, before their answers were completed still count
        // as accepted; their completions leave the reservation as it is.
        let invokes_ended = entry.phase == TaskPhase::Invoking
            && !entry.invoke_running
            && (kill || !entry.waiting)
            && !queue.has_unentered(&key);
        if idle || initialize_held_off || invokes_ended {
            // End answers at once; the receipt follows at the worker's next
            // turn, ahead of the held-off Initialize and of other tasks' work
            // queued there.
            self.reserve_destruction(&key, entry);
        }
        // Otherwise the task is Terminating (its destruction is pending), an
        // entered Initialize or Invoke runs, or a term leaves accepted
        // Invokes to enter. The worker reserves the destruction as the last
        // run ends there with no accepted Invoke left to enter. If the last
        // accepted Invoke never reaches the worker (it expires or its
        // connection closes), the connection's completion of the last of
        // them reserves it instead.
        drop(receipts);
        drop(gate_guards);
        drop(queue);
        drop(registry);
        if let Some(deadline_guard) = deadline_guard.as_mut() {
            for token in &active_tokens {
                let _ = deadline_guard.terminate(token);
            }
        }
        drop(deadline_guard);
        if reservation_freed && let Some(queue) = self.invoke_queues.get(usize::from(worker_id)) {
            // The worker's reservation was the killed task's: the next task's
            // work is scheduled now.
            let mut queue = queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.promote_worker_queue(worker_id, &mut queue);
        }
        if !cancelled_invokes.is_empty() {
            Self::fail_queued_invokes(
                cancelled_invokes
                    .into_iter()
                    .map(|work| (key.clone(), work))
                    .collect(),
                HostError {
                    code: "task_terminating",
                    message: "task was killed before invoke execution",
                },
            );
        }
        let result = EndResult {
            state: EndState::Accepted,
            receipt: None,
        };
        Ok(ControlAdmission::Direct(success_response(
            &request_id,
            &result,
        )?))
    }

    /// Forget(receipt): releases the task the complete receipt names, once
    /// its receipt is published with Terminated and the invoke scheduler
    /// holds nothing of it. A cancelled command may still sit in the
    /// worker's queue; it names a reservation that no longer exists, and the
    /// worker drops it.
    /// A receipt that is not the task's is invalid_request.
    fn admit_forget_receipt(
        &self,
        request_id: String,
        key: TaskKey,
        named: DestroyAck,
    ) -> Result<ControlAdmission, HostError> {
        let mismatch = HostError {
            code: "invalid_request",
            message: "the named receipt is not the task's",
        };
        // The named form neither replays nor retains an answer: forgotten
        // means this call released the task.
        let mut registry = self.try_registry()?;
        registry.apply_prepare_result(&key);
        let Some(entry) = registry.tasks.get(&key) else {
            return Err(mismatch);
        };
        let worker_id = entry.worker_id;
        let terminated = entry.phase == TaskPhase::Terminated;
        let queue = self
            .invoke_queues
            .get(usize::from(worker_id))
            .ok_or_else(internal_worker_error)?;
        let mut queue = try_lock_control(queue, "worker scheduler is busy")?;
        let mut terminal_receipts = try_lock_control(
            &self.terminal_receipts,
            "host terminal receipt state is busy",
        )?;
        if terminal_receipts.get(&key).map(|receipt| &receipt.ack) != Some(&named) {
            return Err(mismatch);
        }
        if !terminated || !queue.remove_task_if_idle(&key) {
            return Err(HostError {
                code: "task_busy",
                message: "the task cannot be forgotten yet",
            });
        }
        registry.tasks.remove(&key);
        terminal_receipts.remove(&key);
        Ok(ControlAdmission::Direct(success_response(
            &request_id,
            &forgotten_result(),
        )?))
    }

    /// Answers from the usage the task's worker published at its last
    /// completed Initialize or Invoke, and from nothing else: it takes no
    /// lifecycle lock and asks no worker, so a worker that is running a call
    /// does not make the answer fail. A task with nothing on the board (its
    /// Initialize has not completed, or it was destroyed) has nothing to
    /// report.
    fn admit_stats(&self, request_id: String, key: TaskKey) -> Result<ControlAdmission, HostError> {
        let usage = self.usage.get(&key).ok_or_else(stats_unavailable)?;
        Ok(ControlAdmission::Direct(success_response(
            &request_id,
            &StatsResult {
                heap_used_bytes: usage.heap_used_bytes,
                heap_limit_bytes: usage.heap_limit_bytes,
                external_bytes: usage.external_bytes,
                cpu_ns: usage.cpu_ns,
            },
        )?))
    }

    fn finish_control_operation(
        &self,
        ticket: &ControlResponseTicket,
        reply: WorkerReply,
    ) -> Option<Response> {
        if ticket.response_published {
            return None;
        }
        let response = match reply.result {
            Ok(WorkerResult::Unit) => {
                success_response(&ticket.request_id, &PrepareResult { prepared: true })
            }
            Ok(_) => Err(internal_worker_error()),
            Err(error) => Err(error),
        }
        .unwrap_or_else(|error| failure_response(&ticket.request_id, error));
        Some(response)
    }

    /// Reserves the task's one pending destruction and moves it to
    /// Terminating, in the caller's lifecycle hold. Only for a task with
    /// nothing running and nothing that may still enter; accepted Invokes
    /// whose answers are not yet completed may remain, and their completions
    /// leave the reservation as it is. Its worker carries it out at its next turn
    /// and publishes the receipt together with Terminated; the reservation
    /// cannot be refused, so a task accepted to end always gets its receipt.
    fn reserve_destruction(&self, key: &TaskKey, entry: &mut TaskEntry) {
        let worker = usize::from(entry.worker_id);
        reserve_destruction_on_lane(self.destroy_lanes.get(worker), key, entry);
        if let Some(sender) = self.workers.get(worker) {
            let _ = sender.send(WorkerCommand::Wake);
        }
    }

    fn enqueue_invoke_with_receipt(
        &self,
        key: TaskKey,
        input_json: String,
        deadline: Instant,
        invoke_sequence: u64,
        diagnostic: Option<Invocation>,
        wake: Option<CallerWake>,
    ) -> Result<InvokeTicket, InvokeAdmissionError> {
        let mut registry = self.registry();
        registry.apply_prepare_result(&key);
        let length = input_json.len();
        let (mut ticket, seat) = self.admit_invoke(
            &mut registry,
            key,
            input_json,
            // Refuses nothing while the Host accepts no request itself: the Manager counts its
            // unanswered calls against bounds no looser than these.
            |seats, key| seats.take(key, length),
            deadline,
            invoke_sequence,
            diagnostic,
            wake,
        )?;
        ticket._seat = Some(seat);
        Ok(ticket)
    }

    /// Admits an Invoke in the caller's lifecycle hold: the task's state and limits are read
    /// in it, after the caller applies the task's Prepare result. `seat` takes the call's room in
    /// the Host's seats, or refuses it, once the task is known to take calls.
    fn admit_invoke<S>(
        &self,
        registry: &mut Registry,
        key: TaskKey,
        input_json: String,
        seat: impl FnOnce(&Arc<Seats>, &TaskKey) -> Option<S>,
        deadline: Instant,
        invoke_sequence: u64,
        diagnostic: Option<Invocation>,
        wake: Option<CallerWake>,
    ) -> Result<(InvokeTicket, S), InvokeAdmissionError> {
        let (reply, response) = mpsc::sync_channel(1);
        let entry = registry.tasks.get_mut(&key).ok_or(HostError {
            code: "unknown_task",
            message: "unknown task",
        })?;
        if entry.phase != TaskPhase::Prepared && entry.phase != TaskPhase::Invoking {
            return Err(InvokeAdmissionError::Host(HostError {
                code: "task_busy",
                message: "task state transition is in progress",
            }));
        }
        if entry.termination.is_some() {
            return Err(InvokeAdmissionError::Host(HostError {
                code: "task_terminating",
                message: "task is terminating",
            }));
        }
        if !entry.initialized {
            return Err(InvokeAdmissionError::Host(HostError {
                code: "task_not_initialized",
                message: "task module is not initialized",
            }));
        }
        if entry.accepted_invokes >= MAX_ACCEPTED_INVOKES_PER_TASK {
            if let Some(diagnostic) = &diagnostic {
                diagnostic.emit(&key, InvokeEvent::QueueFull(MAX_ACCEPTED_INVOKES_PER_TASK));
            }
            return Err(InvokeAdmissionError::Rejected(HostError {
                code: "worker_busy",
                message: "task invoke queue is full",
            }));
        }
        let Some(seat) = seat(&self.seats, &key) else {
            if let Some(diagnostic) = &diagnostic {
                diagnostic.emit(&key, InvokeEvent::NoRoom);
            }
            return Err(InvokeAdmissionError::Rejected(HostError {
                code: "worker_busy",
                message: "task invoke queue is full",
            }));
        };
        let worker_id = entry.worker_id;
        let gate = Arc::new(ExecutionStartGate::for_invoke(diagnostic.clone()));
        let entered_reservation = Arc::new(Mutex::new(None));
        let work = QueuedInvoke {
            invoke_sequence,
            input_json,
            deadline,
            gate: Arc::clone(&gate),
            entered_reservation: Arc::clone(&entered_reservation),
            reply,
            wake,
        };
        let queue_mutex = self
            .invoke_queues
            .get(usize::from(worker_id))
            .ok_or_else(internal_worker_error)?;
        let mut queue = queue_mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let classified_at = Instant::now();
        match queue.admit(key.clone(), work, deadline, classified_at) {
            WorkerQueueAdmission::Start { key, scheduled } => {
                entry.accepted_invokes += 1;
                entry.invoke_gates.push(Arc::clone(&gate));
                entry.phase = TaskPhase::Invoking;
                self.begin_scheduled_invoke(worker_id, &mut queue, key, scheduled);
            }
            WorkerQueueAdmission::Queued => {
                entry.accepted_invokes += 1;
                entry.invoke_gates.push(Arc::clone(&gate));
                entry.phase = TaskPhase::Invoking;
            }
            WorkerQueueAdmission::Expired { value } => {
                drop(value);
                return Err(InvokeAdmissionError::QueueExpired(
                    ErrorPublication::classified(
                        ErrorPublicationKind::QueueDeadlineExceeded,
                        classified_at,
                    ),
                ));
            }
            WorkerQueueAdmission::Full { value } => {
                if let Some(diagnostic) = &diagnostic {
                    diagnostic.emit(&key, InvokeEvent::QueueFull(MAX_WAITING_PER_TASK));
                }
                drop(value);
                return Err(InvokeAdmissionError::Rejected(HostError {
                    code: "worker_busy",
                    message: "task invoke queue is full",
                }));
            }
            WorkerQueueAdmission::TicketExhausted { value } => {
                drop(value);
                return Err(InvokeAdmissionError::Host(HostError {
                    code: "worker_busy",
                    message: "task invoke queue identity space is exhausted",
                }));
            }
        }
        let ticket = InvokeTicket {
            key,
            invoke_sequence,
            worker_id,
            gate,
            entered_reservation,
            response,
            _seat: None,
        };
        Ok((ticket, seat))
    }

    fn begin_scheduled_invoke(
        &self,
        worker_id: u16,
        queue: &mut WorkerInvokeQueue<QueuedInvoke>,
        key: TaskKey,
        scheduled: ScheduledInvoke,
    ) {
        let command = WorkerCommand::Invoke {
            key: key.clone(),
            scheduled,
        };
        let send_error = match self.workers.get(usize::from(worker_id)) {
            None => Some(internal_worker_error()),
            Some(sender) => sender.send(command).err().map(|_| worker_unavailable()),
        };
        if let Some(error) = send_error
            && let Some(work) = queue.cancel_scheduled(&key, scheduled)
        {
            work.gate.cancel_before_entry();
            work.send_reply(WorkerReply::plain(Err(error)));
            self.promote_worker_queue(worker_id, queue);
        }
    }

    fn promote_worker_queue(&self, worker_id: u16, queue: &mut WorkerInvokeQueue<QueuedInvoke>) {
        loop {
            let classified_at = Instant::now();
            let promotion = queue.start_next_for_worker(classified_at);
            Self::fail_expired_queued_invokes(promotion.expired, classified_at);
            Self::fail_queued_invokes(
                promotion.ticket_exhausted,
                HostError {
                    code: "worker_busy",
                    message: "task invoke queue identity space is exhausted",
                },
            );
            let Some((key, scheduled)) = promotion.scheduled else {
                return;
            };
            let was_active = queue.is_active(&key);
            self.begin_scheduled_invoke(worker_id, queue, key.clone(), scheduled);
            if queue.is_active(&key) && !was_active {
                return;
            }
        }
    }

    fn fail_queued_invokes(invokes: Vec<(TaskKey, QueuedInvoke)>, error: HostError) {
        for (_, invoke) in invokes {
            invoke.gate.cancel_before_entry();
            invoke.send_reply(WorkerReply::plain(Err(error)));
        }
    }

    fn fail_expired_queued_invokes(invokes: Vec<(TaskKey, QueuedInvoke)>, classified_at: Instant) {
        for (_, invoke) in invokes {
            invoke.gate.cancel_before_entry();
            invoke.send_reply(WorkerReply::queued_expiry(classified_at));
        }
    }

    fn expire_queued_invokes(&self, worker_id: u16, now: Instant) {
        let Some(queue) = self.invoke_queues.get(usize::from(worker_id)) else {
            return;
        };
        let mut queue = queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::fail_expired_queued_invokes(queue.expire(now), now);
        self.promote_worker_queue(worker_id, &mut queue);
    }

    /// For the Manager's connection that has closed, the one a Host has for Invokes: the task's
    /// calls that came by it and have not entered are ended. Those of requests the Host accepted
    /// stay, and the worker's next is scheduled.
    fn cancel_queued_invokes(&self, worker_id: u16, key: &TaskKey) {
        let Some(queue) = self.invoke_queues.get(usize::from(worker_id)) else {
            return;
        };
        let mut queue = queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (cancelled, _) = queue.cancel_not_entered(key, |work| {
            matches!(work.wake, Some(CallerWake::Connection(_)))
        });
        Self::fail_queued_invokes(
            cancelled
                .into_iter()
                .map(|work| (key.clone(), work))
                .collect(),
            HostError {
                code: "task_terminating",
                message: "invoke connection closed before execution",
            },
        );
        self.promote_worker_queue(worker_id, &mut queue);
    }

    fn complete_invoke(
        &self,
        ticket: InvokeTicket,
        response: WorkerReply,
    ) -> Result<InvokeOutput, HostError> {
        let result = match response.result {
            Ok(WorkerResult::Output(output)) => Ok(output),
            Ok(_) => Err(internal_worker_error()),
            Err(error) => Err(error),
        };
        {
            let mut registry = self.registry();
            // A completion acts on the task only while the task still holds
            // its gate: a task released and prepared again under the same key
            // is another task.
            let owned = registry.tasks.get(&ticket.key).is_some_and(|entry| {
                entry
                    .invoke_gates
                    .iter()
                    .any(|gate| Arc::ptr_eq(gate, &ticket.gate))
            });
            let terminal = owned
                && self
                    .terminal_receipts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .contains_key(&ticket.key);
            let entered_reservation = ticket
                .entered_reservation
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            let queue_mutex = self
                .invoke_queues
                .get(usize::from(ticket.worker_id))
                .ok_or_else(internal_worker_error)?;
            let mut queue = queue_mutex
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let classified_at = Instant::now();
            let expired = entered_reservation
                .map(|reservation| queue.finish(&ticket.key, reservation, classified_at))
                .unwrap_or_default()
                .into_iter()
                .map(|work| (ticket.key.clone(), work))
                .collect();
            Self::fail_expired_queued_invokes(expired, classified_at);
            if terminal {
                let cancelled = queue.cancel_waiting(&ticket.key, |_| true);
                Self::fail_queued_invokes(
                    cancelled
                        .into_iter()
                        .map(|work| (ticket.key.clone(), work))
                        .collect(),
                    HostError {
                        code: "task_terminating",
                        message: "task was destroyed before invoke execution",
                    },
                );
            }
            self.promote_worker_queue(ticket.worker_id, &mut queue);
            let Some(entry) = registry.tasks.get_mut(&ticket.key).filter(|_| owned) else {
                return result;
            };
            entry.accepted_invokes = entry.accepted_invokes.saturating_sub(1);
            entry
                .invoke_gates
                .retain(|gate| !Arc::ptr_eq(gate, &ticket.gate));
            if terminal {
                entry.phase = TaskPhase::Terminated;
            } else if entry.phase == TaskPhase::Terminating {
                // The End or the worker reserved the task's destruction when
                // nothing of it could run again: it stays the one reserved.
            } else if entry.accepted_invokes == 0 {
                if entry.termination.is_some() {
                    // This is the last completion of the Invokes a term left
                    // to enter. The worker did not reserve: as its last run
                    // ended, one of them had still to reach it, and that one
                    // expired waiting or lost its connection. This Invoke
                    // itself may have run. The destruction is reserved now.
                    self.reserve_destruction(&ticket.key, entry);
                } else {
                    entry.phase = TaskPhase::Prepared;
                }
            } else {
                entry.phase = TaskPhase::Invoking;
            }
        }
        result
    }

    fn classify_error_publication(
        &self,
        ticket: &InvokeTicket,
        reply: &WorkerReply,
    ) -> Option<ErrorPublication> {
        let error = reply.result.as_ref().err()?;
        let receipts = self
            .terminal_receipts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let receipt = receipts.get(&ticket.key);
        match reply.error_publication {
            Some(publication)
                if publication.kind == ErrorPublicationKind::QueueDeadlineExceeded
                    && error.code == "queue_deadline_exceeded"
                    && !ticket.gate.has_entered()
                    && !receipt.is_some_and(|receipt| {
                        receipt.ack.key == ticket.key
                            && receipt.ack.invoke_sequence == ticket.invoke_sequence
                    }) =>
            {
                Some(publication)
            }
            Some(publication)
                if publication.kind == ErrorPublicationKind::ActiveDeadlineExceeded
                    && error.code == "deadline_exceeded"
                    && ticket.gate.has_entered()
                    && receipt.is_some_and(|receipt| {
                        receipt.ack.key == ticket.key
                            && receipt.ack.cause == DestroyCause::Timeout
                            && receipt.ack.execution_kind == DestroyExecutionKind::Invoke
                            && receipt.ack.invoke_sequence == ticket.invoke_sequence
                    }) =>
            {
                Some(publication)
            }
            Some(_) | None => None,
        }
    }

    fn claim_pending_terminal_events(&self) -> Vec<DestroyAck> {
        let mut receipts = self
            .terminal_receipts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        receipts
            .values_mut()
            .filter_map(|receipt| {
                if receipt.event_sent || receipt.event_claimed {
                    return None;
                }
                receipt.event_claimed = true;
                Some(receipt.ack.clone())
            })
            .collect()
    }

    fn complete_terminal_event_delivery(&self, ack: &DestroyAck, sent: bool) {
        if let Some(receipt) = self
            .terminal_receipts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(&ack.key)
            && receipt.ack == *ack
        {
            receipt.event_claimed = false;
            receipt.event_sent = sent;
        }
    }

    fn send(&self, worker_id: u16, command: WorkerCommand) -> Result<(), HostError> {
        let sender = self
            .workers
            .get(usize::from(worker_id))
            .ok_or_else(internal_worker_error)?;
        sender.send(command).map_err(|_| worker_unavailable())
    }
}

/// The task's destruction pushed onto its worker's lane, in the caller's
/// lifecycle hold (Host::reserve_destruction).
fn reserve_destruction_on_lane(
    lane: Option<&SharedDestroyLane>,
    key: &TaskKey,
    entry: &mut TaskEntry,
) {
    let cause = if entry.termination == Some(TerminationMode::Kill) {
        DestroyCause::Kill
    } else {
        DestroyCause::Term
    };
    entry.phase = TaskPhase::Terminating;
    entry.phase_version = entry.phase_version.wrapping_add(1);
    if let Some(lane) = lane {
        lane.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push_back(DestroyRequest {
                key: key.clone(),
                cause,
                kill_override: Arc::clone(&entry.kill_override),
            });
    }
}

/// Completes the task an Initialize was admitted for, on its worker, before
/// the reply is sent: only the task that still holds this Initialize's gate.
/// A destruction reserved here is on this worker's lane, carried out at its
/// next turn.
fn complete_initialization(
    key: &TaskKey,
    gate: &Arc<ExecutionStartGate>,
    initialized: bool,
    registry: &SharedRegistry,
    terminal_receipts: &SharedTerminalReceipts,
    destroy_lane: &SharedDestroyLane,
) {
    let mut registry = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let terminal = terminal_receipts
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(key);
    if let Some(entry) = registry.tasks.get_mut(key).filter(|entry| {
        entry
            .active_gate
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, gate))
    }) {
        entry.active_gate = None;
        if initialized {
            entry.initialized = true;
        }
        if entry.phase != TaskPhase::Initializing {
            // An End held this Initialize off before entry and already
            // reserved the task's destruction.
        } else if terminal {
            entry.phase = TaskPhase::Terminated;
        } else if entry.termination.is_some() {
            // The end asked meanwhile: the task's destruction is reserved
            // now and its receipt published with Terminated.
            reserve_destruction_on_lane(Some(destroy_lane), key, entry);
        } else {
            entry.phase = TaskPhase::Prepared;
        }
    }
}

fn worker_loop(
    shared: WorkerShared,
    receiver: CommandReceiver,
    ack_wake: Arc<AckWake>,
    usage: UsageBoard,
    diagnostics: Option<Emitter>,
    ready: SyncSender<()>,
) {
    let worker_id = shared.worker_id;
    let registry = &shared.registry;
    let terminal_receipts = &shared.terminal_receipts;
    let destroy_lane = &shared.destroy_lane;
    let log_sink = &shared.log_sink;
    let mut worker = Worker::new(worker_id);
    worker.set_diagnostics(diagnostics);
    worker.set_usage_board(usage);
    let mut waiting = WaitingCalls::default();
    let _ = ready.send(());
    loop {
        // A reserved destruction is carried out at the worker's next turn,
        // before the next command. The worker reads its lane before it waits,
        // since a destruction it reserved itself comes with no Wake, and again
        // once it has taken a command, before running it: a destruction
        // reserved while it waited goes ahead of that command. Ending a waiting
        // call can reserve one too, so it comes first.
        waiting::end_overdue(&shared, &mut worker, &mut waiting);
        carry_out_reserved_destructions(&mut worker, &mut waiting, &shared, &ack_wake);
        let command = if waiting.is_empty() {
            // What still comes for calls that are over.
            net::discard(worker_id);
            let Ok(command) = receiver.recv() else {
                break;
            };
            command
        } else {
            // One due turn, then one command: neither holds up the other.
            let ran = waiting::run_due_turn(&shared, &mut worker, &mut waiting);
            match receiver.try_recv() {
                Ok(command) => command,
                Err(mpsc::TryRecvError::Disconnected) => break,
                Err(mpsc::TryRecvError::Empty) if ran => continue,
                Err(mpsc::TryRecvError::Empty) => {
                    let Some(until) = waiting.until() else {
                        continue;
                    };
                    let wait = until.saturating_duration_since(Instant::now());
                    match receiver.recv_timeout(wait) {
                        Ok(command) => command,
                        Err(mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
            }
        };
        carry_out_reserved_destructions(&mut worker, &mut waiting, &shared, &ack_wake);
        match command {
            WorkerCommand::Wake => {}
            WorkerCommand::Prepare {
                code_utf8,
                heap_bytes,
                env,
                bindings,
                owner_token,
                reply,
            } => {
                let result = worker
                    .prepare(
                        owner_token.key.clone(),
                        code_utf8,
                        heap_bytes,
                        env,
                        bindings,
                    )
                    .map_err(host_error_from_engine);
                let outcome = if result.is_ok() {
                    PrepareOutcome::Prepared
                } else {
                    PrepareOutcome::Failed
                };
                // Only this queued command can publish to its token. Once
                // published, the next Registry observer can apply the result.
                let result = match owner_token.outcome.set(outcome) {
                    Ok(()) => result.map(|()| WorkerResult::Unit),
                    Err(_) => Err(worker_unavailable()),
                };
                let _ = reply.send(WorkerReply::plain(result));
            }
            WorkerCommand::Initialize {
                key,
                deadline,
                gate,
                reply: reply_to,
                wake,
            } => {
                let reply = process_prepared_initialization(
                    worker_id,
                    &mut worker,
                    &key,
                    deadline,
                    &gate,
                    registry,
                    terminal_receipts,
                    log_sink,
                );
                let initialized = matches!(reply.result, Ok(WorkerResult::Initialized(..)));
                complete_initialization(
                    &key,
                    &gate,
                    initialized,
                    registry,
                    terminal_receipts,
                    destroy_lane,
                );
                let _ = reply_to.send(reply);
                if let Some(wake) = &wake {
                    wake.wake();
                }
            }
            WorkerCommand::Invoke { key, scheduled } => {
                process_scheduled_invoke(&shared, &mut worker, &mut waiting, key, scheduled);
            }
            WorkerCommand::ReplacedInvoke => {
                // Nothing to begin, but the locks of an entry are taken: what an
                // End does while it holds them is done before the worker's next
                // command.
                let _lifecycle = registry
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let _scheduler = shared
                    .invoke_queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
    }
}

fn process_prepared_initialization(
    worker_id: u16,
    worker: &mut Worker,
    key: &TaskKey,
    deadline: Instant,
    gate: &Arc<ExecutionStartGate>,
    registry: &SharedRegistry,
    terminal_receipts: &SharedTerminalReceipts,
    log_sink: &LogQueue,
) -> WorkerReply {
    let owns_task = |lifecycle: &Registry| {
        lifecycle.tasks.get(key).is_some_and(|entry| {
            entry.worker_id == worker_id
                && entry.phase == TaskPhase::Initializing
                && !entry.initialized
                && entry
                    .active_gate
                    .as_ref()
                    .is_some_and(|active| Arc::ptr_eq(active, gate))
        })
    };
    let lifecycle_changed = || HostError {
        code: "task_terminating",
        message: "creator lifecycle changed before initialization entry",
    };
    // An End may have held this Initialize off and released its source
    // already; it then answers as one refused at entry.
    if !owns_task(
        &registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    ) {
        return WorkerReply::plain(Err(lifecycle_changed()));
    }
    let pending = match worker.allocate_prepared_initialization(key, deadline) {
        Ok(pending) => pending,
        Err(error) => {
            return WorkerReply::plain(Err(host_error_from_engine(error)));
        }
    };

    // The creator lifecycle state and the final gate/deadline publication are
    // one owner transaction. Source transfer happens only after entry wins;
    // V8 module evaluation and isolate/source drops happen after these locks.
    let (attempt, pending) = {
        let lifecycle = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if owns_task(&lifecycle) {
            let result = worker.enter_prepared_initialization(key, deadline, gate, pending);
            (Some(result), None)
        } else {
            (None, Some(pending))
        }
    };

    let result = match attempt {
        Some(GatedInitializationEntry::Entered(entered)) => worker
            .initialize_after_entry(key, entered)
            .map(|_| WorkerResult::Initialized(worker_id, worker.fetches(key)))
            .map_err(host_error_from_engine),
        Some(GatedInitializationEntry::Rejected(rejected)) => worker
            .reject_prepared_initialization(key, rejected)
            .map(|_| WorkerResult::Initialized(worker_id, worker.fetches(key)))
            .map_err(host_error_from_engine),
        None => {
            drop(pending);
            Err(lifecycle_changed())
        }
    };
    let receipt = record_worker_terminal_acks(worker, terminal_receipts, key);
    emit_console_logs(worker, log_sink, key);
    WorkerReply::plain(result).with_receipt(receipt)
}

enum EntryAttemptFailure {
    Lifecycle(HostError),
    Engine(EngineError),
    RejectedToken {
        token: crate::deadline::DeadlineToken,
        killed: bool,
    },
}

fn process_scheduled_invoke(
    shared: &WorkerShared,
    worker: &mut Worker,
    waiting: &mut WaitingCalls,
    key: TaskKey,
    scheduled: ScheduledInvoke,
) {
    let WorkerShared {
        worker_id,
        registry,
        invoke_queue,
        terminal_receipts,
        destroy_lane,
        log_sink,
        ..
    } = shared;
    let worker_id = *worker_id;
    // This is the only scheduled-invoke entry transaction. Its lock order is
    // lifecycle, scheduler, then the deadline/gate locks acquired below.
    // Worker preparation only arms/publishes the token and crosses the entry
    // gate; user JavaScript and isolate destruction run after both locks drop.
    let mut prepared = None;
    let mut failure = None;
    // The count of the task's output not yet written.
    let mut unsent = None;
    let outcome = {
        let mut lifecycle = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut scheduler = invoke_queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        scheduler.begin_with_entry(&key, scheduled, Instant::now(), |pending| {
            let work = &pending.value;
            let current = lifecycle.tasks.get(&key);
            let valid = current.is_some_and(|entry| {
                entry.worker_id == worker_id
                    && entry.phase == TaskPhase::Invoking
                    && entry.initialized
                    && entry
                        .invoke_gates
                        .iter()
                        .any(|candidate| Arc::ptr_eq(candidate, &work.gate))
            });
            if !valid {
                failure = Some(EntryAttemptFailure::Lifecycle(HostError {
                    code: "task_terminating",
                    message: "scheduled invoke is no longer owned by this task",
                }));
                return false;
            }
            match worker.prepare_gated_invoke_entry(
                &key,
                work.deadline,
                work.invoke_sequence,
                &work.gate,
            ) {
                Ok(GatedInvokeEntry::Entered(entry)) => {
                    prepared = Some(entry);
                    // In the same hold as the entry: an End sees the Invoke
                    // either not entered or running.
                    if let Some(task) = lifecycle.tasks.get_mut(&key) {
                        task.invoke_running = true;
                        unsent = Some(Arc::clone(&task.unsent_bytes));
                    }
                    true
                }
                Ok(GatedInvokeEntry::Rejected { token, killed }) => {
                    failure = Some(EntryAttemptFailure::RejectedToken { token, killed });
                    false
                }
                Err(error) => {
                    failure = Some(EntryAttemptFailure::Engine(error));
                    false
                }
            }
        })
    };

    match outcome {
        BeginOutcome::Started(pending) => {
            let mut work = pending.value;
            let replaced = work
                .entered_reservation
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .replace(scheduled);
            assert!(
                replaced.is_none(),
                "an invoke can publish only one entered reservation"
            );
            let prepared = prepared.expect("owner entry published before scheduler activation");
            let entered = prepared.entry_time();
            let answers = TaskRoom::new(&shared.answer_room, unsent.unwrap_or_default());
            let turned = worker.run_turn(
                &key,
                TurnInput::Call {
                    input: work.input_json.as_bytes(),
                    answer_by: waiting::answer_by(entered),
                    wake: work.wake.as_ref().map(CallerWake::downgrade),
                },
                prepared,
                &answers,
            );
            // The request is not read again, however long the call waits.
            work.input_json = String::new();
            waiting::end_turn(
                shared,
                worker,
                waiting,
                &key,
                TurnOf::Call { work, entered },
                turned,
            );
        }
        BeginOutcome::Expired(work) => {
            work.gate.cancel_before_entry();
            end_scheduled_invoke(
                &key,
                &work.gate,
                registry,
                invoke_queue,
                terminal_receipts,
                destroy_lane,
            );
            work.send_reply(WorkerReply::queued_expiry(Instant::now()));
        }
        BeginOutcome::NotEntered(pending) => {
            let work = pending.value;
            let failure = failure.unwrap_or_else(|| {
                EntryAttemptFailure::Lifecycle(HostError {
                    code: "task_terminating",
                    message: "scheduled invoke did not cross owner entry",
                })
            });
            let reply = match failure {
                EntryAttemptFailure::Lifecycle(error) => {
                    work.gate.cancel_before_entry();
                    WorkerReply::plain(Err(error))
                }
                EntryAttemptFailure::Engine(error) => {
                    // Cancelled here, so that a caller that leaves from now on did not end it.
                    work.gate.cancel_before_entry();
                    match error {
                        EngineError::QueueDeadlineExceeded => {
                            WorkerReply::queued_expiry(Instant::now())
                        }
                        error => WorkerReply::plain(Err(host_error_from_engine(error))),
                    }
                }
                EntryAttemptFailure::RejectedToken { token, killed } => {
                    let result = worker
                        .finish_rejected_gated_entry(&key, token, killed)
                        .map_err(host_error_from_engine);
                    let receipt = record_worker_terminal_acks(worker, terminal_receipts, &key);
                    match result {
                        Err(HostError {
                            code: "queue_deadline_exceeded",
                            ..
                        }) => WorkerReply::queued_expiry(Instant::now()),
                        result => WorkerReply::plain(result.map(|_| WorkerResult::Unit)),
                    }
                    .with_receipt(receipt)
                }
            };
            end_scheduled_invoke(
                &key,
                &work.gate,
                registry,
                invoke_queue,
                terminal_receipts,
                destroy_lane,
            );
            emit_console_logs(worker, log_sink, &key);
            work.send_reply(reply);
        }
        BeginOutcome::Cancelled => {}
    }
}

/// A scheduled Invoke was refused at its entry on its worker, before its reply
/// is sent.
fn end_scheduled_invoke(
    key: &TaskKey,
    gate: &Arc<ExecutionStartGate>,
    registry: &SharedRegistry,
    invoke_queue: &SharedInvokeQueue,
    terminal_receipts: &SharedTerminalReceipts,
    destroy_lane: &SharedDestroyLane,
) {
    let mut registry = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // Only the task that still holds this Invoke's gate.
    let Some(entry) = registry.tasks.get_mut(key).filter(|entry| {
        entry
            .invoke_gates
            .iter()
            .any(|candidate| Arc::ptr_eq(candidate, gate))
    }) else {
        return;
    };
    reserve_if_over(key, entry, invoke_queue, terminal_receipts, destroy_lane);
}

/// Something of the task's ended on its worker. If the task was asked to end,
/// none of its accepted work may still enter and none of it waits, nothing of
/// it runs again: its destruction is reserved here, on this worker's lane, in
/// the caller's lifecycle hold, and carried out at the worker's next turn
/// before any other command. The completion of the answer on the connection
/// then finds the task Terminating, or Terminated once the destruction is
/// carried out, or no longer holding its gate, and leaves the phase to the
/// destruction.
fn reserve_if_over(
    key: &TaskKey,
    entry: &mut TaskEntry,
    invoke_queue: &SharedInvokeQueue,
    terminal_receipts: &SharedTerminalReceipts,
    destroy_lane: &SharedDestroyLane,
) {
    if entry.phase != TaskPhase::Invoking
        || entry.termination.is_none()
        || entry.invoke_running
        || entry.waiting
    {
        return;
    }
    // Its run destroyed the task (a kill or a deadline): the receipt is
    // already published, and the completion moves it to Terminated.
    if terminal_receipts
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(key)
    {
        return;
    }
    let unentered = invoke_queue
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .has_unentered(key);
    if !unentered {
        reserve_destruction_on_lane(Some(destroy_lane), key, entry);
    }
}

/// Publishes the receipts the worker recorded during its last call, and
/// returns the one of `key`: the receipt of the task that call ended.
fn record_worker_terminal_acks(
    worker: &mut Worker,
    receipts: &SharedTerminalReceipts,
    key: &TaskKey,
) -> Option<DestroyAck> {
    let Ok(acks) = worker.take_destroy_acks() else {
        return None;
    };
    let mut receipts = receipts
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut own = None;
    for ack in acks {
        if ack.key == *key {
            own = Some(ack.clone());
        }
        receipts.insert(ack.key.clone(), TerminalReceipt::new(ack));
    }
    own
}

/// Carries out the worker's reserved destructions. Each receipt is published
/// together with the task's Terminated phase, in one hold of the lifecycle and
/// receipt locks; its cause is chosen there, so a kill asked before that
/// hold overrides a term.
fn carry_out_reserved_destructions(
    worker: &mut Worker,
    waiting: &mut WaitingCalls,
    shared: &WorkerShared,
    ack_wake: &AckWake,
) {
    let WorkerShared {
        destroy_lane: lane,
        registry,
        terminal_receipts,
        ..
    } = shared;
    loop {
        let Some(request) = lane
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop_front()
        else {
            return;
        };
        // The request is the task's one pending destruction while its phase
        // is Terminating; nothing else runs for the task meanwhile.
        let pending = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .tasks
            .get(&request.key)
            .is_some_and(|entry| entry.phase == TaskPhase::Terminating);
        let destroyed = pending.then(|| {
            waiting.end_task(worker, &request.key);
            worker.destroy_idle(&request.key)
        });
        let mut lifecycle = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut receipts = terminal_receipts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A reservation cannot be refused: a pending destruction that fails
        // and leaves the task no receipt is the Host's failure, and the Host
        // ends, never dropping the reservation.
        if let Some(Err(error)) = &destroyed {
            assert!(
                receipts.contains_key(&request.key),
                "a reserved destruction failed and left no receipt: {error}"
            );
        }
        let mut published = false;
        if let Some(Ok(kind)) = destroyed
            && !receipts.contains_key(&request.key)
        {
            let cause = if request.kill_override.load(Ordering::Acquire) {
                DestroyCause::Kill
            } else {
                request.cause
            };
            let ack = worker.idle_receipt(&request.key, cause, kind);
            receipts.insert(request.key.clone(), TerminalReceipt::new(ack));
            published = true;
        }
        if receipts.contains_key(&request.key)
            && let Some(entry) = lifecycle.tasks.get_mut(&request.key)
            && entry.phase == TaskPhase::Terminating
        {
            entry.phase = TaskPhase::Terminated;
        }
        drop(receipts);
        drop(lifecycle);
        if published {
            // Its ack goes out on its own if no answer claims it first.
            ack_wake.notify();
        }
    }
}

fn active_timeout_publication(
    result: &Result<WorkerResult, HostError>,
    gate: &ExecutionStartGate,
    terminal_receipts: &SharedTerminalReceipts,
    key: &TaskKey,
    invoke_sequence: u64,
) -> Option<ErrorPublication> {
    let error = result.as_ref().err()?;
    if error.code != "deadline_exceeded" || !gate.has_entered() {
        return None;
    }
    let has_exact_timeout_receipt = terminal_receipts
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(key)
        .is_some_and(|receipt| {
            receipt.ack.key == *key
                && receipt.ack.cause == DestroyCause::Timeout
                && receipt.ack.execution_kind == DestroyExecutionKind::Invoke
                && receipt.ack.invoke_sequence == invoke_sequence
        });
    has_exact_timeout_receipt.then(|| {
        ErrorPublication::classified(ErrorPublicationKind::ActiveDeadlineExceeded, Instant::now())
    })
}

fn emit_console_logs(worker: &mut Worker, sink: &LogQueue, key: &TaskKey) {
    let Ok(records) = worker.take_console_logs() else {
        return;
    };
    sink.push_call(key, records);
}

fn host_error_from_engine(error: EngineError) -> HostError {
    match error {
        EngineError::DuplicateTask => HostError {
            code: "duplicate_task",
            message: "task key is already prepared",
        },
        EngineError::UnknownTask => HostError {
            code: "unknown_task",
            message: "unknown task",
        },
        EngineError::InvalidHeapSize => HostError {
            code: "invalid_heap_size",
            message: "heap_bytes must be at least 2883584, the least V8 holds a heap to",
        },
        EngineError::TooLarge => HostError {
            code: "too_large",
            message: "module, input, or output exceeds the size limit",
        },
        EngineError::OutOfMemory => HostError {
            code: "out_of_memory",
            message: "host could not get memory for the result",
        },
        EngineError::TaskAlreadyInitialized => HostError {
            code: "task_already_initialized",
            message: "task module is already initialized",
        },
        EngineError::JsException => HostError {
            code: "js_exception",
            message: "JavaScript execution failed",
        },
        EngineError::InvalidModule => HostError {
            code: "invalid_module",
            message: "module is invalid",
        },
        EngineError::UnsupportedAsync => HostError {
            code: "unsupported_async",
            message: "asynchronous module behavior is unsupported",
        },
        EngineError::UnsupportedImport => HostError {
            code: "unsupported_import",
            message: "module imports are unsupported",
        },
        EngineError::InvalidJson => HostError {
            code: "invalid_json",
            message: "input or output is not valid JSON",
        },
        EngineError::DeadlineExceeded => HostError {
            code: "deadline_exceeded",
            message: "execution deadline elapsed",
        },
        EngineError::QueueDeadlineExceeded => HostError {
            code: "queue_deadline_exceeded",
            message: "invoke deadline elapsed before execution started",
        },
        EngineError::StatsUnavailable => stats_unavailable(),
        EngineError::InvalidInvokeSequence => HostError {
            code: "invalid_request",
            message: "invoke sequence must be positive",
        },
        EngineError::TaskKilled => HostError {
            code: "task_killed",
            message: "task was killed during execution",
        },
        EngineError::WrongThread => internal_worker_error(),
    }
}

fn worker_unavailable() -> HostError {
    HostError {
        code: "worker_unavailable",
        message: "host worker is unavailable",
    }
}

fn queue_deadline_exceeded() -> HostError {
    HostError {
        code: "queue_deadline_exceeded",
        message: "invoke deadline elapsed before execution started",
    }
}

fn stats_unavailable() -> HostError {
    HostError {
        code: "stats_unavailable",
        message: "fresh owner-thread statistics are unavailable",
    }
}

fn internal_worker_error() -> HostError {
    HostError {
        code: "internal_error",
        message: "host worker returned an invalid result",
    }
}

fn success_response<T: Serialize>(request_id: &str, value: &T) -> Result<Response, HostError> {
    Response::success(request_id, value).map_err(|_| HostError {
        code: "internal_error",
        message: "host response could not be encoded",
    })
}

/// The answer to a Forget that names its receipt.
fn forgotten_result() -> ForgetResult {
    ForgetResult { forgotten: true }
}

/// A failure that carries the receipt of the task the call ended.
fn failure_response_with_receipt(
    request_id: &str,
    error: HostError,
    receipt: Option<DestroyAck>,
) -> Response {
    if receipt.is_none() {
        return failure_response(request_id, error);
    }
    Response::failure_with_receipt(request_id, error.code, error.message, receipt)
        .unwrap_or_else(|_| failure_response(request_id, internal_worker_error()))
}

fn failure_response(request_id: &str, error: HostError) -> Response {
    Response::failure(request_id, error.code, error.message).unwrap_or_else(|_| {
        Response::failure(
            request_id,
            "internal_error",
            "host response could not be encoded",
        )
        .expect("static error response is valid")
    })
}

fn bind_socket(path: &Path) -> io::Result<UnixListener> {
    use std::os::unix::ffi::OsStrExt;
    if path.as_os_str().as_bytes().len() > 107 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Unix socket path exceeds Linux sun_path limit",
        ));
    }
    if path.exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "refusing to replace an existing socket path",
        ));
    }
    let listener = UnixListener::bind(path)?;
    if let Err(error) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)) {
        let _ = std::fs::remove_file(path);
        return Err(error);
    }
    Ok(listener)
}

/// Waits until the peer has sent something or is gone. A read left waiting on a
/// Unix socket is woken too, to find nothing, each time the peer reads what was
/// written to it; a poll for input is not.
fn wait_for_input(stream: &UnixStream) {
    let mut descriptor = libc::pollfd {
        fd: stream.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: `descriptor` is one initialized pollfd and poll does not retain it.
    // However this ends, the read that follows waits or reports what is there.
    unsafe { libc::poll(&mut descriptor, 1, -1) };
}

/// Reads a stream and keeps the descriptor passed on it, if one is.
struct DescriptorReader<'a> {
    stream: &'a UnixStream,
    passed: &'a mut Option<OwnedFd>,
}

impl io::Read for DescriptorReader<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let (read, passed) = net::receive_message(self.stream.as_raw_fd(), buffer, 0)?;
        if let net::Passed::Descriptor(passed) = passed {
            *self.passed = Some(passed);
        }
        Ok(read)
    }
}

fn serve_connection(
    stream: UnixStream,
    control_connection: bool,
    host: Arc<Host>,
) -> io::Result<()> {
    let mut reader = stream.try_clone()?;
    let request_ids = Arc::new(Mutex::new(wire::RequestIdTracker::default()));
    // Unbounded, so that nothing is set aside for requests not yet sent: the
    // request ids bound what is queued.
    let (response_sender, response_receiver) = mpsc::channel();
    let response_wake = ResponseWake {
        pending: Arc::new(AtomicBool::new(false)),
        sender: Arc::new(Mutex::new(Some(response_sender.clone()))),
        reader_ended: Arc::new(AtomicBool::new(false)),
    };
    let loop_wake = Arc::clone(&response_wake.pending);
    if !control_connection {
        // The tasks' console records go out on this connection only: one
        // writer keeps each task's records in their order.
        let wake = response_wake.clone();
        host.logs.set_wake(Some(Box::new(move || wake.wake())));
        // So does a receipt's ack that no answer claims.
        host.ack_wake.set_writer(Some(response_wake.clone()));
    }
    let writer_host = Arc::clone(&host);
    let writer_request_ids = Arc::clone(&request_ids);
    let writer_shutdown = Arc::new(AtomicBool::new(false));
    let writer_shutdown_for_dispatch = Arc::clone(&writer_shutdown);
    let writer = thread::Builder::new()
        .name(if control_connection {
            "runv8-control-writer".to_owned()
        } else {
            "runv8-invoke-writer".to_owned()
        })
        .spawn(move || {
            response_dispatch_loop(
                stream,
                response_receiver,
                writer_host,
                writer_request_ids,
                control_connection,
                &writer_shutdown_for_dispatch,
                loop_wake,
            )
        })?;
    let mut read_end = None;
    let binding_name_bytes = net::binding_limits().name_bytes;
    let read_result = (|| {
        loop {
            wait_for_input(&reader);
            // The Manager passes the road on the invoke connection.
            let mut passed = None;
            let read = if control_connection {
                wire::read_connection_frame(&mut reader, binding_name_bytes)
            } else {
                wire::read_connection_frame(
                    &mut DescriptorReader {
                        stream: &reader,
                        passed: &mut passed,
                    },
                    binding_name_bytes,
                )
            };
            let frame = match read {
                Ok(Some(frame)) => frame,
                Ok(None) => {
                    read_end = Some(ConnectionEvent::Closed);
                    break Ok(());
                }
                Err(WireError::Io(error)) if error.kind() == io::ErrorKind::ConnectionReset => {
                    read_end = Some(ConnectionEvent::Lost("connection_reset"));
                    break Ok(());
                }
                Err(WireError::Io(error)) if error.kind() == io::ErrorKind::UnexpectedEof => {
                    if !writer_shutdown.load(Ordering::Acquire) {
                        read_end = Some(ConnectionEvent::Violation("unexpected_eof"));
                    }
                    return Err(error);
                }
                Err(error) => {
                    read_end = Some(match &error {
                        WireError::Io(error) => {
                            ConnectionEvent::Lost(crate::diag_exit::exit_reason(error))
                        }
                        WireError::AllocationFailed => ConnectionEvent::Lost("allocation_failed"),
                        _ => ConnectionEvent::Violation(error.diagnostic_class()),
                    });
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid host protocol frame",
                    ));
                }
            };
            let (control_request, bytes) = frame;
            let decoded_at = Instant::now();
            // That frame, and no other, carries one descriptor.
            let road = passed.take();
            let request_id = match (&control_request, road) {
                (wire::ControlRequest::Task(request), None) => request.request_id.clone(),
                (wire::ControlRequest::RoadChannel, Some(road)) => {
                    host.open_road(road);
                    continue;
                }
                _ => {
                    read_end = Some(ConnectionEvent::Violation("road_channel"));
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid host protocol frame",
                    ));
                }
            };
            let admission = request_ids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .begin(&request_id);
            if let Err(error) = admission {
                let reason = match error {
                    wire::RequestIdError::Duplicate => "request_id",
                    wire::RequestIdError::TooManyInFlight => "in_flight_limit",
                };
                read_end = Some(ConnectionEvent::Violation(reason));
                // Retire only this socket before dispatching an untrackable request.
                let _ = reader.shutdown(std::net::Shutdown::Both);
                return Ok(());
            }
            if let (Some(log), wire::ControlRequest::Task(request)) =
                (&host.diagnostics, &control_request)
            {
                log.wire(WireDirection::Request, request.method, &request_id, bytes);
            }
            let wire::ControlRequest::Task(request) = control_request else {
                continue;
            };
            let method = Some(request.method);
            let response_deadline = request.response_deadline();
            if control_connection && let RequestPayload::Check(check) = &request.payload {
                // This thread never answers it: a net thread that does not serve has not
                // answered either.
                let (answer, answered) = mpsc::sync_channel(1);
                response_sender
                    .send(ConnectionResponseWork::Check(CheckTicket {
                        request_id,
                        read_at: decoded_at,
                        answer: answered,
                        sequence: 0,
                    }))
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::BrokenPipe, "host writer stopped")
                    })?;
                let wake = response_wake.clone();
                host.ask(net::Ask::Check {
                    grace: Duration::from_millis(check.answer_grace_ms),
                    answer: Box::new(move |overdue| {
                        let _ = answer.send(overdue);
                        wake.wake();
                    }),
                });
                continue;
            }
            if control_connection {
                let order = match request.method {
                    Method::Prepare | Method::End | Method::Forget => {
                        AnswerOrder::Control(decoded_at + times::get().undated_priority_after)
                    }
                    Method::Stats => {
                        AnswerOrder::Control(decoded_at + times::get().stats_priority_after)
                    }
                    _ => AnswerOrder::Deadline(response_deadline),
                };
                let admission = match order {
                    AnswerOrder::Control(priority_at) => host.admit_control(request, priority_at),
                    AnswerOrder::Deadline(_) => Err(HostError {
                        code: "wrong_connection",
                        message: "method is not available on this host connection",
                    }),
                }
                .unwrap_or_else(|error| {
                    ControlAdmission::Direct(failure_response(&request_id, error))
                });
                let response = match admission {
                    ControlAdmission::Pending(ticket) => ConnectionResponseWork::Control(ticket),
                    ControlAdmission::Direct(response) => ConnectionResponseWork::Direct {
                        response,
                        request_id,
                        method,
                        order,
                    },
                };
                response_sender.send(response).map_err(|_| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "host writer stopped")
                })?;
                continue;
            }
            if !control_connection && request.method == Method::Invoke {
                let (key, payload) = match (request.key, request.payload) {
                    (key, RequestPayload::Invoke(payload)) => (key, payload),
                    _ => {
                        let response = failure_response(
                            &request_id,
                            HostError {
                                code: "invalid_request",
                                message: "request payload does not match method",
                            },
                        );
                        response_sender
                            .send(ConnectionResponseWork::Direct {
                                request_id,
                                method,
                                response,
                                order: AnswerOrder::Deadline(response_deadline),
                            })
                            .map_err(|_| {
                                io::Error::new(io::ErrorKind::BrokenPipe, "host writer stopped")
                            })?;
                        continue;
                    }
                };
                let deadline = response_deadline.unwrap_or_else(Instant::now);
                match host.enqueue_invoke_with_receipt(
                    key,
                    payload.input_json,
                    deadline,
                    payload.invoke_sequence,
                    host.diagnostics
                        .as_ref()
                        .map(|log| log.invocation(&request_id)),
                    Some(CallerWake::Connection(response_wake.clone())),
                ) {
                    Ok(ticket) => response_sender
                        .send(ConnectionResponseWork::Invoke(InvokeResponseTicket {
                            request_id,
                            deadline: response_deadline,
                            ticket,
                            sequence: 0,
                            entered: false,
                        }))
                        .map_err(|mpsc::SendError(work)| {
                            if let ConnectionResponseWork::Invoke(work) = work {
                                let _ = host.complete_invoke(
                                    work.ticket,
                                    WorkerReply::plain(Err(worker_unavailable())),
                                );
                            }
                            io::Error::new(io::ErrorKind::BrokenPipe, "host writer stopped")
                        })?,
                    Err(
                        InvokeAdmissionError::Host(error) | InvokeAdmissionError::Rejected(error),
                    ) => {
                        let response = failure_response(&request_id, error);
                        response_sender
                            .send(ConnectionResponseWork::InvokeDirect {
                                request_id,
                                response,
                                deadline: response_deadline,
                                publication: None,
                            })
                            .map_err(|_| {
                                io::Error::new(io::ErrorKind::BrokenPipe, "host writer stopped")
                            })?;
                    }
                    Err(InvokeAdmissionError::QueueExpired(publication)) => {
                        let response = failure_response(&request_id, publication.error());
                        response_sender
                            .send(ConnectionResponseWork::InvokeDirect {
                                request_id,
                                response,
                                deadline: response_deadline,
                                publication: Some(publication),
                            })
                            .map_err(|_| {
                                io::Error::new(io::ErrorKind::BrokenPipe, "host writer stopped")
                            })?;
                    }
                }
                continue;
            }

            // Only Initialize is left on this connection. It is admitted to
            // its task's worker and answered when the worker completes it; the
            // reader goes on to the next request meanwhile.
            let admission = match (request.method, request.payload) {
                (Method::Initialize, RequestPayload::Initialize(_payload)) => host
                    .admit_initialize(
                        request_id.clone(),
                        request.key,
                        response_deadline,
                        Some(response_wake.clone()),
                    ),
                (
                    Method::Prepare | Method::End | Method::Forget | Method::Stats | Method::Check,
                    _,
                ) => Err(HostError {
                    code: "wrong_connection",
                    message: "method is not available on this host connection",
                }),
                _ => Err(HostError {
                    code: "invalid_request",
                    message: "request payload does not match method",
                }),
            };
            let work = match admission {
                Ok(ticket) => ConnectionResponseWork::Initialize(ticket),
                Err(error) => ConnectionResponseWork::Direct {
                    response: failure_response(&request_id, error),
                    request_id,
                    method,
                    order: AnswerOrder::Deadline(response_deadline),
                },
            };
            response_sender
                .send(work)
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "host writer stopped"))?;
        }
    })();
    // However the reader came to stop, this stream has ended.
    host.shut();
    if !control_connection {
        host.logs.set_wake(None);
        host.ack_wake.set_writer(None);
        // The workers end the calls of this connection that are waiting; the
        // writer goes on until every call has its answer.
        response_wake.reader_ended.store(true, Ordering::Release);
        for worker in &host.workers {
            let _ = worker.send(WorkerCommand::Wake);
        }
    }
    response_wake.close();
    drop(response_sender);
    let write_result = writer
        .join()
        .map_err(|_| io::Error::other("host response dispatcher panicked"))?;
    if let Some(log) = &host.diagnostics {
        // The writer can shut down both halves, waking the reader with EOF
        // either between frames or during a frame. Prefer the writer's reason.
        let event = match read_end {
            Some(ConnectionEvent::Closed) | None => match &write_result {
                Ok(Some(reason)) => Some(ConnectionEvent::Lost(reason)),
                _ => read_end.or_else(|| {
                    read_result
                        .as_ref()
                        .err()
                        .map(|error| ConnectionEvent::Lost(crate::diag_exit::exit_reason(error)))
                }),
            },
            violation_or_loss => violation_or_loss,
        };
        if let Some(event) = event {
            log.connection(event);
        }
    }
    read_result?;
    write_result.map(|_| ())
}

enum OutboundFrameKind {
    Response,
    InvokeBytes(wire::InvokeBytes),
    Ack(DestroyAck),
}

struct OutboundFrame {
    bytes: Vec<u8>,
    offset: usize,
    kind: OutboundFrameKind,
}

struct OutboundGroup {
    request_id: String,
    method: Option<Method>,
    response_ok: bool,
    frames: VecDeque<OutboundFrame>,
    caller_deadline: Option<Instant>,
    publication: Option<ErrorPublication>,
    /// Orders an answer without a caller deadline. Stats starts with a date. The control
    /// writer can exchange this date between Stats and other commands, to preserve the
    /// order in which Check can pass waiting answers.
    transport_deadline: Option<Instant>,
    /// The fixed rank among control answers other than Check.
    control_priority: Option<Instant>,
    uncompleted_acks: Vec<DestroyAck>,
    // The answered request's place among the connection's: the writer takes
    // each request's work from the reader in the order the requests were
    // read, and numbers it then. Among answers of one priority the lowest
    // number is selected, whatever their kind and whenever they became
    // ready. Acknowledgments alone have none (0).
    sequence: u64,
    // The room the answer's output takes, given back when the group is
    // written or dropped.
    held: Option<Hold>,
}

enum OutboundStep {
    /// Something of the group is still to be written.
    Pending,
    Complete,
}

impl OutboundGroup {
    fn response(
        request_id: String,
        method: Option<Method>,
        response_ok: bool,
        frame: OutboundFrame,
        order: AnswerOrder,
        publication: Option<ErrorPublication>,
        sequence: u64,
    ) -> Self {
        let (caller_deadline, control_priority) = match order {
            AnswerOrder::Deadline(deadline) => (deadline, None),
            AnswerOrder::Control(priority_at) => (None, Some(priority_at)),
        };
        // Acknowledgments join an answer when it is selected, so they do not wait
        // with it behind earlier deadlines.
        Self {
            request_id,
            method,
            response_ok,
            frames: VecDeque::from([frame]),
            caller_deadline,
            publication,
            transport_deadline: control_priority.filter(|_| method == Some(Method::Stats)),
            control_priority,
            uncompleted_acks: Vec::new(),
            sequence,
            held: None,
        }
    }

    // The order in which waiting answers are selected. A deadline here only
    // orders: an answer whose deadline has passed is still written.
    fn priority_deadline(&self) -> Option<Instant> {
        match self.publication {
            // ErrorPublication is classified by the owner/worker and puts the
            // correlated error answer ahead of the others.
            Some(publication) => Some(publication.deadline),
            // A group without either deadline gets a transport deadline at its first
            // `selected_deadline`. It keeps that date if it yields at a frame boundary.
            None => self.caller_deadline.or(self.transport_deadline),
        }
    }

    // The deadline the selected answer is ordered by.
    fn selected_deadline(&mut self) -> Instant {
        self.priority_deadline().unwrap_or_else(|| {
            *self
                .transport_deadline
                .insert(Instant::now() + times::get().undated_priority_after)
        })
    }

    // A frame is partial while some but not all of its bytes are on the wire.
    // Between frames the group may yield to an earlier deadline; inside a frame
    // it may not, because frames are never interleaved.
    fn has_partial_frame(&self) -> bool {
        self.frames
            .front()
            .is_some_and(|frame| frame.offset > 0 && frame.offset < frame.bytes.len())
    }

    // An ack frame at the front is written before the group may yield: an
    // acknowledgment never waits behind another answer.
    fn has_ack_ahead(&self) -> bool {
        self.frames
            .front()
            .is_some_and(|frame| matches!(frame.kind, OutboundFrameKind::Ack(_)))
    }

    fn discard_unsent_encoding(&mut self) {
        if let Some(frame) = self.frames.front_mut()
            && frame.offset == 0
            && matches!(frame.kind, OutboundFrameKind::InvokeBytes(_))
        {
            frame.bytes = Vec::new();
        }
    }

    /// A group of ack frames with no answer: no request ID to retire and no
    /// caller deadline.
    fn acks_only() -> Self {
        Self {
            request_id: String::new(),
            method: None,
            response_ok: true,
            frames: VecDeque::new(),
            caller_deadline: None,
            publication: None,
            transport_deadline: None,
            control_priority: None,
            uncompleted_acks: Vec::new(),
            sequence: 0,
            held: None,
        }
    }

    fn release_uncompleted_acks(&mut self, host: &Host) {
        for ack in self.uncompleted_acks.drain(..) {
            host.complete_terminal_event_delivery(&ack, false);
        }
    }
}

fn compare_outbound_priority(left: &OutboundGroup, right: &OutboundGroup) -> std::cmp::Ordering {
    match (left.priority_deadline(), right.priority_deadline()) {
        (Some(left), Some(right)) => left.cmp(&right),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
    .then(left.sequence.cmp(&right.sequence))
}

// The earliest transport deadline still determines whether Check goes next. At a turn
// for another control answer, compare the first command with the earliest Stats by the
// priorities they got when read. Keep a command that already yielded at the front.
fn select_control_answer(ready: &mut [OutboundGroup]) -> usize {
    let mut first = 0;
    let mut command = None::<usize>;
    let mut stats = None::<usize>;
    let control_order = |group: &OutboundGroup| (group.control_priority, group.sequence);
    for (index, group) in ready.iter().enumerate() {
        if compare_outbound_priority(group, &ready[first]).is_lt() {
            first = index;
        }
        if group.control_priority.is_none() {
            continue;
        }
        if group.method == Some(Method::Stats) {
            if stats.is_none_or(|other| control_order(group) < control_order(&ready[other])) {
                stats = Some(index);
            }
        } else if command
            .is_none_or(|other| compare_outbound_priority(group, &ready[other]).is_lt())
        {
            command = Some(index);
        }
    }
    let earliest = &ready[first];
    if earliest.control_priority.is_none()
        || (earliest.method != Some(Method::Stats) && earliest.transport_deadline.is_some())
    {
        return first;
    }
    let selected = command
        .into_iter()
        .chain(stats)
        .min_by_key(|&index| control_order(&ready[index]))
        .unwrap_or(first);
    // Use the same deadline the writer would have taken before choosing among control
    // answers. Leave the other group's deadline in its place in the order for Check.
    let deadline = ready[first].transport_deadline;
    ready[first].transport_deadline = ready[selected].transport_deadline;
    ready[selected].transport_deadline = deadline;
    selected
}

fn encoded_outbound_frame(
    kind: OutboundFrameKind,
    write: impl FnOnce(&mut Vec<u8>) -> Result<(), WireError>,
) -> io::Result<OutboundFrame> {
    let mut bytes = Vec::new();
    write(&mut bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "host frame encoding failed"))?;
    Ok(OutboundFrame {
        bytes,
        offset: 0,
        kind,
    })
}

fn response_outbound_frame(response: &Response) -> io::Result<OutboundFrame> {
    encoded_outbound_frame(OutboundFrameKind::Response, |frame| {
        wire::write_response(frame, response)
    })
}

fn invoke_byte_wire_error(error: WireError) -> HostError {
    match error {
        WireError::FrameTooLarge => host_error_from_engine(EngineError::TooLarge),
        WireError::AllocationFailed => host_error_from_engine(EngineError::OutOfMemory),
        _ => internal_worker_error(),
    }
}

fn invoke_outbound_frame(
    request_id: &str,
    completed: Result<InvokeOutput, HostError>,
    receipt: Option<DestroyAck>,
    accept_bytes: bool,
    held: &mut Option<Hold>,
) -> io::Result<(OutboundFrame, bool)> {
    let error = match completed {
        Ok(InvokeOutput::Json(output_json)) => {
            match success_response(request_id, &InvokeResult { output_json }) {
                Ok(response) => return Ok((response_outbound_frame(&response)?, true)),
                Err(error) => error,
            }
        }
        Ok(InvokeOutput::Bytes { metadata, body }) => {
            let bytes = if accept_bytes {
                wire::InvokeBytes::new(request_id, metadata, body).map_err(invoke_byte_wire_error)
            } else {
                drop((metadata, body));
                // Old Managers recognize this code and can conclusively resolve the Invoke.
                Err(HostError {
                    code: "invalid_json",
                    message: "the manager does not support byte responses",
                })
            };
            match bytes {
                Ok(bytes) => {
                    return Ok((
                        OutboundFrame {
                            kind: OutboundFrameKind::InvokeBytes(bytes),
                            bytes: Vec::new(),
                            offset: 0,
                        },
                        true,
                    ));
                }
                Err(error) => {
                    drop(held.take());
                    error
                }
            }
        }
        Err(error) => error,
    };
    let response = failure_response_with_receipt(request_id, error, receipt);
    Ok((response_outbound_frame(&response)?, false))
}

/// Adds the acknowledgments not yet sent or claimed. A task's console
/// records never hold one back: they travel apart, on the invoke connection,
/// and the acknowledgment carries the number of the task's last record.
fn append_ack_frames(host: &Host, group: &mut OutboundGroup) -> io::Result<()> {
    let acks = host.claim_pending_terminal_events();
    for ack in &acks {
        let encoded = encoded_outbound_frame(OutboundFrameKind::Ack(ack.clone()), |frame| {
            wire::write_destroy_ack(frame, ack)
        });
        match encoded {
            Ok(frame) => group.frames.push_back(frame),
            Err(error) => {
                for pending in &acks {
                    host.complete_terminal_event_delivery(pending, false);
                }
                return Err(error);
            }
        }
    }
    group.uncompleted_acks.extend(acks);
    Ok(())
}

fn make_outbound_group(
    method: Option<Method>,
    response: Response,
    order: AnswerOrder,
    publication: Option<ErrorPublication>,
    sequence: u64,
) -> io::Result<OutboundGroup> {
    let frame = response_outbound_frame(&response)?;
    let response_ok = response.is_ok();
    Ok(OutboundGroup::response(
        response.request_id,
        method,
        response_ok,
        frame,
        order,
        publication,
        sequence,
    ))
}

/// Puts the acknowledgments not yet sent or claimed ahead of a selected
/// answer's frames. The answer has no partial frame: it was selected at a
/// frame boundary.
fn prepend_ack_frames(host: &Host, group: &mut OutboundGroup) -> io::Result<()> {
    let mut acks = OutboundGroup::acks_only();
    append_ack_frames(host, &mut acks)?;
    for frame in acks.frames.into_iter().rev() {
        group.frames.push_front(frame);
    }
    group.uncompleted_acks.append(&mut acks.uncompleted_acks);
    Ok(())
}

/// Waits up to 5 ms for room in a socket that was found full, and fails once it
/// can no longer be written. The wait ends before that once there is room, and
/// when a signal cuts it short. A peer that reads nothing does not end the
/// stream, however long: one that is gone has closed its socket.
fn poll_writable_for_at_most_five_ms(stream: &UnixStream) -> io::Result<()> {
    let mut descriptor = libc::pollfd {
        fd: stream.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: `descriptor` is one initialized pollfd and poll does not retain it.
    let result = unsafe { libc::poll(&mut descriptor, 1, 5) };
    if result < 0 {
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            return Ok(());
        }
        return Err(error);
    }
    if descriptor.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "host response socket is no longer writable",
        ));
    }
    Ok(())
}

// An accepted request's answer is written, or the stream ends: the Manager
// keeps every written request until its answer, so an answer dropped from a
// stream that stays open would never be resolved.
fn write_outbound_step(
    host: &Host,
    stream: &mut UnixStream,
    group: &mut OutboundGroup,
) -> io::Result<OutboundStep> {
    group.selected_deadline();
    // A frame is taken off as its last byte goes.
    let Some(frame) = group.frames.front_mut() else {
        return Ok(OutboundStep::Complete);
    };
    // The byte answer is still raw until it reaches the head, after earlier
    // acknowledgments and any partial log frame.
    if let OutboundFrameKind::InvokeBytes(body) = &frame.kind
        && frame.bytes.is_empty()
    {
        match body.encode(&group.request_id) {
            Ok(bytes) => frame.bytes = bytes,
            Err(error) => {
                let response = failure_response(&group.request_id, invoke_byte_wire_error(error));
                *frame = response_outbound_frame(&response)?;
                group.response_ok = false;
                drop(group.held.take());
            }
        }
    }
    let remaining = frame.bytes.len() - frame.offset;
    let chunk_size = remaining.min(16 * 1024);
    // SAFETY: the frame slice remains live and readable during this nonblocking send.
    let sent = unsafe {
        libc::send(
            stream.as_raw_fd(),
            frame.bytes[frame.offset..].as_ptr().cast(),
            chunk_size,
            libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
        )
    };
    if sent > 0 {
        frame.offset += sent as usize;
        let response_frame_completed =
            !matches!(&frame.kind, OutboundFrameKind::Ack(_)) && frame.offset == frame.bytes.len();
        // The last byte was sent even if a later ack frame fails.
        if response_frame_completed {
            if let (Some(log), Some(method)) = (&host.diagnostics, group.method) {
                log.response(
                    method,
                    &group.request_id,
                    frame.bytes.len(),
                    group.response_ok,
                );
            }
        }
        if frame.offset == frame.bytes.len() {
            let finished = group.frames.pop_front().expect("front frame exists");
            match finished.kind {
                OutboundFrameKind::Response | OutboundFrameKind::InvokeBytes(_) => {
                    // Behind an error publication the acknowledgments follow its
                    // answer, the one response frame of the group.
                    if group.publication.is_some() {
                        append_ack_frames(host, group)?;
                    }
                }
                OutboundFrameKind::Ack(ack) => {
                    host.complete_terminal_event_delivery(&ack, true);
                    group.uncompleted_acks.retain(|pending| pending != &ack);
                }
            }
        }
        if group.frames.is_empty() {
            Ok(OutboundStep::Complete)
        } else {
            Ok(OutboundStep::Pending)
        }
    } else if sent == 0 {
        Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "host response send returned zero bytes",
        ))
    } else {
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            return Ok(OutboundStep::Pending);
        }
        if error.kind() == io::ErrorKind::WouldBlock {
            poll_writable_for_at_most_five_ms(stream)?;
            return Ok(OutboundStep::Pending);
        }
        Err(error)
    }
}

/// Console records taken for the invoke connection, as frames; a record that
/// cannot be encoded is not sent, and its number is missing from the log.
struct LogBatch {
    /// Each frame's bytes, and how many of the first one's are sent.
    frames: VecDeque<Vec<u8>>,
    offset: usize,
}

impl LogBatch {
    fn take(host: &Host) -> Option<Self> {
        let frames: VecDeque<Vec<u8>> = host
            .logs
            .take(LOG_BATCH_RECORDS, LOG_BATCH_BYTES)
            .into_iter()
            .filter_map(log_frame)
            .collect();
        (!frames.is_empty()).then_some(LogBatch { frames, offset: 0 })
    }

    fn has_partial_frame(&self) -> bool {
        self.offset > 0
    }
}

/// When the writer sees more than this many bytes charged to the invoke
/// socket's send queue, it holds back new log frames, so that an answer waits
/// behind few of them. A frame already begun is finished first.
const LOG_UNREAD_BYTES: usize = LOG_BATCH_BYTES;

/// What the kernel still counts against the sender for what it wrote to the
/// socket, its own overhead per write included: not the number of bytes the
/// peer has yet to read. This is the peer's reading as the sender can see it,
/// and a read of part of what was written may not show.
fn socket_unread_bytes(stream: &UnixStream) -> io::Result<usize> {
    let mut unread: libc::c_int = 0;
    // SAFETY: TIOCOUTQ writes one int to the pointer given, which lives
    // through the call.
    let result = unsafe { libc::ioctl(stream.as_raw_fd(), libc::TIOCOUTQ, &mut unread) };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(usize::try_from(unread).unwrap_or(0))
}

fn log_frame(record: LogRecord) -> Option<Vec<u8>> {
    let payload = LogEventPayload {
        key: record.key,
        level: record.level.to_owned(),
        seq: record.seq,
        message: record.message,
    };
    let mut frame = Vec::new();
    wire::write_log(&mut frame, &payload).ok()?;
    Some(frame)
}

/// Writes some of the batch's first frame.
fn write_log_step(stream: &mut UnixStream, batch: &mut LogBatch) -> io::Result<()> {
    let Some(frame) = batch.frames.front_mut() else {
        return Ok(());
    };
    let chunk_size = (frame.len() - batch.offset).min(16 * 1024);
    // SAFETY: the frame slice remains live and readable during this nonblocking send.
    let sent = unsafe {
        libc::send(
            stream.as_raw_fd(),
            frame[batch.offset..].as_ptr().cast(),
            chunk_size,
            libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
        )
    };
    if sent > 0 {
        batch.offset += sent as usize;
        if batch.offset == frame.len() {
            batch.frames.pop_front();
            batch.offset = 0;
        }
        return Ok(());
    }
    if sent == 0 {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "host log send returned zero bytes",
        ));
    }
    let error = io::Error::last_os_error();
    match error.kind() {
        io::ErrorKind::Interrupted => Ok(()),
        io::ErrorKind::WouldBlock => poll_writable_for_at_most_five_ms(stream),
        _ => Err(error),
    }
}

fn peer_fully_disconnected(stream: &UnixStream) -> bool {
    let mut descriptor = libc::pollfd {
        fd: stream.as_raw_fd(),
        events: 0,
        revents: 0,
    };
    // SAFETY: descriptor is a single initialized pollfd for this nonblocking check.
    let result = unsafe { libc::poll(&mut descriptor, 1, 0) };
    result > 0 && descriptor.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
}

fn response_dispatch_loop(
    mut stream: UnixStream,
    receiver: Receiver<ConnectionResponseWork>,
    host: Arc<Host>,
    request_ids: Arc<Mutex<wire::RequestIdTracker>>,
    control_connection: bool,
    writer_shutdown: &AtomicBool,
    wake_pending: Arc<AtomicBool>,
) -> io::Result<Option<&'static str>> {
    enum WriterStop {
        PeerClosed,
        Lost(&'static str),
    }
    let shutdown = |stream: &UnixStream, reason| {
        // The writer has noticed the stream's end, maybe before the reader does.
        host.shut();
        writer_shutdown.store(true, Ordering::Release);
        let _ = stream.shutdown(std::net::Shutdown::Both);
        WriterStop::Lost(reason)
    };

    let mut pending = Vec::<InvokeResponseTicket>::new();
    let mut pending_initialize = Vec::<InitializeResponseTicket>::new();
    let mut pending_control =
        Vec::<ControlResponseTicket>::with_capacity(CONTROL_OWNER_OPERATION_CAPACITY);
    let mut pending_check = Vec::<CheckTicket>::new();
    let mut ready = Vec::<OutboundGroup>::new();
    let mut current = None::<OutboundGroup>;
    let mut logs = None::<LogBatch>;
    // Records wait while much of what was sent is still counted as queued
    // (`socket_unread_bytes`).
    let mut logs_held = false;
    let mut incoming = None;
    let mut sender_closed = false;
    let mut writer_stop = None;
    // The reader sends each request's work once, in the order it read the
    // requests: the count of the work taken is the request's place.
    let mut requests_taken = 0u64;
    loop {
        let mut progressed = false;
        for _ in 0..wire::MAX_IN_FLIGHT_REQUEST_IDS {
            let work = match incoming.take() {
                Some(work) => Ok(work),
                None => receiver.try_recv(),
            };
            if matches!(&work, Ok(work) if !matches!(work, ConnectionResponseWork::Wake)) {
                requests_taken += 1;
            }
            let sequence = requests_taken;
            match work {
                Ok(ConnectionResponseWork::Check(mut ticket)) => {
                    ticket.sequence = sequence;
                    pending_check.push(ticket);
                }
                Ok(ConnectionResponseWork::Invoke(mut ticket)) => {
                    ticket.sequence = sequence;
                    pending.push(ticket);
                }
                Ok(ConnectionResponseWork::Initialize(mut ticket)) => {
                    ticket.sequence = sequence;
                    pending_initialize.push(ticket);
                }
                Ok(ConnectionResponseWork::InvokeDirect {
                    request_id,
                    response,
                    deadline,
                    publication,
                }) => {
                    if writer_stop.is_some() {
                        request_ids
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .complete(&request_id);
                    } else {
                        match make_outbound_group(
                            Some(Method::Invoke),
                            response,
                            AnswerOrder::Deadline(deadline),
                            publication,
                            sequence,
                        ) {
                            Ok(group) => {
                                ready.push(group);
                            }
                            Err(error) => {
                                request_ids
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .complete(&request_id);
                                writer_stop =
                                    Some(shutdown(&stream, crate::diag_exit::exit_reason(&error)));
                            }
                        }
                    }
                    progressed = true;
                }
                Ok(ConnectionResponseWork::Control(mut ticket)) => {
                    ticket.sequence = sequence;
                    pending_control.push(ticket);
                }
                Ok(ConnectionResponseWork::Wake) => {
                    // A swap, not a store: it acquires the wake that queued
                    // this Wake, so the reply, log record or receipt
                    // published before it is seen by the polls below; one
                    // published after it queues a new Wake.
                    wake_pending.swap(false, Ordering::AcqRel);
                }
                Ok(ConnectionResponseWork::Direct {
                    request_id,
                    method,
                    response,
                    order,
                }) => {
                    if writer_stop.is_some() {
                        request_ids
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .complete(&request_id);
                    } else {
                        match make_outbound_group(method, response, order, None, sequence) {
                            Ok(group) => {
                                ready.push(group);
                            }
                            Err(error) => {
                                request_ids
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .complete(&request_id);
                                writer_stop =
                                    Some(shutdown(&stream, crate::diag_exit::exit_reason(&error)));
                            }
                        }
                    }
                    progressed = true;
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    sender_closed = true;
                    break;
                }
                Err(mpsc::TryRecvError::Empty) => break,
            }
        }

        if control_connection && sender_closed && peer_fully_disconnected(&stream) {
            let unsent = !ready.is_empty()
                || current.is_some()
                || pending_control
                    .iter()
                    .any(|ticket| !ticket.response_published);
            writer_stop.get_or_insert(if unsent {
                WriterStop::Lost("peer_disconnected")
            } else {
                WriterStop::PeerClosed
            });
            for ticket in pending_control.drain(..) {
                request_ids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .complete(&ticket.request_id);
            }
            progressed = true;
        }

        // The order in which answers join `ready` does not order them: their
        // requests' places do (OutboundGroup::sequence).
        // Set when an Invoke here has not entered: only the loop can expire or cancel it.
        let mut unentered = false;
        let mut index = 0;
        while index < pending.len() {
            let response = match pending[index].ticket.response.try_recv() {
                Ok(response) => Some(response),
                Err(mpsc::TryRecvError::Disconnected) => {
                    Some(WorkerReply::plain(Err(worker_unavailable())))
                }
                Err(mpsc::TryRecvError::Empty) => {
                    let unanswered = &mut pending[index];
                    // The gate is not waited for: the thread that holds it may be
                    // stalled, and an answer half written must not wait with it. A
                    // gate not seen counts as not entered.
                    unanswered.entered = unanswered.entered
                        || unanswered
                            .ticket
                            .gate
                            .try_lock_for_control()
                            .is_ok_and(|gate| gate.has_entered());
                    unentered |= !unanswered.entered;
                    let expired = !unanswered.entered
                        && unanswered
                            .deadline
                            .is_some_and(|deadline| Instant::now() >= deadline);
                    if !unanswered.entered
                        && (expired || sender_closed)
                        && unanswered.ticket.gate.cancel_before_entry()
                    {
                        let classified_at = Instant::now();
                        if sender_closed {
                            host.cancel_queued_invokes(
                                pending[index].ticket.worker_id,
                                &pending[index].ticket.key,
                            );
                            Some(WorkerReply::plain(Err(worker_unavailable())))
                        } else {
                            host.expire_queued_invokes(
                                pending[index].ticket.worker_id,
                                classified_at,
                            );
                            Some(WorkerReply::queued_expiry(classified_at))
                        }
                    } else {
                        None
                    }
                }
            };
            let Some(mut response) = response else {
                index += 1;
                continue;
            };
            let pending_ticket = pending.remove(index);
            // Goes with the answer's frames; dropped here when nothing is written.
            let mut held = response.held.take();
            let publication = host.classify_error_publication(&pending_ticket.ticket, &response);
            // The receipt of the task this Invoke ended goes with every form
            // of its failed answer.
            let receipt = response.receipt.clone();
            let completed = host.complete_invoke(pending_ticket.ticket, response);
            let publication = publication.filter(|publication| {
                completed.as_ref().err().is_some_and(|error| {
                    let expected = publication.error();
                    error.code == expected.code && error.message == expected.message
                })
            });
            if writer_stop.is_some() {
                request_ids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .complete(&pending_ticket.request_id);
            } else {
                match invoke_outbound_frame(
                    &pending_ticket.request_id,
                    completed,
                    receipt,
                    host.invoke_response_bytes,
                    &mut held,
                ) {
                    Ok((frame, response_ok)) => {
                        let mut group = OutboundGroup::response(
                            pending_ticket.request_id,
                            Some(Method::Invoke),
                            response_ok,
                            frame,
                            AnswerOrder::Deadline(pending_ticket.deadline),
                            publication,
                            pending_ticket.sequence,
                        );
                        group.held = held;
                        ready.push(group);
                    }
                    Err(error) => {
                        request_ids
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .complete(&pending_ticket.request_id);
                        writer_stop =
                            Some(shutdown(&stream, crate::diag_exit::exit_reason(&error)));
                    }
                }
            }
            progressed = true;
        }

        // An Initialize's reply comes after its worker completed the task.
        // The worker answers every Initialize admitted to it, for a closed
        // connection too, and the writer waits for each reply: one queued is
        // answered when the worker reaches it (refused at its entry once its
        // deadline has passed), one running when it ends.
        let mut index = 0;
        while index < pending_initialize.len() {
            let reply = match pending_initialize[index].response.try_recv() {
                Ok(reply) => reply,
                Err(mpsc::TryRecvError::Disconnected) => {
                    WorkerReply::plain(Err(worker_unavailable()))
                }
                Err(mpsc::TryRecvError::Empty) => {
                    index += 1;
                    continue;
                }
            };
            let ticket = pending_initialize.remove(index);
            let response = match reply.result {
                Ok(WorkerResult::Initialized(actual, fetch)) if actual == ticket.worker_id => {
                    success_response(
                        &ticket.request_id,
                        &InitializeResult {
                            worker_id: ticket.worker_id,
                            fetch,
                        },
                    )
                    .unwrap_or_else(|error| failure_response(&ticket.request_id, error))
                }
                Ok(_) => failure_response(&ticket.request_id, internal_worker_error()),
                Err(error) => {
                    failure_response_with_receipt(&ticket.request_id, error, reply.receipt)
                }
            };
            if writer_stop.is_some() {
                request_ids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .complete(&ticket.request_id);
            } else {
                match make_outbound_group(
                    Some(Method::Initialize),
                    response,
                    AnswerOrder::Deadline(ticket.deadline),
                    None,
                    ticket.sequence,
                ) {
                    Ok(group) => {
                        ready.push(group);
                    }
                    Err(error) => {
                        request_ids
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .complete(&ticket.request_id);
                        writer_stop =
                            Some(shutdown(&stream, crate::diag_exit::exit_reason(&error)));
                    }
                }
            }
            progressed = true;
        }

        let mut index = 0;
        while index < pending_control.len() {
            let ticket = &mut pending_control[index];
            let received = match ticket.response.try_recv() {
                Ok(reply) => Some(reply),
                Err(mpsc::TryRecvError::Disconnected) => {
                    Some(WorkerReply::plain(Err(worker_unavailable())))
                }
                Err(mpsc::TryRecvError::Empty) => None,
            };
            if let Some(reply) = received {
                let ticket = pending_control.remove(index);
                if let Some(response) = host.finish_control_operation(&ticket, reply) {
                    if writer_stop.is_some() {
                        request_ids
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .complete(&ticket.request_id);
                    } else {
                        match make_outbound_group(
                            Some(Method::Prepare),
                            response,
                            AnswerOrder::Control(ticket.priority_at),
                            None,
                            ticket.sequence,
                        ) {
                            Ok(group) => {
                                ready.push(group);
                            }
                            Err(error) => {
                                request_ids
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .complete(&ticket.request_id);
                                writer_stop =
                                    Some(shutdown(&stream, crate::diag_exit::exit_reason(&error)));
                            }
                        }
                    }
                }
                progressed = true;
                continue;
            }

            index += 1;
        }

        // A Check's answer comes with a Wake. A stream that has ended, read or written, waits
        // for none.
        let mut index = 0;
        while index < pending_check.len() {
            let stream_ended = sender_closed || writer_stop.is_some();
            let overdue = match pending_check[index].answer.try_recv() {
                Ok(overdue) => Some(overdue),
                Err(mpsc::TryRecvError::Empty) if !stream_ended => {
                    index += 1;
                    continue;
                }
                // Disconnected: no net thread is there to answer.
                Err(_) => None,
            };
            let ticket = pending_check.remove(index);
            progressed = true;
            let Some(overdue) = overdue.filter(|_| !stream_ended) else {
                request_ids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .complete(&ticket.request_id);
                continue;
            };
            let response = success_response(&ticket.request_id, &CheckResult { overdue })
                .unwrap_or_else(|error| failure_response(&ticket.request_id, error));
            match make_outbound_group(
                Some(Method::Check),
                response,
                AnswerOrder::Deadline(Some(ticket.read_at)),
                None,
                ticket.sequence,
            ) {
                Ok(group) => ready.push(group),
                Err(error) => {
                    request_ids
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .complete(&ticket.request_id);
                    writer_stop = Some(shutdown(&stream, crate::diag_exit::exit_reason(&error)));
                }
            }
        }

        if let Some(active) = current.as_mut() {
            let current_priority = active.selected_deadline();
            let earlier_waiting = ready
                .iter()
                .filter_map(OutboundGroup::priority_deadline)
                .any(|deadline| deadline < current_priority);
            // At a frame boundary the earliest deadline is selected; the active
            // group keeps its frames. A partial frame is finished first,
            // because frames are never interleaved, and so are its acks.
            if earlier_waiting && !active.has_partial_frame() && !active.has_ack_ahead() {
                // Its request's place orders it again among the others of
                // its priority.
                active.discard_unsent_encoding();
                ready.push(current.take().expect("current group exists"));
                progressed = true;
            }
        }

        // Nothing else to write and a reserved destruction published its
        // receipt: an ack no answer claimed goes out on its own.
        if !control_connection
            && writer_stop.is_none()
            && current.is_none()
            && ready.is_empty()
            && host.ack_wake.take()
        {
            let mut group = OutboundGroup::acks_only();
            match append_ack_frames(&host, &mut group) {
                Ok(()) if !group.frames.is_empty() => ready.push(group),
                Ok(()) => {}
                Err(error) => {
                    writer_stop = Some(shutdown(&stream, crate::diag_exit::exit_reason(&error)));
                }
            }
            progressed = true;
        }

        if writer_stop.is_none() && current.is_none() && !ready.is_empty() {
            let selected = if control_connection {
                select_control_answer(&mut ready)
            } else {
                ready
                    .iter()
                    .enumerate()
                    .min_by(|(_, left), (_, right)| compare_outbound_priority(left, right))
                    .map(|(index, _)| index)
                    .expect("ready response set is nonempty")
            };
            let mut selected = ready.remove(selected);
            // The acknowledgments waiting now go out ahead of the answer that
            // is written next, whatever its deadline. An error publication
            // writes its answer first and its acks after it.
            if selected.publication.is_none()
                && let Err(error) = prepend_ack_frames(&host, &mut selected)
            {
                writer_stop = Some(shutdown(&stream, crate::diag_exit::exit_reason(&error)));
            }
            // The answer is selected: it is written, or the stream ends. Its
            // ID is retired now, before its first byte, so it is never still
            // held when the Manager, having read the last byte, uses the slot
            // for a new request.
            request_ids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .complete(&selected.request_id);
            current = Some(selected);
            progressed = true;
        }

        if writer_stop.is_some() {
            if let Some(mut active) = current.take() {
                active.release_uncompleted_acks(&host);
            }
            for mut group in ready.drain(..) {
                group.release_uncompleted_acks(&host);
                request_ids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .complete(&group.request_id);
            }
            logs = None;
        } else if logs.as_ref().is_some_and(LogBatch::has_partial_frame) {
            // A frame begun is finished before any other: frames are never
            // interleaved.
            let batch = logs.as_mut().expect("batch exists");
            if let Err(error) = write_log_step(&mut stream, batch) {
                logs = None;
                writer_stop = Some(shutdown(&stream, crate::diag_exit::exit_reason(&error)));
            }
            progressed = true;
        } else if let Some(active) = current.as_mut() {
            match write_outbound_step(&host, &mut stream, active) {
                Ok(OutboundStep::Pending) => progressed = true,
                Ok(OutboundStep::Complete) => {
                    current = None;
                    progressed = true;
                }
                Err(error) => {
                    if let Some(mut active) = current.take() {
                        active.release_uncompleted_acks(&host);
                    }
                    writer_stop = Some(shutdown(&stream, crate::diag_exit::exit_reason(&error)));
                }
            }
        } else if !control_connection {
            // Nothing to answer: the tasks' console records, a frame at a
            // time, while no more than one batch of what was sent is still
            // counted as queued.
            let waiting = logs.as_ref().is_some_and(|batch| !batch.frames.is_empty())
                || !host.logs.is_empty();
            logs_held = waiting
                && socket_unread_bytes(&stream).is_ok_and(|unread| unread > LOG_UNREAD_BYTES);
            if !logs_held {
                if logs.as_ref().is_none_or(|batch| batch.frames.is_empty()) {
                    logs = LogBatch::take(&host);
                }
                if let Some(batch) = logs.as_mut() {
                    if let Err(error) = write_log_step(&mut stream, batch) {
                        logs = None;
                        writer_stop =
                            Some(shutdown(&stream, crate::diag_exit::exit_reason(&error)));
                    }
                    progressed = true;
                }
            }
        }

        if writer_stop.is_some() {
            for ticket in &pending {
                request_ids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .complete(&ticket.request_id);
            }
            for ticket in &mut pending_control {
                ticket.response_published = true;
                request_ids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .complete(&ticket.request_id);
            }
        }
        let idle = pending.is_empty()
            && pending_initialize.is_empty()
            && pending_control.is_empty()
            && ready.is_empty()
            && current.is_none();
        if sender_closed && idle {
            return Ok(match writer_stop {
                Some(WriterStop::Lost(reason)) => Some(reason),
                _ => None,
            });
        }
        if !progressed {
            if sender_closed {
                thread::sleep(Duration::from_millis(2));
            } else if idle && !logs_held {
                match receiver.recv() {
                    Ok(work) => incoming = Some(work),
                    Err(_) => sender_closed = true,
                }
            } else {
                // Held records go out as soon as the peer has read: they are
                // looked at again sooner than other waiting work.
                let wait = if logs_held {
                    LOG_HELD_WAIT
                } else if unentered || !pending_control.is_empty() {
                    // An Invoke not entered expires by the clock, and a control
                    // answer comes with no Wake.
                    Duration::from_millis(2)
                } else {
                    // Answers, receipts and records wake the loop. It still looks
                    // on its own: a thread that marked a Wake and was preempted
                    // before queueing it holds back every later Wake meanwhile.
                    Duration::from_millis(50)
                };
                match receiver.recv_timeout(wait) {
                    Ok(work) => incoming = Some(work),
                    Err(mpsc::RecvTimeoutError::Disconnected) => sender_closed = true,
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                }
            }
        }
    }
}

// Takes one connection from a blocking listener, so the stream is blocking too.
// With a deadline it fails with TimedOut once that has passed and none is
// waiting; one that is waiting then is still taken.
fn accept_by(listener: &UnixListener, deadline: Option<Instant>) -> io::Result<UnixStream> {
    while let Some(deadline) = deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        // Rounded up, so that the last wait does not spin.
        let millis = i32::try_from(remaining.as_nanos().div_ceil(1_000_000)).unwrap_or(i32::MAX);
        let mut descriptor = libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `descriptor` is one initialized pollfd and poll does not retain it.
        match unsafe { libc::poll(&mut descriptor, 1, millis) } {
            -1 => {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted {
                    return Err(error);
                }
            }
            0 if remaining.is_zero() => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "host connection deadline elapsed",
                ));
            }
            0 => {}
            _ => break,
        }
    }
    Ok(listener.accept()?.0)
}

fn accept_one(
    listener: UnixListener,
    deadline: Option<Instant>,
    control_connection: bool,
    host: Arc<Host>,
) -> io::Result<()> {
    let stream = accept_by(&listener, deadline)?;
    serve_connection(stream, control_connection, host)
}

struct SocketPaths(PathBuf, PathBuf);

impl Drop for SocketPaths {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        let _ = std::fs::remove_file(&self.1);
    }
}

struct StartupOptions {
    control_path: PathBuf,
    invoke_path: PathBuf,
    worker_count: usize,
    managed_ready_fd: bool,
    invoke_response_bytes: bool,
    managed_listeners: bool,
    // The descriptors of the inherited control and invoke listeners: 6 and 7
    // unless the starter names others (--managed-listeners=CONTROL,INVOKE).
    managed_listener_fds: (libc::c_int, libc::c_int),
    rooms: net::Sizes,
    fetch: net::FetchLimits,
    bindings: net::BindingLimits,
    times: Times,
    debug: bool,
}

const DEFAULT_MANAGED_LISTENER_FDS: (libc::c_int, libc::c_int) = (6, 7);

// A starter that cannot keep 6 and 7 free (a Go runtime holds some low
// descriptors) names the two numbers it did place the listeners at. They must
// differ and stay clear of 0 to 3 (standard streams and the READY descriptor).
fn parse_managed_listener_fds(value: &str) -> io::Result<(libc::c_int, libc::c_int)> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "managed listener descriptors must be two different numbers from 4 up");
    let (control, invoke) = value.split_once(',').ok_or_else(invalid)?;
    let number = |text: &str| -> io::Result<libc::c_int> {
        if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(invalid());
        }
        text.parse::<libc::c_int>().ok().filter(|fd| *fd >= 4).ok_or_else(invalid)
    };
    let (control, invoke) = (number(control)?, number(invoke)?);
    if control == invoke {
        return Err(invalid());
    }
    Ok((control, invoke))
}

const STARTUP_ARGS_EXPECTED: &str = "expected socket paths, room bytes, fetch limits, binding limits, times, optional worker count, log level, managed fd 3, and byte responses";

fn parse_startup_args(mut args: impl Iterator<Item = OsString>) -> io::Result<StartupOptions> {
    let mut control = None;
    let mut invoke = None;
    let mut worker_count = None;
    let mut managed_ready_fd = false;
    let mut invoke_response_bytes = false;
    let mut managed_listeners = false;
    let mut managed_listener_fds = DEFAULT_MANAGED_LISTENER_FDS;
    let mut rooms = None;
    let mut fetch = None;
    let mut bindings = None;
    let mut times = None;
    let mut debug = None;
    while let Some(flag) = args.next() {
        match flag.to_str() {
            Some("--control-socket") if control.is_none() => {
                control = Some(PathBuf::from(args.next().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "control socket requires a path",
                    )
                })?));
            }
            Some("--invoke-socket") if invoke.is_none() => {
                invoke = Some(PathBuf::from(args.next().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invoke socket requires a path")
                })?));
            }
            Some("--worker-count") if worker_count.is_none() => {
                let value = args.next().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "worker count is required")
                })?;
                let count = value.to_str().and_then(|value| value.parse::<usize>().ok());
                worker_count = Some(match count {
                    Some(count @ 1..=MAX_WORKER_COUNT) => count,
                    _ => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "worker count must be 1 to 64",
                        ));
                    }
                });
            }
            Some("--room-bytes") if rooms.is_none() => {
                let value = args.next();
                rooms = Some(
                    value
                        .as_deref()
                        .and_then(|value| value.to_str())
                        .and_then(net::Sizes::parse)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "room bytes must be four sizes: input,answer,waiting,fetch",
                            )
                        })?,
                );
            }
            Some("--fetch-limits") if fetch.is_none() => {
                let value = args.next();
                fetch = Some(
                    value
                        .as_deref()
                        .and_then(|value| value.to_str())
                        .and_then(net::FetchLimits::parse)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "fetch limits must be four positive integers: response_body,requests_per_call,concurrent_requests_per_call,max_timers",
                            )
                        })?,
                );
            }
            Some("--binding-limits") if bindings.is_none() => {
                let value = args.next();
                bindings = Some(
                    value
                        .as_deref()
                        .and_then(|value| value.to_str())
                        .and_then(net::BindingLimits::parse)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "invalid binding limits: expected file_bytes,name_bytes,key_bytes,concurrent_reads,read_overhead,road_request_bytes",
                            )
                        })?,
                );
            }
            Some("--times") if times.is_none() => {
                let value = args.next();
                times = Some(
                    value
                        .as_deref()
                        .and_then(|value| value.to_str())
                        .and_then(Times::parse)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "times must be eleven positive unsigned 32-bit numbers in milliseconds: entry_deadline,run_time,wait_time,initialize_time,http_answer_time,read_header_timeout,fetch_response_time,fetch_get_time,fetch_idle_time,undated_priority_after,stats_priority_after",
                            )
                        })?,
                );
            }
            Some("--managed-ready-fd=3") if !managed_ready_fd => managed_ready_fd = true,
            Some("--invoke-response-bytes") if !invoke_response_bytes => {
                invoke_response_bytes = true;
            }
            Some("--managed-listeners") if !managed_listeners => managed_listeners = true,
            Some(named) if !managed_listeners && named.starts_with("--managed-listeners=") => {
                managed_listener_fds = parse_managed_listener_fds(&named["--managed-listeners=".len()..])?;
                managed_listeners = true;
            }
            Some("--log-level") if debug.is_none() => {
                debug = match args.next().as_deref().and_then(|value| value.to_str()) {
                    Some("info") => Some(false),
                    Some("debug") => Some(true),
                    _ => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "log level must be info or debug",
                        ));
                    }
                };
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    STARTUP_ARGS_EXPECTED,
                ));
            }
        }
    }
    let control_path = control.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "control socket path is required",
        )
    })?;
    let invoke_path = invoke.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "invoke socket path is required",
        )
    })?;
    if control_path == invoke_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "control and invoke sockets must use separate paths",
        ));
    }
    if managed_listeners && !managed_ready_fd {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "managed listeners require managed readiness fd 3"));
    }
    let rooms = rooms
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "room bytes are required"))?;
    let fetch = fetch
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "fetch limits are required"))?;
    let bindings = bindings.ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "binding limits are required")
    })?;
    let times =
        times.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "times are required"))?;
    Ok(StartupOptions {
        control_path,
        invoke_path,
        worker_count: worker_count.unwrap_or(DEFAULT_WORKER_COUNT),
        managed_ready_fd,
        invoke_response_bytes,
        managed_listeners,
        managed_listener_fds,
        rooms,
        fetch,
        bindings,
        times,
        debug: debug.unwrap_or(false),
    })
}

fn prepare_managed_listeners(
    control: &Path,
    invoke: &Path,
    fds: (libc::c_int, libc::c_int),
) -> io::Result<(UnixListener, UnixListener)> {
    // Claim every live descriptor before validating either one, so rejection closes both.
    let claim = |fd| {
        // SAFETY: F_GETFD only inspects the descriptor; a successful check makes it safe to claim.
        if unsafe { libc::fcntl(fd, libc::F_GETFD) } == -1 {
            None
        } else {
            // SAFETY: the inherited descriptor is live and exclusively owned by this process.
            Some(unsafe { UnixListener::from_raw_fd(fd) })
        }
    };
    let control_listener = claim(fds.0);
    let invoke_listener = claim(fds.1);
    let (control_listener, invoke_listener) = match (control_listener, invoke_listener) {
        (Some(control), Some(invoke)) => (control, invoke),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "managed listener fd is closed",
            ));
        }
    };
    for (listener, path) in [(&control_listener, control), (&invoke_listener, invoke)] {
        let fd = listener.as_raw_fd();
        for (option, expected) in [(libc::SO_TYPE, libc::SOCK_STREAM), (libc::SO_ACCEPTCONN, 1)] {
            let mut value: libc::c_int = 0;
            let mut len = std::mem::size_of_val(&value) as libc::socklen_t;
            // SAFETY: value and len are valid output buffers for getsockopt.
            if unsafe { libc::getsockopt(fd, libc::SOL_SOCKET, option, &mut value as *mut _ as *mut libc::c_void, &mut len) } == -1 {
                return Err(io::Error::last_os_error());
            }
            if value != expected {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "managed fd is not a listening stream socket"));
            }
        }
        if listener.local_addr()?.as_pathname() != Some(path) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "managed listener path mismatch"));
        }
        listener.set_nonblocking(false)?;
        // SAFETY: F_GETFD and F_SETFD operate on the owned descriptor.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags == -1 || unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } == -1 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok((control_listener, invoke_listener))
}

fn prepare_managed_ready_fd(enabled: bool) -> io::Result<Option<std::fs::File>> {
    if !enabled {
        return Ok(None);
    }
    // Check the raw descriptor before constructing an owning File: from_raw_fd
    // requires a live descriptor, while fd 3 is optional in standalone mode.
    // SAFETY: F_GETFL only inspects the inherited descriptor.
    let flags = unsafe { libc::fcntl(3, libc::F_GETFL) };
    if flags == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful F_GETFL establishes that fd 3 is open. Claim it
    // immediately so every subsequent validation error closes the owned fd.
    let ready = unsafe { std::fs::File::from_raw_fd(3) };
    if flags & libc::O_ACCMODE == libc::O_RDONLY {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "managed readiness fd 3 is not writable",
        ));
    }
    if !ready.metadata()?.file_type().is_fifo() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "managed readiness fd 3 is not a pipe",
        ));
    }
    let nonblocking = flags | libc::O_NONBLOCK;
    // SAFETY: ready owns fd 3 and F_SETFL updates its open-file status flags.
    if unsafe { libc::fcntl(3, libc::F_SETFL, nonblocking) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // Verify the actual owned open-file description has the required flag.
    // SAFETY: F_GETFL only inspects the descriptor owned by ready.
    let verified_flags = unsafe { libc::fcntl(3, libc::F_GETFL) };
    if verified_flags == -1 {
        return Err(io::Error::last_os_error());
    }
    if verified_flags & libc::O_NONBLOCK == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "managed readiness fd 3 could not be made nonblocking",
        ));
    }
    ensure_managed_ready_writable(3)?;
    Ok(Some(ready))
}

fn ensure_managed_ready_writable(fd: libc::c_int) -> io::Result<()> {
    let mut descriptor = libc::pollfd {
        fd,
        events: libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: descriptor points to one valid pollfd for the duration of poll.
    let ready = unsafe { libc::poll(&mut descriptor, 1, 0) };
    if ready == -1 {
        return Err(io::Error::last_os_error());
    }
    if ready == 0
        || descriptor.revents & libc::POLLOUT == 0
        || descriptor.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0
    {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "managed readiness fd 3 is not writable",
        ));
    }
    Ok(())
}

fn wait_managed_ready_writable(fd: libc::c_int, deadline: Instant) -> io::Result<()> {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "managed readiness publication deadline elapsed",
            ));
        }
        let timeout_ms = remaining.as_millis().clamp(1, i32::MAX as u128) as i32;
        let mut descriptor = libc::pollfd {
            fd,
            events: libc::POLLOUT,
            revents: 0,
        };
        // SAFETY: descriptor points to one valid pollfd for the duration of poll.
        let ready = unsafe { libc::poll(&mut descriptor, 1, timeout_ms) };
        if ready == -1 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        if ready == 0 {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "managed readiness publication deadline elapsed",
            ));
        }
        if descriptor.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0 {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "managed readiness pipe is closed",
            ));
        }
        if descriptor.revents & libc::POLLOUT != 0 {
            return Ok(());
        }
    }
}

fn write_managed_ready_byte(fd: libc::c_int, deadline: Instant) -> io::Result<()> {
    let byte = b'R';
    loop {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "managed readiness publication deadline elapsed",
            ));
        }
        // SAFETY: byte points to one readable byte and fd is the owned,
        // validated, nonblocking readiness pipe writer.
        let written = unsafe { libc::write(fd, (&byte as *const u8).cast(), 1) };
        if written == 1 {
            return Ok(());
        }
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "managed readiness write returned no byte",
            ));
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if error.kind() == io::ErrorKind::WouldBlock {
            wait_managed_ready_writable(fd, deadline)?;
            continue;
        }
        return Err(error);
    }
}

fn signal_managed_ready(ready: Option<std::fs::File>) -> io::Result<()> {
    let Some(ready) = ready else {
        return Ok(());
    };
    let fd = ready.as_raw_fd();
    let deadline = Instant::now() + MANAGED_READY_PUBLICATION_TIMEOUT;
    wait_managed_ready_writable(fd, deadline)?;
    write_managed_ready_byte(fd, deadline)
}

/// Implementation name reported by `--version`.
const HOST_IMPLEMENTATION: &str = "runv8-host-rust";

fn print_version() -> io::Result<()> {
    use std::io::Write as _;
    let line = serde_json::json!({
        "implementation": HOST_IMPLEMENTATION,
        "version": crate::diag_exit::build_id(),
        // V8 appends the embedder tag ("15.8.62.23-rusty"); the engine
        // version is the numeric part. The rusty_v8 crate is pinned in Cargo.
        "v8": v8::V8::get_version().split('-').next().unwrap_or_default(),
    });
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{line}")?;
    stdout.flush()
}

pub(super) fn run() -> io::Result<()> {
    use crate::diag_exit::Exit;
    use crate::diag_log::{Event, Writer};
    let mut args = env::args_os().skip(1).peekable();
    let options = if args.peek().is_some_and(|first| first == "--version") {
        if args.nth(1).is_none() {
            return print_version().inspect_err(|error| {
                let log = Writer::start(io::stderr());
                log.emit(Event::Exit(Exit::from_error(error)));
                log.close(false);
            });
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--version takes no other arguments",
        ))
    } else {
        parse_startup_args(args)
    };
    let log = Writer::with_debug(
        io::stderr(),
        options.as_ref().is_ok_and(|options| options.debug),
    );
    let result = options
        .inspect_err(|_| log.emit(Event::ConfigRefused))
        .and_then(|options| run_managed(options, &log));
    match &result {
        Ok(()) => log.emit(Event::Stop),
        Err(error) => log.emit(Event::Exit(Exit::from_error(error))),
    }
    log.close(result.is_ok());
    result
}

fn run_managed(options: StartupOptions, log: &crate::diag_log::Writer) -> io::Result<()> {
    use crate::diag_log::Event;
    log.emit(Event::Start);
    net::prepare()?;
    let control_path = options.control_path.clone();
    let invoke_path = options.invoke_path.clone();
    let inherited = if options.managed_listeners {
        Some(prepare_managed_listeners(&control_path, &invoke_path, options.managed_listener_fds)?)
    } else {
        None
    };
    let managed_ready = prepare_managed_ready_fd(options.managed_ready_fd)?;
    let (control_listener, invoke_listener, _socket_paths) =
        if let Some((control, invoke)) = inherited {
            (control, invoke, None)
        } else {
            let control = bind_socket(&control_path)?;
            let invoke = match bind_socket(&invoke_path) {
                Ok(listener) => listener,
                Err(error) => {
                    drop(control);
                    let _ = std::fs::remove_file(&control_path);
                    return Err(error);
                }
            };
            (
                control,
                invoke,
                Some(SocketPaths(control_path, invoke_path)),
            )
        };
    initialize_v8();
    crate::deadline::DeadlineRegistry::initialize()?;
    let logs = Arc::new(LogQueue::new());
    let terminal_receipts: SharedTerminalReceipts = Arc::new(Mutex::new(HashMap::new()));
    log.report_host_summary();
    let registry: SharedRegistry = Arc::new(Mutex::new(Registry {
        tasks: HashMap::new(),
        next_worker: 0,
        next_control_operation_id: 0,
        pending_owner_operations: HashSet::new(),
    }));
    let diagnostics = log.emitter();
    log.install_worker_panic_hook();
    let invoke_queues = Host::new_invoke_queues(options.worker_count, Some(diagnostics.counters()));
    let destroy_lanes = Host::new_destroy_lanes(options.worker_count);
    let ack_wake = Arc::new(AckWake::default());
    let mut workers = Vec::with_capacity(options.worker_count);
    let usage = UsageBoard::default();
    let mut worker_threads: Vec<JoinHandle<()>> = Vec::with_capacity(options.worker_count);
    let (worker_ready_sender, worker_ready_receiver) = mpsc::sync_channel(options.worker_count);
    // Given to the workers once the Host is made.
    let shared_host = Arc::new(OnceLock::new());
    let answer_room = Room::new(options.rooms.answer);
    net::set_fetch_limits(options.fetch);
    net::set_binding_limits(options.bindings);
    times::set(options.times);
    for worker_id in 0..options.worker_count {
        let (sender, receiver) = command_queue::channel();
        let shared = WorkerShared {
            worker_id: worker_id as u16,
            registry: Arc::clone(&registry),
            invoke_queue: Arc::clone(&invoke_queues[worker_id]),
            terminal_receipts: Arc::clone(&terminal_receipts),
            destroy_lane: Arc::clone(&destroy_lanes[worker_id]),
            log_sink: Arc::clone(&logs),
            host: Arc::clone(&shared_host),
            answer_room: Arc::clone(&answer_room),
        };
        let worker_ack_wake = Arc::clone(&ack_wake);
        let worker_diagnostics = diagnostics.clone();
        let worker_usage = usage.clone();
        let worker_ready = worker_ready_sender.clone();
        match thread::Builder::new()
            .name(format!("runv8-worker-{worker_id}"))
            .spawn(move || {
                worker_loop(
                    shared,
                    receiver,
                    worker_ack_wake,
                    worker_usage,
                    Some(worker_diagnostics),
                    worker_ready,
                )
            }) {
            Ok(handle) => {
                workers.push(sender);
                worker_threads.push(handle);
            }
            Err(error) => {
                drop(sender);
                drop(workers);
                for worker_thread in worker_threads {
                    let _ = worker_thread.join();
                }
                return Err(error);
            }
        }
    }
    drop(worker_ready_sender);
    for _ in 0..options.worker_count {
        if worker_ready_receiver.recv().is_err() {
            drop(workers);
            for worker_thread in worker_threads {
                let _ = worker_thread.join();
            }
            return Err(io::Error::other("V8 worker failed to initialize"));
        }
    }
    let mut host = Host::new_shared(
        workers,
        usage,
        logs,
        terminal_receipts,
        registry,
        invoke_queues,
        destroy_lanes,
        ack_wake,
        options.rooms,
        options.invoke_response_bytes,
    );
    host.diagnostics = Some(diagnostics);
    let host = Arc::new(host);
    let _ = shared_host.set(Arc::downgrade(&host));

    // Only a Host that a Manager started (it asks for READY) gives up on a
    // connection that does not come; one started by hand waits for it.
    let connect_by = options
        .managed_ready_fd
        .then(|| Instant::now() + MANAGER_CONNECT_TIMEOUT);
    let control_host = Arc::clone(&host);
    let control_thread = thread::Builder::new()
        .name("runv8-control-reader".to_owned())
        .spawn(move || accept_one(control_listener, connect_by, true, control_host))?;
    let invoke_host = Arc::clone(&host);
    let invoke_thread = thread::Builder::new()
        .name("runv8-invoke-reader".to_owned())
        .spawn(move || accept_one(invoke_listener, connect_by, false, invoke_host))?;

    signal_managed_ready(managed_ready)?;
    log.emit(Event::Ready);

    let control_result = control_thread
        .join()
        .map_err(|_| io::Error::other("control connection thread panicked"))
        .and_then(|result| result);
    let invoke_result = invoke_thread
        .join()
        .map_err(|_| io::Error::other("invoke connection thread panicked"))
        .and_then(|result| result);
    drop(host);
    let worker_result = worker_threads.into_iter().try_for_each(|worker_thread| {
        worker_thread
            .join()
            .map_err(|_| io::Error::other("worker thread panicked"))
    });
    control_result?;
    invoke_result?;
    worker_result
}
