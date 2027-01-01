use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::os::fd::OwnedFd;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};

use crate::adapters::http::front::MAX_CALLS;
use crate::adapters::logs::diag_log::{Emitter, HostCounters, Invocation, InvokeEvent};
use crate::adapters::logs::log_queue::LogQueue;
use crate::adapters::settings::limits::Sizes;
use crate::adapters::settings::startup::StartupOptions;
use crate::adapters::v8::worker::UsageBoard;
use crate::driver::deadline::ExecutionStartGate;
use crate::driver::net;
use command_queue::CommandSender;
use room::{Hold, Seat, Seats};
use runv8_execution::isolate::TaskPhase;
use runv8_execution::schedule::{QueueCounters, ScheduledInvoke, WorkerQueueAdmission};
use runv8_host::wire::{Method, Response, TerminationMode};
use runv8_host::{DestroyAck, DestroyCause, DestroyExecutionKind, EngineError, TaskKey};
use runv8_runtime::prepare::{PrepareOperation, PrepareOutcome};
use serde::Serialize;
use worker::{
    active_timeout_publication, emit_console_logs, record_worker_terminal_acks, reserve_if_over,
};

mod command_queue;
mod control;
pub(crate) mod front;
mod managed;
mod response;
pub(crate) mod room;
mod waiting;
mod worker;

const MAX_TASKS: usize = 512;
const MAX_ACCEPTED_INVOKES_PER_TASK: usize = 65;
const MAX_WAITING_PER_TASK: usize = 64;
static NEXT_QUEUE_ID: AtomicU64 = AtomicU64::new(1);
const CONTROL_OWNER_OPERATION_CAPACITY: usize = 2 * MAX_TASKS;
const ERROR_PUBLICATION_TIMEOUT: Duration = Duration::from_millis(100);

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
#[derive(Clone)]
struct QueueDiagnostics(Arc<HostCounters>);

impl QueueCounters for QueueDiagnostics {
    fn enqueue(&self) {
        self.0.enqueue();
    }

    fn dequeue(&self, count: usize) {
        self.0.dequeue(count);
    }
}

fn next_queue_id() -> u64 {
    NEXT_QUEUE_ID
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .expect("invoke queue identity space exhausted")
}

type WorkerInvokeQueue<T> =
    runv8_execution::schedule::WorkerInvokeQueue<TaskKey, T, QueueDiagnostics>;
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
    operation: PrepareOperation<TaskKey>,
    outcome: OnceLock<PrepareOutcome>,
}

struct ControlResponseTicket {
    request_id: String,
    priority_at: Instant,
    response: Receiver<WorkerReply>,
    response_published: bool,
    sequence: u64,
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
        let Some(outcome) = self.owner_operation.as_ref().and_then(|token| {
            token.operation.take_outcome(
                key,
                self.worker_id,
                self.phase,
                self.phase_version,
                || token.outcome.get().copied(),
                pending,
            )
        }) else {
            return true;
        };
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
    rooms: Sizes,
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
                Arc::new(Mutex::new(WorkerInvokeQueue::new(
                    MAX_WAITING_PER_TASK,
                    next_queue_id,
                    counters.cloned().map(QueueDiagnostics),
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
        rooms: Sizes,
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
            seats: Seats::new(MAX_CALLS, rooms.input),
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

pub(crate) fn run_managed(options: StartupOptions, log: &crate::adapters::logs::diag_log::Writer) -> io::Result<()> {
    managed::run_managed(options, log)
}
