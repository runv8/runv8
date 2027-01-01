//! Only the diagnostic thread touches the Host's log sink.

use super::diag_exit::{self, Exit};
use crate::TaskKey;
use crate::driver::host_runtime::room::Room;
use crate::wire::Method;
use std::fmt::Write as _;
use std::io::Write;
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicBool, AtomicU64, Ordering},
    mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError},
};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

const CAPACITY: usize = 64;
const RESERVED: usize = 16;
const REPORT_INTERVAL: Duration = Duration::from_secs(60);
const CLOSE_BOUND: Duration = Duration::from_millis(100);

pub(crate) enum Event {
    Start,
    Ready,
    Stop,
    ConfigRefused,
    Exit(Exit),
    WorkerPanic(mpsc::Sender<()>),
    HeapLimitReached,
    /// V8 refused a built-in script's code cache: isolates compile the source from now on.
    CodeCacheRefused(&'static str),
    Connection(ConnectionEvent),
    Isolate(IsolateEvent),
    Wire {
        direction: WireDirection,
        method: Method,
        request: String,
        bytes: usize,
    },
    Forget {
        request: String,
        ok: bool,
    },
    Invoke {
        kind: InvokeEvent,
        task: String,
        create_seq: u64,
        request: Arc<str>,
    },
    Pod(PodEvent),
    /// What `fetch()` checks its `https:` peers against from now on.
    Roots(Roots),
    Dropped,
    HostSummary,
    Summary,
}

#[derive(Clone, Copy)]
pub(crate) enum Roots {
    /// The built-in list: the Host was passed no bundle.
    BuiltIn,
    /// The node's bundle: the certificate authorities taken from it, and the certificates left
    /// out as unreadable. With none taken, `https:` fails.
    Node { taken: usize, left: usize },
}

/// What the Host says of a Pod whose requests it accepts itself.
pub(crate) enum PodEvent {
    /// An admitted request has what its app came to, `duration_us` after its admission.
    Answered {
        answer: Answer,
        duration_us: u64,
        sandbox: Arc<str>,
        task: String,
        create_seq: u64,
        /// The number in the request's `req`.
        request: u64,
    },
    /// The Pod's socket could not be accepted on; `count` is the failures since its last record.
    AcceptFailed {
        sandbox: Arc<str>,
        /// The error of the system call, or 0.
        code: i32,
        count: u64,
    },
}

/// How an admitted request ended, as its record tells it.
#[derive(Clone, Copy)]
pub(crate) enum Answer {
    Completed,
    /// The app's own exception: no fault of the service.
    Exception,
    QueueExpired,
    RunExpired,
    WaitExceeded,
    /// Refused or failed, with a code that says which.
    Failed,
    /// What came of it is not known.
    Unknown,
}

impl Answer {
    /// Of the Host's error code, or None for an output.
    fn of(code: Option<&str>) -> Self {
        match code {
            None => Self::Completed,
            Some("js_exception") => Self::Exception,
            Some("queue_deadline_exceeded") => Self::QueueExpired,
            Some("deadline_exceeded") => Self::RunExpired,
            Some("invoke_wait_exceeded") => Self::WaitExceeded,
            Some(
                "worker_busy"
                | "task_busy"
                | "task_terminating"
                | "task_not_initialized"
                | "invalid_json"
                | "too_large"
                | "out_of_memory"
                | "unsupported_async"
                | "unsupported_import",
            ) => Self::Failed,
            Some(_) => Self::Unknown,
        }
    }

    fn level(self) -> Level {
        match self {
            Self::Completed | Self::Exception => Level::Debug,
            Self::QueueExpired
            | Self::RunExpired
            | Self::WaitExceeded
            | Self::Failed
            | Self::Unknown => Level::Warn,
        }
    }
}

impl PodEvent {
    fn identity(&self) -> (Level, &'static str) {
        match self {
            Self::Answered { answer, .. } => (
                answer.level(),
                match answer {
                    Answer::QueueExpired | Answer::RunExpired | Answer::WaitExceeded => {
                        "deadline.expired"
                    }
                    _ => "task.phase",
                },
            ),
            Self::AcceptFailed { .. } => (Level::Warn, "front.accept_failed"),
        }
    }

    fn append(self, line: &mut String) {
        match self {
            Self::Answered {
                answer,
                duration_us,
                sandbox,
                task,
                create_seq,
                request,
            } => {
                let (outcome, scope, fields) = match answer {
                    Answer::Completed => ("", "", r#","phase":"invoke_completed""#),
                    Answer::Exception => ("", "", r#","phase":"invoke_nonterminal_error""#),
                    Answer::QueueExpired => (
                        r#","result":"expired","reason":"INVOKE_QUEUE_DEADLINE_EXCEEDED""#,
                        r#","scope":"task","next":"none""#,
                        r#","method":"Invoke","stage":"queue""#,
                    ),
                    Answer::RunExpired => (
                        r#","result":"expired","reason":"INVOKE_DEADLINE_EXCEEDED""#,
                        r#","scope":"task","next":"none""#,
                        r#","method":"Invoke","stage":"execution""#,
                    ),
                    Answer::WaitExceeded => (
                        r#","result":"expired","reason":"INVOKE_WAIT_EXCEEDED""#,
                        r#","scope":"task","next":"none""#,
                        r#","method":"Invoke","stage":"wait""#,
                    ),
                    Answer::Failed => (
                        "",
                        r#","scope":"task","next":"none""#,
                        r#","phase":"invoke_nonterminal_error""#,
                    ),
                    Answer::Unknown => (
                        "",
                        r#","scope":"task","next":"unknown_outcome""#,
                        r#","phase":"invoke_unknown""#,
                    ),
                };
                let task = serde_json::to_string(&task).unwrap();
                let sandbox = serde_json::to_string(&*sandbox).unwrap();
                write!(
                    line,
                    r#","op":"Invoke"{outcome}{scope},"dur_us":{duration_us},"task":{task},"create_seq":{create_seq},"sandbox":{sandbox},"req":"front-{request}"{fields}"#
                )
                .unwrap();
            }
            Self::AcceptFailed {
                sandbox,
                code,
                count,
            } => {
                // For want of a descriptor the socket is tried again; any other failure that is
                // recorded ends it.
                let (reason, next, class) = if matches!(code, libc::EMFILE | libc::ENFILE) {
                    ("resource_exhausted", "retry", "resource_exhausted")
                } else {
                    ("serve_failed", "none", "syscall")
                };
                let sandbox = serde_json::to_string(&*sandbox).unwrap();
                write!(
                    line,
                    r#","result":"failed","reason":"{reason}","scope":"sandbox","next":"{next}","sandbox":{sandbox},"count":{count},"class":"{class}""#
                )
                .unwrap();
                if code != 0 {
                    write!(line, r#","errno":"{}""#, diag_exit::errno_name(code)).unwrap();
                }
                line.push_str(r#","role":"front""#);
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct HostCounters {
    queue_depth: AtomicU64,
    queue_high_water: AtomicU64,
    invoke_queued: AtomicU64,
    invoke_rejected: AtomicU64,
    completed: AtomicU64,
    exception: AtomicU64,
    syntax_error: AtomicU64,
    limit: AtomicU64,
    timed_out: AtomicU64,
    killed: AtomicU64,
    isolates_live: AtomicU64,
    stats_answers: AtomicU64,
    /// What the connections that wait for the other side weigh now, and how many were closed
    /// to keep that within its room.
    waiting_bytes: AtomicU64,
    waiting_closed: AtomicU64,
    /// What `fetch()` holds, once a Host has it.
    fetch_room: OnceLock<Arc<Room>>,
    /// Set once the Host serves: from then on host.summary is reported.
    serving: AtomicBool,
}

impl HostCounters {
    pub(crate) fn enqueue(&self) {
        self.invoke_queued.fetch_add(1, Ordering::Relaxed);
        let depth = self.queue_depth.fetch_add(1, Ordering::Relaxed) + 1;
        self.queue_high_water.fetch_max(depth, Ordering::Relaxed);
    }

    pub(crate) fn dequeue(&self, count: usize) {
        if count != 0 {
            self.queue_depth.fetch_sub(count as u64, Ordering::Relaxed);
        }
    }

    pub(crate) fn waiting(&self, bytes: usize) {
        self.waiting_bytes.store(bytes as u64, Ordering::Relaxed);
    }

    pub(crate) fn closed_to_make_room(&self) {
        self.waiting_closed.fetch_add(1, Ordering::Relaxed);
    }

    /// The room of `fetch()`, which host.summary reads.
    pub(crate) fn fetch_room(&self, room: Arc<Room>) {
        let _ = self.fetch_room.set(room);
    }

    fn record_invoke(&self, event: InvokeEvent) {
        let counter = match event {
            InvokeEvent::QueueFull(_) | InvokeEvent::NoRoom => &self.invoke_rejected,
            InvokeEvent::Completed { class, .. } => match class {
                CompletedInvoke::Ok => &self.completed,
                CompletedInvoke::Exception | CompletedInvoke::InvalidJson => &self.exception,
                CompletedInvoke::SyntaxError => &self.syntax_error,
                CompletedInvoke::Limit | CompletedInvoke::OutOfMemory => &self.limit,
            },
            InvokeEvent::TimedOut { .. } => &self.timed_out,
            InvokeEvent::Killed { .. } => &self.killed,
            InvokeEvent::Entered | InvokeEvent::WatchdogClaimed | InvokeEvent::KillClaimed => {
                return;
            }
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn append(&self, line: &mut String, dropped: Dropped) {
        let depth = self.queue_depth.load(Ordering::Relaxed);
        let high_water = self.queue_high_water.load(Ordering::Relaxed).max(depth);
        let (fetch_bytes, fetch_refused) = self
            .fetch_room
            .get()
            .map_or((0, 0), |room| (room.held() as u64, room.refused()));
        line.push_str(r#","scope":"host""#);
        for (key, count) in [
            ("queue_depth", depth),
            ("queue_high_water", high_water),
            ("invoke_queued", self.invoke_queued.load(Ordering::Relaxed)),
            (
                "invoke_rejected",
                self.invoke_rejected.load(Ordering::Relaxed),
            ),
            ("completed", self.completed.load(Ordering::Relaxed)),
            ("exception", self.exception.load(Ordering::Relaxed)),
            ("syntax_error", self.syntax_error.load(Ordering::Relaxed)),
            ("limit", self.limit.load(Ordering::Relaxed)),
            ("timed_out", self.timed_out.load(Ordering::Relaxed)),
            ("killed", self.killed.load(Ordering::Relaxed)),
            ("isolates_live", self.isolates_live.load(Ordering::Relaxed)),
            ("stats_answers", self.stats_answers.load(Ordering::Relaxed)),
            ("waiting_bytes", self.waiting_bytes.load(Ordering::Relaxed)),
            (
                "waiting_closed",
                self.waiting_closed.load(Ordering::Relaxed),
            ),
            ("fetch_bytes", fetch_bytes),
            ("fetch_refused", fetch_refused),
            ("dropped_rate", dropped.rate),
            ("dropped_queue", dropped.queue),
            ("dropped_write", dropped.write),
        ] {
            write!(line, r#","{key}":{count}"#).unwrap();
        }
    }
}

pub(crate) enum ConnectionEvent {
    Closed,
    Lost(&'static str),
    Violation(&'static str),
}

pub(crate) enum IsolateEvent {
    Created,
    Destroyed,
}

pub(crate) enum WireDirection {
    Request,
    Response,
}

#[derive(Clone, Copy)]
pub(crate) enum InvokeEvent {
    QueueFull(usize),
    /// The Host's room for unfinished calls has none for the task's.
    NoRoom,
    Entered,
    WatchdogClaimed,
    KillClaimed,
    Completed {
        class: CompletedInvoke,
        duration_us: u64,
    },
    TimedOut {
        claimant: TimeoutClaimant,
        duration_us: u64,
    },
    Killed {
        duration_us: u64,
    },
}

#[derive(Clone, Copy)]
pub(crate) enum CompletedInvoke {
    Ok,
    Exception,
    InvalidJson,
    SyntaxError,
    Limit,
    /// The Host could not get memory for the result: told apart from the limits on its size.
    OutOfMemory,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimeoutClaimant {
    Finish,
    Watchdog,
    Terminate,
}

#[derive(Clone)]
pub(crate) struct Invocation {
    emitter: Emitter,
    request: Arc<str>,
}

impl Invocation {
    pub(crate) fn emit(&self, key: &TaskKey, kind: InvokeEvent) {
        self.emitter.counters.record_invoke(kind);
        if kind.identity().0 == Level::Debug && !self.emitter.debug {
            return;
        }
        self.emitter.emit(Event::Invoke {
            kind,
            task: key.task_id.clone(),
            create_seq: key.generation.create_sequence,
            request: Arc::clone(&self.request),
        });
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Level {
    Info,
    Warn,
    Error,
    Debug,
}

impl Event {
    /// Whether it is the record of one request. Those that are not DEBUG have an allowance of
    /// their own, so that many refused or expired requests take nothing from other records.
    fn of_one_request(&self) -> bool {
        matches!(
            self,
            Self::Pod(PodEvent::Answered { .. })
                | Self::Invoke {
                    kind: InvokeEvent::QueueFull(_) | InvokeEvent::NoRoom,
                    ..
                }
        )
    }

    fn identity(&self) -> (Level, &'static str) {
        match self {
            Self::Start => (Level::Info, "host.start"),
            Self::Ready => (Level::Info, "host.ready"),
            Self::Stop => (Level::Info, "host.stop"),
            Self::ConfigRefused => (Level::Warn, "host.config_refused"),
            Self::Exit(_) => (Level::Error, "host.exit"),
            Self::WorkerPanic(_) => (Level::Error, "worker.panic"),
            Self::HeapLimitReached => (Level::Warn, "heap.limit_reached"),
            Self::CodeCacheRefused(_) => (Level::Warn, "host.code_cache_refused"),
            Self::Connection(ConnectionEvent::Closed) => (Level::Info, "host.connection_closed"),
            Self::Connection(ConnectionEvent::Lost(_)) => (Level::Warn, "host.connection_lost"),
            Self::Connection(ConnectionEvent::Violation(_)) => (Level::Warn, "wire.violation"),
            Self::Isolate(IsolateEvent::Created) => (Level::Debug, "isolate.created"),
            Self::Isolate(IsolateEvent::Destroyed) => (Level::Debug, "isolate.destroyed"),
            Self::Wire { direction, .. } => (
                Level::Debug,
                match direction {
                    WireDirection::Request => "wire.request",
                    WireDirection::Response => "wire.response",
                },
            ),
            Self::Forget { .. } => (Level::Debug, "host_call.forget"),
            Self::Invoke { kind, .. } => kind.identity(),
            Self::Pod(event) => event.identity(),
            Self::Roots(Roots::Node { taken: 0, .. }) => (Level::Warn, "fetch.roots"),
            Self::Roots(_) => (Level::Info, "fetch.roots"),
            Self::Dropped => (Level::Warn, "diag.dropped"),
            Self::HostSummary => (Level::Info, "host.summary"),
            Self::Summary => (Level::Info, "diag.summary"),
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
struct Dropped {
    rate: u64,
    queue: u64,
    write: u64,
}

#[derive(Clone, Copy, Default)]
struct Stats {
    emitted: [u64; 4],
    written: u64,
    dropped: Dropped,
    queue_high_water: usize,
    longest_line: usize,
}

struct Bucket {
    last: Instant,
    tokens: f64,
    burst: f64,
}

impl Bucket {
    fn new(now: Instant, burst: f64) -> Self {
        Self {
            last: now,
            tokens: burst,
            burst,
        }
    }

    fn take(&mut self, now: Instant, per_second: f64) -> bool {
        self.tokens = (self.tokens + now.duration_since(self.last).as_secs_f64() * per_second)
            .min(self.burst);
        self.last = now;
        if self.tokens < 1.0 {
            return false;
        }
        self.tokens -= 1.0;
        true
    }
}

struct Entry {
    event: Event,
    at: SystemTime,
}

impl Entry {
    fn new(event: Event) -> Self {
        Self {
            event,
            at: SystemTime::now(),
        }
    }
}

struct State {
    input: Option<SyncSender<Entry>>,
    queued: usize,
    general: Bucket,
    reserved: Bucket,
    debug: Bucket,
    /// For the records of single requests that are not DEBUG.
    requests: Bucket,
    pending: Dropped,
    stats: Stats,
    contended: Arc<[AtomicU64; 4]>,
    clean: bool,
    abandoned: bool,
}

impl State {
    fn note_drop(&mut self, increment: impl Fn(&mut Dropped)) {
        increment(&mut self.pending);
        increment(&mut self.stats.dropped);
    }

    fn collect_contention(&mut self) {
        let mut total = 0;
        for (emitted, contended) in self.stats.emitted.iter_mut().zip(self.contended.iter()) {
            let count = contended.swap(0, Ordering::Relaxed);
            *emitted += count;
            total += count;
        }
        self.note_drop(|drops| drops.queue += total);
    }
}

pub(crate) struct Writer {
    emitter: Emitter,
    finished: Receiver<()>,
}

#[derive(Clone)]
pub(crate) struct Emitter {
    state: Arc<Mutex<State>>,
    contended: Arc<[AtomicU64; 4]>,
    debug: bool,
    counters: Arc<HostCounters>,
}

impl Writer {
    pub(crate) fn start(sink: impl Write + Send + 'static) -> Self {
        Self::with_debug(sink, false)
    }

    pub(crate) fn with_debug(sink: impl Write + Send + 'static, debug: bool) -> Self {
        Self::with_report_interval(sink, debug, REPORT_INTERVAL)
    }

    fn with_report_interval(
        sink: impl Write + Send + 'static,
        debug: bool,
        interval: Duration,
    ) -> Self {
        let (input, queue) = mpsc::sync_channel(CAPACITY);
        let (done, finished) = mpsc::channel();
        let now = Instant::now();
        let contended = Arc::new(std::array::from_fn(|_| AtomicU64::new(0)));
        let state = Arc::new(Mutex::new(State {
            input: Some(input),
            queued: 0,
            general: Bucket::new(now, 10.0),
            reserved: Bucket::new(now, 10.0),
            debug: Bucket::new(now, 200.0),
            requests: Bucket::new(now, 200.0),
            pending: Dropped::default(),
            stats: Stats::default(),
            contended: Arc::clone(&contended),
            clean: false,
            abandoned: false,
        }));
        let worker = Arc::clone(&state);
        let counters = Arc::new(HostCounters::default());
        let worker_counters = Arc::clone(&counters);
        // Generate the identity before spawning so the worker need not open a
        // descriptor while startup validates the inherited readiness fd.
        let proc_id = diag_exit::new_proc();
        // A failed spawn disconnects the queue and never fails Host startup.
        let _ = thread::Builder::new()
            .name("runv8-diag".into())
            .spawn(move || {
                drain(
                    &worker,
                    queue,
                    sink,
                    &proc_id,
                    debug,
                    interval,
                    &worker_counters,
                );
                let _ = done.send(());
            });
        Self {
            emitter: Emitter {
                state,
                contended,
                debug,
                counters,
            },
            finished,
        }
    }

    pub(crate) fn emitter(&self) -> Emitter {
        self.emitter.clone()
    }

    pub(crate) fn emit(&self, event: Event) {
        self.emitter.emit(event);
    }

    pub(crate) fn install_worker_panic_hook(&self) {
        let emitter = self.emitter();
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if !thread::current()
                .name()
                .is_some_and(|name| name.starts_with("runv8-worker-"))
            {
                previous(info);
                return;
            }

            // Production aborts after the hook returns. Give the writer one
            // bounded chance to publish the record without waiting for its lock
            // or inheriting the sink's ability to block.
            let (attempted, wait) = mpsc::channel();
            emitter.emit(Event::WorkerPanic(attempted));
            let _ = wait.recv_timeout(CLOSE_BOUND);
        }));
    }

    /// Marks the Host as serving: host.summary is reported from now on.
    pub(crate) fn report_host_summary(&self) {
        self.emitter.counters.serving.store(true, Ordering::Release);
    }

    pub(crate) fn close(self, clean: bool) {
        {
            let mut state = self.emitter.state.lock().unwrap();
            state.clean = clean;
            state.input.take();
        }
        if self.finished.recv_timeout(CLOSE_BOUND) == Err(RecvTimeoutError::Timeout) {
            let mut state = self.emitter.state.lock().unwrap();
            let queued = std::mem::take(&mut state.queued);
            state.note_drop(|drops| drops.write += queued as u64);
            state.abandoned = true;
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.emitter.state.lock().unwrap().input.take();
    }
}

impl Emitter {
    pub(crate) fn counters(&self) -> &Arc<HostCounters> {
        &self.counters
    }

    pub(crate) fn connection(&self, event: ConnectionEvent) {
        self.emit(Event::Connection(event));
    }

    pub(crate) fn isolate(&self, event: IsolateEvent) {
        match event {
            IsolateEvent::Created => self.counters.isolates_live.fetch_add(1, Ordering::Relaxed),
            IsolateEvent::Destroyed => self.counters.isolates_live.fetch_sub(1, Ordering::Relaxed),
        };
        if self.debug {
            self.emit(Event::Isolate(event));
        }
    }

    pub(crate) fn heap_limit_reached(&self) {
        self.emit(Event::HeapLimitReached);
    }

    pub(crate) fn code_cache_refused(&self, source: &'static str) {
        self.emit(Event::CodeCacheRefused(source));
    }

    pub(crate) fn wire(
        &self,
        direction: WireDirection,
        method: Method,
        request: &str,
        bytes: usize,
    ) {
        if self.debug {
            self.emit(Event::Wire {
                direction,
                method,
                request: request.to_owned(),
                bytes,
            });
        }
    }

    pub(crate) fn invocation(&self, request: &str) -> Invocation {
        Invocation {
            emitter: self.clone(),
            request: Arc::from(request),
        }
    }

    pub(crate) fn forget(&self, request: &str, ok: bool) {
        if self.debug {
            self.emit(Event::Forget {
                request: request.to_owned(),
                ok,
            });
        }
    }

    pub(crate) fn response(&self, method: Method, request: &str, bytes: usize, ok: bool) {
        match method {
            Method::Stats if ok => {
                self.counters.stats_answers.fetch_add(1, Ordering::Relaxed);
            }
            Method::Forget => self.forget(request, ok),
            _ => {}
        }
        self.wire(WireDirection::Response, method, request, bytes);
    }

    /// Says how an admitted request ended: `code` is the Host's error code, None for an output.
    pub(crate) fn answered(
        &self,
        sandbox: &Arc<str>,
        key: &TaskKey,
        request: u64,
        code: Option<&str>,
        duration: Duration,
    ) {
        let answer = Answer::of(code);
        if answer.level() == Level::Debug && !self.debug {
            return;
        }
        self.emit(Event::Pod(PodEvent::Answered {
            answer,
            duration_us: duration.as_micros().min(u128::from(u64::MAX)) as u64,
            sandbox: Arc::clone(sandbox),
            task: key.task_id.clone(),
            create_seq: key.generation.create_sequence,
            request,
        }));
    }

    pub(crate) fn roots(&self, roots: Roots) {
        self.emit(Event::Roots(roots));
    }

    /// Whether the record was queued: the log's limits may drop it.
    pub(crate) fn accept_failed(&self, sandbox: &Arc<str>, code: i32, count: u64) -> bool {
        self.emit(Event::Pod(PodEvent::AcceptFailed {
            sandbox: Arc::clone(sandbox),
            code,
            count,
        }))
    }

    /// Whether the record was queued.
    fn emit(&self, event: Event) -> bool {
        let (level, _) = event.identity();
        // A descheduled log thread must never hold up control admission,
        // operations that hold lifecycle or deadline locks, or the net thread.
        let no_wait = matches!(
            event,
            Event::WorkerPanic(_)
                | Event::HeapLimitReached
                | Event::Pod(_)
                | Event::Roots(_)
                | Event::Invoke {
                    kind: InvokeEvent::QueueFull(_)
                        | InvokeEvent::NoRoom
                        | InvokeEvent::WatchdogClaimed
                        | InvokeEvent::KillClaimed,
                    ..
                }
        );
        let of_one_request = event.of_one_request();
        let entry = Entry::new(event);
        let mut state = if no_wait || level == Level::Debug {
            let Ok(state) = self.state.try_lock() else {
                self.contended[level as usize].fetch_add(1, Ordering::Relaxed);
                return false;
            };
            state
        } else {
            self.state.lock().unwrap()
        };
        if state.input.is_none() {
            return false;
        }
        state.stats.emitted[level as usize] += 1;
        let priority = matches!(level, Level::Warn | Level::Error) && !of_one_request;
        let limit = if priority {
            CAPACITY
        } else {
            CAPACITY - RESERVED
        };
        if state.queued >= limit {
            state.note_drop(|drops| drops.queue += 1);
            return false;
        }
        let now = Instant::now();
        let admitted = if level == Level::Debug {
            state.debug.take(now, 100.0)
        } else if of_one_request {
            state.requests.take(now, 100.0)
        } else {
            state.general.take(now, 1.0) || priority && state.reserved.take(now, 2.0)
        };
        if !admitted {
            state.note_drop(|drops| drops.rate += 1);
            return false;
        }
        match state.input.as_ref().unwrap().try_send(entry) {
            Ok(()) => {
                state.queued += 1;
                state.stats.queue_high_water = state.stats.queue_high_water.max(state.queued);
                return true;
            }
            Err(TrySendError::Full(_)) => state.note_drop(|drops| drops.queue += 1),
            Err(TrySendError::Disconnected(_)) => state.note_drop(|drops| drops.write += 1),
        }
        false
    }
}

fn drain(
    state: &Mutex<State>,
    queue: Receiver<Entry>,
    mut sink: impl Write,
    proc_id: &str,
    debug: bool,
    interval: Duration,
    counters: &HostCounters,
) {
    let build = diag_exit::build_id();
    let pid = std::process::id();
    let mut write = |entry| {
        write_entry(
            state, &mut sink, &build, proc_id, pid, debug, counters, entry,
        )
    };
    let mut next_report = Instant::now() + interval;
    loop {
        let now = Instant::now();
        if now >= next_report {
            next_report = now + interval;
            let report = {
                let mut state = state.lock().unwrap();
                state.collect_contention();
                let report = state.input.is_some()
                    && state.pending != Dropped::default()
                    && state.reserved.take(Instant::now(), 2.0);
                if report {
                    state.stats.emitted[Level::Warn as usize] += 1;
                }
                report
            };
            if report {
                write(Entry::new(Event::Dropped));
            }
            if counters.serving.load(Ordering::Acquire) {
                let report = {
                    let mut state = state.lock().unwrap();
                    if state.input.is_none() {
                        false
                    } else {
                        state.stats.emitted[Level::Info as usize] += 1;
                        let admitted = state.reserved.take(Instant::now(), 2.0);
                        if !admitted {
                            state.note_drop(|drops| drops.rate += 1);
                        }
                        admitted
                    }
                };
                if report {
                    write(Entry::new(Event::HostSummary));
                }
            }
        }
        let entry = match queue.recv_timeout(next_report.saturating_duration_since(Instant::now()))
        {
            Ok(entry) => {
                let mut state = state.lock().unwrap();
                if state.abandoned {
                    return;
                }
                // After this point the record belongs to the writer. Close
                // accounts only for entries that are still queued.
                state.queued -= 1;
                entry
            }
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => {
                let (summary, host_summary) = {
                    let mut state = state.lock().unwrap();
                    let now = Instant::now();
                    let summary = state.clean && !state.abandoned && state.reserved.take(now, 2.0);
                    let host_summary = counters.serving.load(Ordering::Acquire) && {
                        state.stats.emitted[Level::Info as usize] += 1;
                        let admitted = summary && state.reserved.take(now, 2.0);
                        if !admitted {
                            state.note_drop(|drops| drops.rate += 1);
                        }
                        admitted
                    };
                    (summary, host_summary)
                };
                if host_summary {
                    write(Entry::new(Event::HostSummary));
                }
                if summary && !state.lock().unwrap().abandoned {
                    write(Entry::new(Event::Summary));
                }
                return;
            }
        };
        write(entry);
    }
}

fn write_entry(
    state: &Mutex<State>,
    sink: &mut impl Write,
    build: &str,
    proc_id: &str,
    pid: u32,
    debug: bool,
    counters: &HostCounters,
    entry: Entry,
) {
    let (pending, stats) = {
        let mut state = state.lock().unwrap();
        state.collect_contention();
        (state.pending, state.stats)
    };
    let (level, name) = entry.event.identity();
    let level = match level {
        Level::Info => "INFO",
        Level::Warn => "WARN",
        Level::Error => "ERROR",
        Level::Debug => "DEBUG",
    };
    let mut line = diag_exit::record_prefix(entry.at, build, proc_id, pid, level, name);
    let mut panic_attempt = None;
    match entry.event {
        Event::Start => {
            let level = if debug { "DEBUG" } else { "INFO" };
            write!(line, r#","scope":"host","log_level":"{level}""#).unwrap();
        }
        Event::Ready | Event::Stop | Event::Isolate(_) => line.push_str(r#","scope":"host""#),
        Event::ConfigRefused => {
            line.push_str(r#","op":"start","result":"refused","reason":"invalid_input","scope":"host","next":"operator""#);
        }
        Event::Exit(exit) => exit.append(&mut line),
        Event::WorkerPanic(attempted) => {
            line.push_str(r#","op":"execute","result":"failed","reason":"worker_panic","scope":"host","next":"operator""#);
            panic_attempt = Some(attempted);
        }
        Event::HeapLimitReached => {
            line.push_str(r#","reason":"heap_limit","scope":"host","next":"operator""#);
        }
        Event::CodeCacheRefused(source) => {
            let source = serde_json::to_string(source).unwrap();
            write!(line, r#","scope":"host","next":"none","source":{source}"#).unwrap();
        }
        Event::Connection(ConnectionEvent::Closed) => {
            line.push_str(r#","reason":"eof","scope":"host""#);
        }
        Event::Connection(ConnectionEvent::Lost(reason)) => {
            write!(line, r#","op":"connection","result":"lost","reason":"{reason}","scope":"host","next":"unknown_outcome""#).unwrap();
        }
        Event::Connection(ConnectionEvent::Violation(reason)) => {
            write!(line, r#","op":"read","result":"refused","reason":"{reason}","scope":"host","next":"operator""#).unwrap();
        }
        Event::Wire {
            method,
            request,
            bytes,
            ..
        } => {
            let request = serde_json::to_string(&request).unwrap();
            let method = method.as_str();
            write!(
                line,
                r#","scope":"host","req":{request},"method":"{method}","bytes":{bytes}"#
            )
            .unwrap();
        }
        Event::Forget { request, ok } => {
            let request = serde_json::to_string(&request).unwrap();
            let result = if ok { "ok" } else { "refused" };
            write!(
                line,
                r#","result":"{result}","scope":"host","req":{request}"#
            )
            .unwrap();
        }
        Event::Invoke {
            kind,
            task,
            create_seq,
            request,
        } => {
            kind.append(&mut line, &task, create_seq, &request);
        }
        Event::Pod(event) => event.append(&mut line),
        Event::Roots(Roots::BuiltIn) => line.push_str(r#","scope":"host","source":"built_in""#),
        Event::Roots(Roots::Node { taken, left }) => {
            let (failed, next) = if taken == 0 {
                (
                    r#","result":"failed","reason":"https_fetch_fails""#,
                    r#","next":"operator""#,
                )
            } else {
                ("", "")
            };
            write!(
                line,
                r#"{failed},"scope":"host"{next},"source":"node","count":{taken},"left_out":{left}"#
            )
            .unwrap();
        }
        Event::Dropped =>line.push_str(r#","scope":"process","next":"none""#),
        Event::HostSummary => counters.append(&mut line, stats.dropped),
        Event::Summary => {
            let [info, warn, error, debug] = stats.emitted;
            let count = info + warn + error + debug;
            let Dropped { rate, queue, write } = stats.dropped;
            write!(line, r#","count":{count},"written":{},"dropped_rate":{rate},"dropped_queue":{queue},"dropped_write":{write},"queue_hw":{},"line_max":{},"emitted_debug":{debug},"emitted_info":{info},"emitted_warn":{warn},"emitted_error":{error}"#,
                stats.written, stats.queue_high_water, stats.longest_line).unwrap();
        }
    }
    if pending != Dropped::default() {
        let Dropped { rate, queue, write } = pending;
        write!(
            line,
            r#","dropped":{{"rate":{rate},"queue":{queue},"write":{write}}}"#
        )
        .unwrap();
    }
    line.push_str("}\n");
    // All fields are closed-vocabulary strings, bounded IDs or numbers. One
    // write keeps a complete line atomic on pipes and append-only files.
    debug_assert!(line.len() <= 4096);
    let written = sink.write(line.as_bytes()).is_ok_and(|n| n == line.len());
    if let Some(attempted) = panic_attempt {
        let _ = attempted.send(());
    }
    let mut state = state.lock().unwrap();
    if written {
        state.pending.rate -= pending.rate;
        state.pending.queue -= pending.queue;
        state.pending.write -= pending.write;
        state.stats.written += 1;
        state.stats.longest_line = state.stats.longest_line.max(line.len());
    } else {
        state.note_drop(|drops| drops.write += 1);
    }
}

impl InvokeEvent {
    fn identity(self) -> (Level, &'static str) {
        match self {
            Self::Entered => (Level::Debug, "invoke.entered"),
            Self::Completed { .. } => (Level::Debug, "invoke.exited"),
            Self::QueueFull(_) | Self::NoRoom => (Level::Warn, "invoke.rejected"),
            Self::WatchdogClaimed => (Level::Warn, "execution.timeout_claimed"),
            Self::KillClaimed => (Level::Warn, "execution.killed"),
            Self::TimedOut { .. } | Self::Killed { .. } => (Level::Warn, "invoke.exited"),
        }
    }

    fn append(self, line: &mut String, task: &str, create_seq: u64, request: &str) {
        let (result, reason, next, class) = match self {
            Self::Entered => ("", "", "", ""),
            Self::Completed { class, .. } => {
                let (class, result, reason) = class.fields();
                (result, reason, "", class)
            }
            Self::QueueFull(_) => ("refused", "queue_full", "retry", ""),
            Self::NoRoom => ("refused", "resource_exhausted", "retry", ""),
            Self::WatchdogClaimed => ("expired", "deadline_exceeded", "unknown_outcome", ""),
            Self::TimedOut { .. } => ("expired", "deadline_exceeded", "none", "timed_out"),
            Self::KillClaimed => ("ok", "task_killed", "none", ""),
            Self::Killed { .. } => ("failed", "task_killed", "none", "killed"),
        };
        line.push_str(r#","op":"Invoke""#);
        for (key, value) in [
            ("result", result),
            ("reason", reason),
            ("scope", "task"),
            ("next", next),
        ] {
            if !value.is_empty() {
                write!(line, r#","{key}":"{value}""#).unwrap();
            }
        }
        if let Self::TimedOut { duration_us, .. }
        | Self::Killed { duration_us }
        | Self::Completed { duration_us, .. } = self
        {
            write!(line, r#","dur_us":{duration_us}"#).unwrap();
        }
        let task = serde_json::to_string(task).unwrap();
        let request = serde_json::to_string(request).unwrap();
        write!(
            line,
            r#","task":{task},"create_seq":{create_seq},"req":{request}"#
        )
        .unwrap();
        if !class.is_empty() {
            write!(line, r#","exec_class":"{class}""#).unwrap();
        }
        match self {
            Self::QueueFull(capacity) => write!(line, r#","queue_cap":{capacity}"#).unwrap(),
            Self::WatchdogClaimed => {
                line.push_str(r#","stage":"execution","claimed_by":"watchdog""#)
            }
            Self::TimedOut { claimant, .. } => {
                let claimed_by = match claimant {
                    TimeoutClaimant::Finish => "finish",
                    TimeoutClaimant::Watchdog => "watchdog",
                    TimeoutClaimant::Terminate => "terminate",
                };
                write!(line, r#","claimed_by":"{claimed_by}""#).unwrap();
            }
            Self::NoRoom
            | Self::Entered
            | Self::Completed { .. }
            | Self::KillClaimed
            | Self::Killed { .. } => {}
        }
    }
}

impl CompletedInvoke {
    fn fields(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Ok => ("completed", "ok", ""),
            Self::Exception => ("exception", "failed", ""),
            Self::InvalidJson => ("exception", "failed", "invalid_json"),
            Self::SyntaxError => ("syntax_error", "failed", ""),
            Self::Limit => ("limit", "failed", ""),
            Self::OutOfMemory => ("limit", "failed", "out_of_memory"),
        }
    }
}
