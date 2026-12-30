use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::rc::Rc;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use crate::deadline::{DeadlineRegistry, DeadlineToken, ExecutionOutcome, ExecutionStartGate};
use crate::diag_log::{CompletedInvoke, Emitter, IsolateEvent};
use crate::json::{NotJson, Unsent};
use crate::module;
use crate::reason;
use crate::{DestroyAck, DestroyCause, DestroyExecutionKind, EngineError, TaskKey};

/// What a `TryCatch` caught of the task's. A terminated execution threw nothing of its own.
macro_rules! caught {
    ($try_catch:ident) => {
        if $try_catch.has_terminated() {
            None
        } else {
            $try_catch
                .exception()
                .map(|value| (value, $try_catch.message()))
        }
    };
}

static V8_INITIALIZED: OnceLock<()> = OnceLock::new();

const MAX_CONSOLE_RECORDS: usize = 64;
const MAX_CONSOLE_BYTES: usize = 8 * 1024;
pub(crate) const MAX_CONSOLE_RECORD_BYTES: usize = 1024;
const MAX_CONSOLE_ARGUMENTS: usize = 32;
/// What one task may log, over time: a sustained rate, and what may go at once
/// after a quiet while. A record beyond it is dropped like one beyond a call's
/// own bounds: its number is missing from the Pod's log, and the log reports
/// the gap.
const LOG_LINES_PER_SEC: f64 = 250.0;
const LOG_LINES_BURST: f64 = 128.0;
const LOG_BYTES_PER_SEC: f64 = 64.0 * 1024.0;
const LOG_BYTES_BURST: f64 = 32.0 * 1024.0;

/// A task's unspent allowance of console records.
#[derive(Clone, Copy)]
struct LogAllowance {
    lines: f64,
    bytes: f64,
    at: Instant,
}

impl LogAllowance {
    fn full(now: Instant) -> Self {
        Self {
            lines: LOG_LINES_BURST,
            bytes: LOG_BYTES_BURST,
            at: now,
        }
    }

    fn refilled(mut self, now: Instant) -> Self {
        let seconds = now.saturating_duration_since(self.at).as_secs_f64();
        self.lines = (self.lines + seconds * LOG_LINES_PER_SEC).min(LOG_LINES_BURST);
        self.bytes = (self.bytes + seconds * LOG_BYTES_PER_SEC).min(LOG_BYTES_BURST);
        self.at = now;
        self
    }
}

struct ConsoleLog {
    level: &'static str,
    /// The record's number in its task: one sequence across stdout and
    /// stderr, counting every console record, kept or not.
    seq: u64,
    message: String,
}

struct CallState {
    deadline: Instant,
    logs: VecDeque<ConsoleLog>,
    bytes: usize,
    /// The number of the task's last console record so far.
    seq: u64,
    allowance: LogAllowance,
}

impl CallState {
    /// Whether a record written now may still be kept by this call.
    fn admits(&mut self) -> bool {
        if Instant::now() >= self.deadline
            || self.logs.len() >= MAX_CONSOLE_RECORDS
            || self.bytes >= MAX_CONSOLE_BYTES
            || self.allowance.lines < 1.0
            || self.allowance.bytes <= 0.0
        {
            return false;
        }
        self.allowance.lines -= 1.0;
        true
    }

    /// Keeps a record admitted and formatted, if the call still can. Its cost
    /// is what the container runtime will see: its bytes, and a line for each
    /// line break in it beyond the one `admits` took. A record of many lines
    /// leaves the allowance negative, and the next ones wait until time has
    /// paid it back.
    fn keep(&mut self, message: &str) -> bool {
        if Instant::now() >= self.deadline
            || self.bytes.saturating_add(message.len()) > MAX_CONSOLE_BYTES
        {
            return false;
        }
        self.bytes += message.len();
        self.allowance.bytes -= message.len() as f64;
        self.allowance.lines -= message.bytes().filter(|byte| *byte == b'\n').count() as f64;
        true
    }
}

/// What a task keeps between its calls.
struct TaskLog {
    /// The number of its last console record.
    seq: u64,
    allowance: LogAllowance,
}

pub(crate) struct PreparedInvoke {
    token: DeadlineToken,
    entry_time: Instant,
    invoke_sequence: u64,
}

pub(crate) enum GatedInvokeEntry {
    Entered(PreparedInvoke),
    Rejected { token: DeadlineToken, killed: bool },
}

pub(crate) struct InitializationSlot {
    slot: IsolateSlot,
}

pub(crate) struct EnteredInitialization {
    slot: IsolateSlot,
    module: PreparedModule,
    token: DeadlineToken,
}

pub(crate) struct RejectedInitialization {
    slot: IsolateSlot,
    token: Option<DeadlineToken>,
    killed: bool,
    error: EngineError,
}

pub(crate) enum GatedInitializationEntry {
    Entered(EnteredInitialization),
    Rejected(RejectedInitialization),
}

thread_local! {
    static CURRENT_CALL: RefCell<Option<CallState>> = const { RefCell::new(None) };
}

/// What keeps this V8 (15.8) as V8 15.2 was for modules. A newer V8 is taken for
/// its fixes in a patch release, and a patch release adds no JavaScript feature:
/// those that V8 turned on in between stay off until the next minor release. The
/// stack pool flag keeps the finished WebAssembly stacks that an
/// isolate holds on to at the 4 MB they were limited to; V8's default is now 500.
/// The last flag leaves async frames out of an error's stack: V8 finds them by
/// following pending promises without looking for a stop, and a task can join
/// those into a ring.
const V8_FLAGS: [&str; 6] = [
    "--no-js-iterator-join",
    "--no-js-iterator-includes",
    "--no-js-joint-iteration",
    "--no-js-pr-3883",
    "--wasm-stack-pool-capacity-mb=4",
    "--no-async-stack-traces",
];

/// Initializes V8 once for this process.
///
/// The host must call this before it creates worker threads. V8's platform may
/// create internal threads and some targets require new threads to inherit the
/// V8 initialization state.
pub fn initialize_v8() {
    V8_INITIALIZED.get_or_init(|| {
        // V8 takes the flags it knows out of the arguments, after a program name.
        let arguments = ["runv8-host"].iter().chain(&V8_FLAGS);
        let left =
            v8::V8::set_flags_from_command_line(arguments.map(ToString::to_string).collect());
        assert_eq!(left, ["runv8-host"], "V8 does not know a flag");
        // A V8 that no longer has the function `report_nothing` stands in for does not link.
        std::hint::black_box(report_from_microtask as *const ());
        v8::V8::initialize_platform(v8::new_default_platform(0, false).make_shared());
        v8::V8::initialize();
    });
}

pub struct Worker {
    id: u16,
    owner_thread: ThreadId,
    tasks: HashMap<TaskKey, IsolateSlot>,
    prepared: HashMap<TaskKey, PreparedModule>,
    /// CPU time each task's completed Initialize and Invokes used on this
    /// worker's thread.
    cpu_ns: HashMap<TaskKey, u64>,
    terminal_acks: VecDeque<DestroyAck>,
    pending_logs: VecDeque<ConsoleLog>,
    /// What each task that logged keeps between calls: the number of its last
    /// console record, which its DestroyAck carries, and what it may still log.
    task_logs: HashMap<TaskKey, TaskLog>,
    diagnostics: Option<Arc<Emitter>>,
    usage: Option<UsageBoard>,
    // OwnedIsolate is currently !Send; this marker keeps Worker !Send even if
    // rusty_v8 changes that implementation detail in a future release.
    _thread_bound: PhantomData<Rc<()>>,
}

impl Worker {
    pub fn new(id: u16) -> Self {
        initialize_v8();
        Self {
            id,
            owner_thread: thread::current().id(),
            tasks: HashMap::new(),
            prepared: HashMap::new(),
            cpu_ns: HashMap::new(),
            terminal_acks: VecDeque::new(),
            pending_logs: VecDeque::new(),
            task_logs: HashMap::new(),
            diagnostics: None,
            usage: None,
            _thread_bound: PhantomData,
        }
    }

    pub(super) fn set_diagnostics(&mut self, diagnostics: Option<Emitter>) {
        self.diagnostics = diagnostics.map(Arc::new);
    }

    pub(super) fn set_usage_board(&mut self, board: UsageBoard) {
        self.usage = Some(board);
    }

    /// Stores source for later initialization without creating a V8 isolate.
    pub fn prepare(
        &mut self,
        key: TaskKey,
        code_utf8: String,
        heap_bytes: u64,
        env: Option<HashMap<String, String>>,
    ) -> Result<(), EngineError> {
        self.check_thread()?;
        if heap_bytes == 0 {
            return Err(EngineError::InvalidHeapSize);
        }
        if code_utf8.len() > crate::wire::MAX_CODE_BYTES {
            return Err(EngineError::TooLarge);
        }
        if self.tasks.contains_key(&key) || self.prepared.contains_key(&key) {
            return Err(EngineError::DuplicateTask);
        }
        self.prepared.insert(
            key,
            PreparedModule {
                code_utf8,
                heap_bytes,
                env,
            },
        );
        Ok(())
    }

    /// Allocates the owner-thread isolate before the short creator-entry
    /// transaction. The prepared source remains stored on this Worker until
    /// the exact lifecycle and entry checks both succeed.
    pub(crate) fn allocate_prepared_initialization(
        &mut self,
        key: &TaskKey,
        caller_deadline: Instant,
    ) -> Result<InitializationSlot, EngineError> {
        self.check_thread()?;
        if self.tasks.contains_key(key) {
            return Err(EngineError::TaskAlreadyInitialized);
        }
        let prepared = self.prepared.get(key).ok_or(EngineError::UnknownTask)?;
        if prepared.code_utf8.len() > crate::wire::MAX_CODE_BYTES {
            return Err(EngineError::TooLarge);
        }
        if Instant::now() >= caller_deadline {
            return Err(EngineError::DeadlineExceeded);
        }
        let heap_bytes = prepared.heap_bytes;
        self.allocate_isolate(heap_bytes)
            .map(|slot| InitializationSlot { slot })
    }

    /// Arms the creator deadline, publishes its token, and crosses the real
    /// entry gate while the host holds the lifecycle lock. It consumes the
    /// prepared source only after successful entry. The returned isolate and
    /// source are executed or dropped only after the host releases locks.
    pub(crate) fn enter_prepared_initialization(
        &mut self,
        key: &TaskKey,
        caller_deadline: Instant,
        gate: &ExecutionStartGate,
        pending: InitializationSlot,
    ) -> GatedInitializationEntry {
        if let Err(error) = self.check_thread() {
            return GatedInitializationEntry::Rejected(RejectedInitialization {
                slot: pending.slot,
                token: None,
                killed: false,
                error,
            });
        }
        if gate.is_cancelled() && !gate.is_kill_pending() {
            return GatedInitializationEntry::Rejected(RejectedInitialization {
                slot: pending.slot,
                token: None,
                killed: false,
                error: EngineError::DeadlineExceeded,
            });
        }
        if Instant::now() >= caller_deadline {
            return GatedInitializationEntry::Rejected(RejectedInitialization {
                slot: pending.slot,
                token: None,
                killed: gate.is_kill_pending(),
                error: if gate.is_kill_pending() {
                    EngineError::TaskKilled
                } else {
                    EngineError::DeadlineExceeded
                },
            });
        }
        let handle = match pending.slot.isolate_handle() {
            Ok(handle) => handle,
            Err(error) => {
                return GatedInitializationEntry::Rejected(RejectedInitialization {
                    slot: pending.slot,
                    token: None,
                    killed: false,
                    error,
                });
            }
        };
        let entry_time = Instant::now();
        let deadline = operation_deadline(entry_time, caller_deadline);
        if entry_time >= deadline {
            return GatedInitializationEntry::Rejected(RejectedInitialization {
                slot: pending.slot,
                token: None,
                killed: false,
                error: EngineError::DeadlineExceeded,
            });
        }
        let token = DeadlineRegistry::global().arm_for_gated_entry(key.clone(), handle, deadline);
        let published = gate.publish(token.clone());
        if !published || !gate.begin_entry() {
            let killed = gate.is_kill_pending();
            return GatedInitializationEntry::Rejected(RejectedInitialization {
                slot: pending.slot,
                token: Some(token),
                killed,
                error: if killed {
                    EngineError::TaskKilled
                } else {
                    EngineError::DeadlineExceeded
                },
            });
        }
        let module = self
            .prepared
            .remove(key)
            .expect("prepared source remains owned until creator entry");
        GatedInitializationEntry::Entered(EnteredInitialization {
            slot: pending.slot,
            module,
            token,
        })
    }

    /// Runs top-level module JavaScript only after the host's lifecycle lock
    /// and the gate transaction have completed.
    pub(crate) fn initialize_after_entry(
        &mut self,
        key: &TaskKey,
        entered: EnteredInitialization,
    ) -> Result<(), EngineError> {
        self.check_thread()?;
        let EnteredInitialization {
            mut slot,
            module,
            token,
        } = entered;
        // Read here, outside the host's lifecycle hold, so the clock read is
        // not paid under that lock.
        let entry_cpu_ns = thread_cpu_ns();
        module::reset_dynamic_import_marker();
        self.begin_call_state(key, token.deadline());
        let mut failure = None;
        let result = slot.create_empty_context().and_then(|_| {
            slot.initialize_module(
                module.code_utf8.as_bytes(),
                &module.env,
                &token,
                &mut failure,
            )
        });
        let completion_observed_at = Instant::now();
        let cpu_used_ns = cpu_since(entry_cpu_ns);
        let outcome = DeadlineRegistry::global().finish(&token, completion_observed_at);
        match outcome {
            ExecutionOutcome::Completed => match result {
                Ok(()) => {
                    self.tasks.insert(key.clone(), slot);
                    self.add_cpu_time(key, cpu_used_ns);
                    self.collect_call_logs(key);
                    Ok(())
                }
                Err(error) => {
                    drop(slot);
                    if let Some(line) = failure {
                        record_failure(line);
                    }
                    self.collect_call_logs(key);
                    self.record_terminal_ack(
                        key,
                        DestroyCause::InitializeFailure,
                        DestroyExecutionKind::Initialize,
                        0,
                    );
                    Err(error)
                }
            },
            ExecutionOutcome::TimedOut | ExecutionOutcome::Killed => {
                drop(slot);
                let cause = if outcome == ExecutionOutcome::TimedOut {
                    DestroyCause::Timeout
                } else {
                    DestroyCause::Kill
                };
                self.collect_call_logs(key);
                self.record_terminal_ack(key, cause, DestroyExecutionKind::Initialize, 0);
                Err(if cause == DestroyCause::Timeout {
                    EngineError::DeadlineExceeded
                } else {
                    EngineError::TaskKilled
                })
            }
            ExecutionOutcome::Cancelled => {
                drop(slot);
                self.collect_call_logs(key);
                Err(EngineError::DeadlineExceeded)
            }
            ExecutionOutcome::AlreadyFinished => {
                drop(slot);
                self.collect_call_logs(key);
                self.record_terminal_ack(
                    key,
                    DestroyCause::Kill,
                    DestroyExecutionKind::Initialize,
                    0,
                );
                Err(EngineError::TaskKilled)
            }
        }
    }

    /// Resolves an unentered initialization after the host releases its
    /// lifecycle lock. KILL removes the prepared source and records a receipt
    /// of kind None (the entry gate was never crossed); a deadline rejection
    /// leaves the source retryable.
    pub(crate) fn reject_prepared_initialization(
        &mut self,
        key: &TaskKey,
        rejected: RejectedInitialization,
    ) -> Result<(), EngineError> {
        self.check_thread()?;
        if let Some(token) = rejected.token {
            if rejected.killed {
                let _ = DeadlineRegistry::global().terminate(&token);
            }
            let outcome = DeadlineRegistry::global().finish(&token, Instant::now());
            if outcome == ExecutionOutcome::Killed {
                self.prepared.remove(key);
                drop(rejected.slot);
                self.record_terminal_ack(key, DestroyCause::Kill, DestroyExecutionKind::None, 0);
                return Err(EngineError::TaskKilled);
            }
        } else if rejected.killed {
            self.prepared.remove(key);
            drop(rejected.slot);
            self.record_terminal_ack(key, DestroyCause::Kill, DestroyExecutionKind::None, 0);
            return Err(EngineError::TaskKilled);
        }
        drop(rejected.slot);
        Err(rejected.error)
    }

    fn allocate_isolate(&self, heap_bytes: u64) -> Result<IsolateSlot, EngineError> {
        IsolateSlot::allocate(self.id, heap_bytes, self.diagnostics.clone())
    }

    /// Arms and publishes a gated invoke, then crosses the actual-entry gate.
    /// The host calls this while holding lifecycle and scheduler locks so the
    /// caller deadline, KILL state, queue ticket, token publication, and V8
    /// entry decision form one transaction. It does not run JavaScript.
    pub(crate) fn prepare_gated_invoke_entry(
        &mut self,
        key: &TaskKey,
        caller_deadline: Instant,
        invoke_sequence: u64,
        gate: &ExecutionStartGate,
    ) -> Result<GatedInvokeEntry, EngineError> {
        self.check_thread()?;
        // Cancelled before entry: its answer is already given, and a kill
        // that came later is carried out by the task's reserved destruction.
        if gate.is_cancelled() {
            return Err(EngineError::QueueDeadlineExceeded);
        }
        if invoke_sequence == 0 {
            return Err(EngineError::InvalidInvokeSequence);
        }
        if Instant::now() >= caller_deadline {
            return Err(EngineError::QueueDeadlineExceeded);
        }
        let handle = self
            .tasks
            .get(key)
            .ok_or(EngineError::UnknownTask)?
            .isolate_handle()?;
        // A call starts only with its whole time left before its caller's
        // deadline: cut short by it, the call would end the task, and the
        // calls waiting behind it, because this one had waited.
        let entry_time = Instant::now();
        let deadline = entry_time + OPERATION_LIMIT;
        if deadline > caller_deadline {
            return Err(EngineError::QueueDeadlineExceeded);
        }
        let registry = DeadlineRegistry::global();
        let token = registry.arm_for_gated_entry(key.clone(), handle, deadline);
        let published = gate.publish(token.clone());
        if published && gate.begin_entry() {
            return Ok(GatedInvokeEntry::Entered(PreparedInvoke {
                token,
                entry_time,
                invoke_sequence,
            }));
        }
        Ok(GatedInvokeEntry::Rejected {
            token,
            killed: gate.is_kill_pending(),
        })
    }

    /// Completes cleanup for a gated entry rejected while the host's
    /// lifecycle/scheduler transaction was locked. This must run only after
    /// those locks have been released because KILL can destroy the isolate.
    pub(crate) fn finish_rejected_gated_entry(
        &mut self,
        key: &TaskKey,
        token: DeadlineToken,
        killed: bool,
    ) -> Result<Vec<u8>, EngineError> {
        self.check_thread()?;
        let registry = DeadlineRegistry::global();
        if killed {
            let _ = registry.terminate(&token);
        }
        let outcome = registry.finish(&token, Instant::now());
        match outcome {
            ExecutionOutcome::Killed => {
                self.destroy(key)?;
                self.record_terminal_ack(key, DestroyCause::Kill, DestroyExecutionKind::Idle, 0);
                Err(EngineError::TaskKilled)
            }
            ExecutionOutcome::Cancelled
            | ExecutionOutcome::TimedOut
            | ExecutionOutcome::Completed
            | ExecutionOutcome::AlreadyFinished => Err(EngineError::QueueDeadlineExceeded),
        }
    }

    pub(crate) fn invoke_after_entry(
        &mut self,
        key: &TaskKey,
        input: &[u8],
        prepared: PreparedInvoke,
    ) -> Result<Vec<u8>, EngineError> {
        self.check_thread()?;
        let PreparedInvoke {
            token,
            entry_time,
            invoke_sequence,
        } = prepared;
        // Read here, outside the host's lifecycle hold, so the clock read is
        // not paid under that lock.
        let entry_cpu_ns = thread_cpu_ns();
        let registry = DeadlineRegistry::global();
        module::reset_dynamic_import_marker();
        self.begin_call_state(key, token.deadline());
        let mut exception_class = CompletedInvoke::Exception;
        let result = self.tasks.get_mut(key).expect("task checked above").invoke(
            input,
            &token,
            &mut exception_class,
        );
        let completion_observed_at = Instant::now();
        let cpu_used_ns = cpu_since(entry_cpu_ns);
        let outcome = registry.finish(&token, completion_observed_at);
        let class = match &result {
            Ok(_) => CompletedInvoke::Ok,
            Err(EngineError::InvalidJson) => CompletedInvoke::InvalidJson,
            Err(EngineError::TooLarge) => CompletedInvoke::Limit,
            Err(EngineError::OutOfMemory) => CompletedInvoke::OutOfMemory,
            Err(_) => exception_class,
        };
        token.record_invoke_exit(
            outcome,
            class,
            completion_observed_at.saturating_duration_since(entry_time),
        );
        self.collect_call_logs(key);
        match outcome {
            ExecutionOutcome::Completed => {
                self.add_cpu_time(key, cpu_used_ns);
                result
            }
            ExecutionOutcome::TimedOut | ExecutionOutcome::Killed => {
                let cause = if outcome == ExecutionOutcome::TimedOut {
                    DestroyCause::Timeout
                } else {
                    DestroyCause::Kill
                };
                self.destroy(key)?;
                self.record_terminal_ack(key, cause, DestroyExecutionKind::Invoke, invoke_sequence);
                if cause == DestroyCause::Timeout {
                    Err(EngineError::DeadlineExceeded)
                } else {
                    Err(EngineError::TaskKilled)
                }
            }
            ExecutionOutcome::Cancelled => Err(EngineError::QueueDeadlineExceeded),
            ExecutionOutcome::AlreadyFinished => {
                self.destroy(key)?;
                self.record_terminal_ack(
                    key,
                    DestroyCause::Kill,
                    DestroyExecutionKind::Invoke,
                    invoke_sequence,
                );
                Err(EngineError::TaskKilled)
            }
        }
    }

    pub fn stats(&mut self, key: &TaskKey) -> Result<WorkerStats, EngineError> {
        self.check_thread()?;
        let slot = self.tasks.get_mut(key).ok_or(EngineError::UnknownTask)?;
        let (heap_used_bytes, heap_limit_bytes, external_bytes) = slot.statistics()?;
        let cpu_ns = self
            .cpu_ns
            .get(key)
            .copied()
            .ok_or(EngineError::StatsUnavailable)?;
        Ok(WorkerStats {
            heap_used_bytes,
            heap_limit_bytes,
            external_bytes,
            cpu_ns,
        })
    }

    /// Adds the CPU time the worker thread used in one completed Initialize
    /// or Invoke to the task's total; a call whose time could not be read adds
    /// nothing.
    fn add_cpu_time(&mut self, key: &TaskKey, cpu_ns: Option<u64>) {
        let total = self.cpu_ns.entry(key.clone()).or_default();
        if let Some(cpu_ns) = cpu_ns {
            *total = total.saturating_add(cpu_ns);
        }
        // Stats reads this snapshot instead of asking the worker, so it
        // answers while the worker runs another task's call.
        if let (Some(board), Ok(stats)) = (self.usage.clone(), self.stats(key)) {
            board.publish(key, stats);
        }
    }

    /// Takes the records of the calls run since the last take: stream,
    /// number and text.
    #[doc(hidden)]
    pub fn take_console_logs(&mut self) -> Result<Vec<(&'static str, u64, String)>, EngineError> {
        self.check_thread()?;
        Ok(self
            .pending_logs
            .drain(..)
            .map(|log| (log.level, log.seq, log.message))
            .collect())
    }

    pub fn take_destroy_acks(&mut self) -> Result<Vec<DestroyAck>, EngineError> {
        self.check_thread()?;
        Ok(self.terminal_acks.drain(..).collect())
    }

    /// Destroys a task with nothing running: its isolate (kind Idle), or the
    /// source of a task that never crossed Initialize's entry gate (kind
    /// None). The receipt is made apart, by `idle_receipt`, so the host can
    /// choose its cause where the receipt is published.
    pub(crate) fn destroy_idle(
        &mut self,
        key: &TaskKey,
    ) -> Result<DestroyExecutionKind, EngineError> {
        self.check_thread()?;
        if self.tasks.contains_key(key) {
            self.destroy(key)?;
            Ok(DestroyExecutionKind::Idle)
        } else if self.prepared.remove(key).is_some() {
            Ok(DestroyExecutionKind::None)
        } else {
            Err(EngineError::UnknownTask)
        }
    }

    /// The receipt of a destruction by `destroy_idle`; the task's console
    /// records end here.
    pub(crate) fn idle_receipt(
        &mut self,
        key: &TaskKey,
        cause: DestroyCause,
        execution_kind: DestroyExecutionKind,
    ) -> DestroyAck {
        DestroyAck {
            key: key.clone(),
            worker_id: self.id,
            cause,
            execution_kind,
            invoke_sequence: 0,
            log_seq: self.task_logs.remove(key).map_or(0, |log| log.seq),
        }
    }

    fn record_terminal_ack(
        &mut self,
        key: &TaskKey,
        cause: DestroyCause,
        execution_kind: DestroyExecutionKind,
        invoke_sequence: u64,
    ) {
        // The task's records end here: the acknowledgment carries the
        // number of its last one.
        let log_seq = self.task_logs.remove(key).map_or(0, |log| log.seq);
        self.terminal_acks.push_back(DestroyAck {
            key: key.clone(),
            worker_id: self.id,
            cause,
            execution_kind,
            invoke_sequence,
            log_seq,
        });
    }

    /// Starts a call of key's: its console records are numbered after the
    /// task's last one.
    fn begin_call_state(&self, key: &TaskKey, deadline: Instant) {
        let now = Instant::now();
        let (seq, allowance) = self.task_logs.get(key).map_or_else(
            || (0, LogAllowance::full(now)),
            |log| (log.seq, log.allowance.refilled(now)),
        );
        CURRENT_CALL.with(|current| {
            *current.borrow_mut() = Some(CallState {
                deadline,
                logs: VecDeque::with_capacity(MAX_CONSOLE_RECORDS),
                bytes: 0,
                seq,
                allowance,
            });
        });
    }

    fn collect_call_logs(&mut self, key: &TaskKey) {
        if let Some(state) = CURRENT_CALL.with(|current| current.borrow_mut().take()) {
            if state.seq != 0 {
                self.task_logs.insert(
                    key.clone(),
                    TaskLog {
                        seq: state.seq,
                        allowance: state.allowance,
                    },
                );
            }
            self.pending_logs.extend(state.logs);
            // A record not kept keeps its number: the gap shows in the log.
            while self.pending_logs.len() > MAX_CONSOLE_RECORDS {
                self.pending_logs.pop_front();
            }
        }
    }

    pub fn destroy(&mut self, key: &TaskKey) -> Result<u16, EngineError> {
        self.check_thread()?;
        let slot = self.tasks.remove(key).ok_or(EngineError::UnknownTask)?;
        self.cpu_ns.remove(key);
        if let Some(board) = &self.usage {
            board.remove(key);
        }
        self.prepared.remove(key);
        let worker_id = slot.worker_id;
        drop(slot);
        Ok(worker_id)
    }

    fn check_thread(&self) -> Result<(), EngineError> {
        if thread::current().id() == self.owner_thread {
            Ok(())
        } else {
            Err(EngineError::WrongThread)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerStats {
    pub heap_used_bytes: u64,
    pub heap_limit_bytes: u64,
    pub external_bytes: u64,
    pub cpu_ns: u64,
}

/// Each task's usage as of its last completed Initialize or Invoke, shared by
/// the workers (which publish it) and the Host's control connection (which
/// answers Stats from it).
#[derive(Clone, Default)]
pub(crate) struct UsageBoard(Arc<Mutex<HashMap<TaskKey, WorkerStats>>>);

impl UsageBoard {
    fn publish(&self, key: &TaskKey, stats: WorkerStats) {
        let mut entries = self.entries();
        match entries.get_mut(key) {
            Some(published) => *published = stats,
            None => {
                entries.insert(key.clone(), stats);
            }
        }
    }

    pub(crate) fn get(&self, key: &TaskKey) -> Option<WorkerStats> {
        self.entries().get(key).copied()
    }

    fn remove(&self, key: &TaskKey) {
        self.entries().remove(key);
    }

    fn entries(&self) -> MutexGuard<'_, HashMap<TaskKey, WorkerStats>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// CPU time the calling thread has used so far, in nanoseconds; None if the
/// clock cannot be read.
fn thread_cpu_ns() -> Option<u64> {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `now` is a valid timespec that the call fills in.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut now) };
    if status != 0 {
        return None;
    }
    u64::try_from(now.tv_sec)
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(u64::try_from(now.tv_nsec).ok()?)
}

/// CPU time the calling thread has used since `start`, when both readings
/// succeeded. A reading that failed is no time at all, never a reading of 0:
/// the thread's total would be taken as the call's.
fn cpu_since(start: Option<u64>) -> Option<u64> {
    thread_cpu_ns()?.checked_sub(start?)
}

struct PreparedModule {
    // Kept on the worker that owns the key; never copied into diagnostics.
    code_utf8: String,
    heap_bytes: u64,
    env: Option<HashMap<String, String>>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        assert_eq!(
            thread::current().id(),
            self.owner_thread,
            "Worker must be dropped on its generation thread"
        );
        // HashMap drops every IsolateSlot. Each slot enters only its own
        // isolate and lets OwnedIsolate::drop perform the matching exit.
    }
}

fn accepts_environment(
    scope: &mut v8::PinScope<'_, '_>,
    handle: v8::Local<v8::Function>,
) -> Result<bool, EngineError> {
    // Only a function with a script passes: a bound one, for one, has none. Asking for its line
    // instead would make V8 build the table of the script's line ends.
    if handle.is_proxy() || handle.script_id() == 0 {
        return Ok(false);
    }
    let length = v8::String::new(scope, "length").ok_or(EngineError::JsException)?;
    let descriptor = handle
        .get_own_property_descriptor(scope, length.into())
        .ok_or(EngineError::JsException)?;
    let Ok(descriptor) = v8::Local::<v8::Object>::try_from(descriptor) else {
        return Ok(false);
    };
    let value = v8::String::new(scope, "value").ok_or(EngineError::JsException)?;
    if descriptor.has_own_property(scope, value.into()) != Some(true) {
        return Ok(false);
    }
    let value = descriptor
        .get(scope, value.into())
        .ok_or(EngineError::JsException)?;
    Ok(value.is_number()
        && value
            .number_value(scope)
            .is_some_and(|number| number >= 2.0))
}

struct SlotGlobals {
    context: v8::Global<v8::Context>,
    reflect_own_keys: v8::Global<v8::Function>,
    syntax_error_prototype: Option<v8::Global<v8::Value>>,
    _module: Option<v8::Global<v8::Module>>,
    handle: Option<v8::Global<v8::Function>>,
    env: Option<v8::Global<v8::Object>>,
}

struct IsolateSlot {
    worker_id: u16,
    isolate: Option<v8::OwnedIsolate>,
    // All task-owned V8 Global handles live together and are released while
    // this slot's isolate is entered, before OwnedIsolate is dropped.
    globals: Option<SlotGlobals>,
    // V8 borrows the emitter pointer until the isolate is disposed.
    diagnostics: Option<Arc<Emitter>>,
    /// Zero until writing a failure line has raised the heap limit, then the limit the isolate
    /// started with: what `reason` lowers it to.
    first_heap_limit: Cell<usize>,
}

impl IsolateSlot {
    fn allocate(
        worker_id: u16,
        heap_bytes: u64,
        diagnostics: Option<Arc<Emitter>>,
    ) -> Result<Self, EngineError> {
        let heap_bytes = usize::try_from(heap_bytes).map_err(|_| EngineError::InvalidHeapSize)?;
        if heap_bytes == 0 {
            return Err(EngineError::InvalidHeapSize);
        }
        let params = v8::Isolate::create_params().heap_limits(0, heap_bytes);
        let mut isolate = v8::Isolate::new(params);
        keep_code_off_huge_pages(&isolate);
        // With no listener, V8 writes what it reports to standard output.
        isolate.add_message_listener(ignore_message);
        if let Some(diagnostics) = &diagnostics {
            isolate.add_near_heap_limit_callback(
                heap_limit_reached,
                Arc::as_ptr(diagnostics).cast_mut().cast(),
            );
        }
        // Keep the creator-side ownership exit rule: retained isolates are unentered.
        unsafe {
            isolate.exit();
        }
        if let Some(diagnostics) = &diagnostics {
            diagnostics.isolate(IsolateEvent::Created);
        }
        Ok(Self {
            worker_id,
            isolate: Some(isolate),
            globals: None,
            diagnostics,
            first_heap_limit: Cell::new(0),
        })
    }

    fn isolate_handle(&self) -> Result<v8::IsolateHandle, EngineError> {
        self.isolate
            .as_ref()
            .map(|isolate| isolate.thread_safe_handle())
            .ok_or(EngineError::UnknownTask)
    }

    fn statistics(&mut self) -> Result<(u64, u64, u64), EngineError> {
        let isolate = self.isolate.as_mut().ok_or(EngineError::UnknownTask)?;
        let mut entered = Entered::new(&mut **isolate);
        let statistics = entered.isolate().get_heap_statistics();
        let heap_used_bytes = u64::try_from(statistics.used_heap_size())
            .map_err(|_| EngineError::StatsUnavailable)?;
        let heap_limit_bytes = u64::try_from(statistics.heap_size_limit())
            .map_err(|_| EngineError::StatsUnavailable)?;
        let external_bytes = u64::try_from(statistics.external_memory())
            .map_err(|_| EngineError::StatsUnavailable)?;
        Ok((heap_used_bytes, heap_limit_bytes, external_bytes))
    }

    fn create_empty_context(&mut self) -> Result<(), EngineError> {
        let isolate = self.isolate.as_mut().ok_or(EngineError::UnknownTask)?;
        let mut entered = Entered::new(&mut **isolate);
        entered
            .isolate()
            .set_microtasks_policy(v8::MicrotasksPolicy::Explicit);
        entered
            .isolate()
            .set_host_import_module_dynamically_callback(module::reject_dynamic_import);
        v8::scope!(let scope, entered.isolate());
        let context = v8::Context::new(scope, Default::default());
        let context = v8::Global::new(scope, context);
        v8::scope_with_context!(let context_scope, scope, &context);
        let global = context_scope.get_current_context().global(context_scope);

        // V8 otherwise connects a Promise to one it is resolved with by itself, calling nothing,
        // so two fulfilled with each other keep the queue going where no stop is seen. Writing
        // `constructor` of Promise.prototype, with the value it has, has V8 call `then` from now
        // on, where a stop is seen. Writing the same value leaves the property and its attributes
        // unchanged.
        let prototype = v8::PromiseResolver::new(context_scope)
            .and_then(|resolver| {
                resolver
                    .get_promise(context_scope)
                    .get_prototype(context_scope)
            })
            .and_then(|prototype| v8::Local::<v8::Object>::try_from(prototype).ok())
            .ok_or(EngineError::JsException)?;
        let constructor_name =
            v8::String::new(context_scope, "constructor").ok_or(EngineError::JsException)?;
        let constructor = prototype
            .get(context_scope, constructor_name.into())
            .ok_or(EngineError::JsException)?;
        if prototype.set(context_scope, constructor_name.into(), constructor) != Some(true) {
            return Err(EngineError::JsException);
        }

        let reflect_name =
            v8::String::new(context_scope, "Reflect").ok_or(EngineError::JsException)?;
        let reflect_value = global
            .get(context_scope, reflect_name.into())
            .ok_or(EngineError::JsException)?;
        let reflect = reflect_value
            .to_object(context_scope)
            .ok_or(EngineError::JsException)?;
        let own_keys_name =
            v8::String::new(context_scope, "ownKeys").ok_or(EngineError::JsException)?;
        let own_keys_value = reflect
            .get(context_scope, own_keys_name.into())
            .ok_or(EngineError::JsException)?;
        let own_keys = v8::Local::<v8::Function>::try_from(own_keys_value)
            .map_err(|_| EngineError::JsException)?;

        // Pin the intrinsic before any task code can replace the global.
        let syntax_error_prototype = self.diagnostics.as_ref().and_then(|_| {
            let name = v8::String::new(context_scope, "SyntaxError")?;
            let constructor = global.get(context_scope, name.into())?;
            let constructor = v8::Local::<v8::Function>::try_from(constructor).ok()?;
            let name = v8::String::new(context_scope, "prototype")?;
            let prototype = constructor.get(context_scope, name.into())?;
            Some(v8::Global::new(context_scope, prototype))
        });

        let console = v8::Object::new(context_scope);
        let log_name = v8::String::new(context_scope, "log").ok_or(EngineError::JsException)?;
        let log = v8::Function::new(context_scope, console_log_callback)
            .ok_or(EngineError::JsException)?;
        let error_name = v8::String::new(context_scope, "error").ok_or(EngineError::JsException)?;
        let error = v8::Function::new(context_scope, console_error_callback)
            .ok_or(EngineError::JsException)?;
        if !console
            .set(context_scope, log_name.into(), log.into())
            .unwrap_or(false)
            || !console
                .set(context_scope, error_name.into(), error.into())
                .unwrap_or(false)
        {
            return Err(EngineError::JsException);
        }
        let console_name =
            v8::String::new(context_scope, "console").ok_or(EngineError::JsException)?;
        if !global
            .set(context_scope, console_name.into(), console.into())
            .unwrap_or(false)
        {
            return Err(EngineError::JsException);
        }

        self.globals = Some(SlotGlobals {
            context,
            reflect_own_keys: v8::Global::new(context_scope, own_keys),
            syntax_error_prototype,
            _module: None,
            handle: None,
            env: None,
        });
        Ok(())
    }

    fn initialize_module(
        &mut self,
        module_bytes: &[u8],
        env: &Option<HashMap<String, String>>,
        run_token: &DeadlineToken,
        failure: &mut Option<String>,
    ) -> Result<(), EngineError> {
        let deadline = run_token.deadline();
        check_operation_deadline(deadline)?;
        let isolate = self.isolate.as_mut().ok_or(EngineError::UnknownTask)?;
        let globals = self.globals.as_mut().ok_or(EngineError::UnknownTask)?;
        let mut run = TaskRun::new(&mut **isolate);
        let room = reason::Room {
            first_heap_limit: &self.first_heap_limit,
            diagnostics: self.diagnostics.as_deref(),
        };
        v8::scope_with_context!(let context_scope, run.isolate(), &globals.context);
        // As in a call, nothing that only the load held is kept while what it queued runs.
        {
            v8::scope!(let scope, context_scope);
            v8::tc_scope!(let try_catch, scope);
            check_operation_deadline(deadline)?;
            let env_object = if let Some(env) = env {
                let object = v8::Object::new(try_catch);
                let null = v8::null(try_catch);
                if object.set_prototype(try_catch, null.into()) != Some(true) {
                    return Err(EngineError::JsException);
                }
                for (name, value) in env {
                    check_operation_deadline(deadline)?;
                    let name = v8::String::new(try_catch, name).ok_or(EngineError::JsException)?;
                    let value =
                        v8::String::new(try_catch, value).ok_or(EngineError::JsException)?;
                    if object.create_data_property(try_catch, name.into(), value.into())
                        != Some(true)
                    {
                        return Err(EngineError::JsException);
                    }
                }
                if object.set_integrity_level(try_catch, v8::IntegrityLevel::Frozen) != Some(true) {
                    return Err(EngineError::JsException);
                }
                Some(object)
            } else {
                None
            };
            let (module, handle) = match module::compile(try_catch, module_bytes) {
                Ok(loaded) => loaded,
                Err((error, why)) => {
                    let caught = caught!(try_catch);
                    *failure = reason::not_loaded(try_catch, room, run_token, why, caught);
                    return Err(error);
                }
            };
            check_operation_deadline(deadline)?;
            if let Some(env_object) = env_object
                && accepts_environment(try_catch, handle)?
            {
                globals.env = Some(v8::Global::new(try_catch, env_object));
            }
            globals._module = Some(v8::Global::new(try_catch, module));
            globals.handle = Some(v8::Global::new(try_catch, handle));
        }
        // What the module queued while it loaded runs now, within its time.
        run_microtasks(context_scope, run_token);
        Ok(())
    }

    fn invoke(
        &mut self,
        input: &[u8],
        run_token: &DeadlineToken,
        exception_class: &mut CompletedInvoke,
    ) -> Result<Vec<u8>, EngineError> {
        let deadline = run_token.deadline();
        check_operation_deadline(deadline)?;
        let isolate = self.isolate.as_mut().ok_or(EngineError::UnknownTask)?;
        let globals = self.globals.as_mut().ok_or(EngineError::UnknownTask)?;
        let handle = globals
            .handle
            .as_ref()
            .ok_or(EngineError::TaskAlreadyInitialized)?;
        let reflect_own_keys = &globals.reflect_own_keys;
        let mut run = TaskRun::new(&mut **isolate);
        let room = reason::Room {
            first_heap_limit: &self.first_heap_limit,
            diagnostics: self.diagnostics.as_deref(),
        };
        // Before the call's JavaScript: an earlier call may have left the heap limit raised.
        reason::put_limit_back(run.isolate(), room);
        v8::scope_with_context!(let context_scope, run.isolate(), &globals.context);
        // These scopes release the Host's temporary handles, to the input and to what `handle`
        // returned or threw, before the queued jobs run. Only the answer leaves them.
        let answer = {
            v8::scope!(let scope, context_scope);
            v8::tc_scope!(let try_catch, scope);
            let reflect_own_keys = v8::Local::new(try_catch, reflect_own_keys);
            let input = crate::json::parse_input(try_catch, input, reflect_own_keys, deadline)?;
            check_operation_deadline(deadline)?;
            let handle = v8::Local::new(try_catch, handle);
            let receiver = v8::undefined(try_catch).into();
            let output = if let Some(env) = globals.env.as_ref() {
                let env = v8::Local::new(try_catch, env);
                handle.call(try_catch, receiver, &[input, env.into()])
            } else {
                handle.call(try_catch, receiver, &[input])
            };
            let mut failure = None;
            let answer = 'answer: {
                let Some(output) = output else {
                    // Inspect native errors by prototype identity. Reading a thrown
                    // value's properties could run a getter or proxy trap.
                    if let Some(intrinsic) = &globals.syntax_error_prototype
                        && let Some(error) = try_catch.exception()
                        && error.is_native_error()
                        && let Ok(error) = v8::Local::<v8::Object>::try_from(error)
                        && let Some(prototype) = error.get_prototype(try_catch)
                        && prototype.strict_equals(v8::Local::new(try_catch, intrinsic))
                    {
                        *exception_class = CompletedInvoke::SyntaxError;
                    }
                    let caught = caught!(try_catch);
                    failure = reason::thrown(try_catch, room, run_token, reason::THREW, caught);
                    break 'answer Err(EngineError::JsException);
                };
                let fixed = |headline, why| reason::fixed(run_token, headline, why);
                let imported = || fixed(reason::FAILED, module::DYNAMIC_IMPORT);
                if module::dynamic_import_was_rejected() {
                    failure = imported();
                    break 'answer Err(EngineError::UnsupportedImport);
                }
                check_operation_deadline(deadline)?;
                if output.is_promise() {
                    failure = fixed(reason::NOT_JSON, NotJson::Promise.why());
                    break 'answer Err(EngineError::UnsupportedAsync);
                }
                let serialized =
                    crate::json::serialize_output(try_catch, output, reflect_own_keys, deadline);
                if module::dynamic_import_was_rejected() {
                    failure = imported();
                    break 'answer Err(EngineError::UnsupportedImport);
                }
                serialized.map_err(|unsent| {
                    failure = match &unsent {
                        Unsent::NotJson(why) => fixed(reason::NOT_JSON, why.why()),
                        Unsent::Failed(EngineError::TooLarge) => {
                            fixed(reason::NOT_JSON, "larger than 1 MiB")
                        }
                        Unsent::Failed(EngineError::OutOfMemory) => fixed(
                            reason::FAILED,
                            "the Host could not get memory for its result",
                        ),
                        // A `toJSON`, a getter or a trap threw.
                        Unsent::Failed(EngineError::JsException) => {
                            let caught = caught!(try_catch);
                            reason::thrown(try_catch, room, run_token, reason::THREW, caught)
                        }
                        Unsent::Failed(_) => None,
                    };
                    unsent.into_error()
                })
            };
            // Recorded before what the call queued can use up the call's log. A call that was
            // stopped did not fail by what it threw or returned.
            if let Some(line) = failure
                && !run_token.is_stopped()
            {
                record_failure(line);
            }
            answer
        };
        // Run the queued jobs under the same deadline, now that the answer is made.
        run_microtasks(context_scope, run_token);
        answer
    }
}

/// How long one Initialize or one Invoke may run.
const OPERATION_LIMIT: Duration = Duration::from_secs(1);

/// An Initialize's deadline: its time, cut short by its caller's deadline.
fn operation_deadline(entry: Instant, caller: Instant) -> Instant {
    entry
        .checked_add(OPERATION_LIMIT)
        .map_or(caller, |private| caller.min(private))
}

fn check_operation_deadline(deadline: Instant) -> Result<(), EngineError> {
    if Instant::now() >= deadline {
        Err(EngineError::DeadlineExceeded)
    } else {
        Ok(())
    }
}

/// Runs what the task queued, unless the run has stopped: V8 may already have consumed the
/// termination request, and nothing would stop what ran next. A failing reaction may call a reject
/// function supplied by the task. V8 reports exceptions that escape the job through
/// `report_nothing` and continues. Whether the run was stopped, before or meanwhile, is for its
/// token to say.
fn run_microtasks(scope: &mut v8::PinScope<'_, '_>, run: &DeadlineToken) {
    if !run.is_stopped() {
        scope.perform_microtask_checkpoint();
    }
}

unsafe extern "C" {
    /// `v8::Isolate::GetCodeRange`, which the crate has no function for.
    #[link_name = "_ZN2v87Isolate12GetCodeRangeEPPvPm"]
    fn isolate_code_range(
        isolate: v8::UnsafeRawIsolatePtr,
        start: *mut *mut std::ffi::c_void,
        length: *mut usize,
    );
}

/// With transparent huge pages always on, a few pages of generated code can cost an isolate 2 MiB.
/// Asks the kernel for none in the isolate's code range alone, so that large allocations elsewhere
/// can still have them. A kernel that refuses only leaves the memory it could have saved.
fn keep_code_off_huge_pages(isolate: &v8::Isolate) {
    let (mut start, mut length) = (std::ptr::null_mut(), 0);
    // SAFETY: on x86-64 Linux this method of V8 takes the isolate as `this`, then a void** and a
    // size_t*. The isolate is alive and entered on this thread, and both pointers are valid. The
    // advice changes only which pages the kernel uses for V8's own reservation.
    unsafe {
        isolate_code_range(isolate.as_raw_isolate_ptr(), &mut start, &mut length);
        let _ = libc::madvise(start, length, libc::MADV_NOHUGEPAGE);
    }
}

/// Keeps V8's reports off the Host's standard output.
unsafe extern "C" fn ignore_message(
    _message: v8::Local<v8::Message>,
    _value: v8::Local<v8::Value>,
) {
}

unsafe extern "C" {
    /// V8's own `Runtime_ReportMessageFromMicrotask`, by the name the link gives it.
    #[link_name = "__real__ZN2v88internal34Runtime_ReportMessageFromMicrotaskEiPmPNS0_7IsolateE"]
    fn report_from_microtask(
        args_length: std::ffi::c_int,
        args: *mut usize,
        isolate: *mut std::ffi::c_void,
    ) -> usize;
}

/// What the link calls instead of V8's `Runtime_ReportMessageFromMicrotask` (build.rs). V8's
/// report can turn a thrown object into a large string and run task code before calling a message
/// listener, and the Host does not use the report. This has the shape of a V8 runtime function,
/// and returns the small integer 0: its callers in the microtask queue's builtins use no result.
#[unsafe(export_name = "__wrap__ZN2v88internal34Runtime_ReportMessageFromMicrotaskEiPmPNS0_7IsolateE")]
extern "C" fn report_nothing(
    _args_length: std::ffi::c_int,
    _args: *mut usize,
    _isolate: *mut std::ffi::c_void,
) -> usize {
    0
}

fn console_log_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    _return_value: v8::ReturnValue,
) {
    record_console(scope, args, "stdout");
}

fn console_error_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    _return_value: v8::ReturnValue,
) {
    record_console(scope, args, "stderr");
}

fn record_console(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    level: &'static str,
) {
    // One that cannot be kept is not formatted either: the gap in the
    // numbers is the whole of its report.
    let Some(seq) = number_record() else {
        return;
    };

    let mut message = String::new();
    let count = usize::try_from(args.length()).unwrap_or(0);
    for index in 0..count.min(MAX_CONSOLE_ARGUMENTS) {
        if index > 0 {
            push_bounded(&mut message, " ", MAX_CONSOLE_RECORD_BYTES);
        }
        let value = args.get(index as i32);
        let formatted = console_value(scope, value);
        push_bounded(&mut message, &formatted, MAX_CONSOLE_RECORD_BYTES);
    }
    if count > MAX_CONSOLE_ARGUMENTS {
        push_bounded(&mut message, " …", MAX_CONSOLE_RECORD_BYTES);
    }

    keep_record(level, seq, message);
}

/// Adds the Host's line on why the call failed, numbered and bounded as a
/// `console.error` of the task's would be.
fn record_failure(line: String) {
    if let Some(seq) = number_record() {
        keep_record("stderr", seq, line);
    }
}

/// Numbers the call's next console record. Every record is numbered when it is
/// written, kept or not; the number is returned if the call may still keep it.
fn number_record() -> Option<u64> {
    CURRENT_CALL.with(|current| {
        let mut current = current.borrow_mut();
        let state = current.as_mut()?;
        state.seq = state.seq.saturating_add(1);
        state.admits().then_some(state.seq)
    })
}

/// Keeps a numbered record, if the call still can.
fn keep_record(level: &'static str, seq: u64, message: String) {
    CURRENT_CALL.with(|current| {
        let mut current = current.borrow_mut();
        let Some(state) = current.as_mut() else {
            return;
        };
        if !state.keep(&message) {
            return;
        }
        state.logs.push_back(ConsoleLog {
            level,
            seq,
            message,
        });
    });
}

fn console_value(scope: &v8::PinScope<'_, '_>, value: v8::Local<v8::Value>) -> String {
    if value.is_function() {
        return "[function]".to_owned();
    }
    if value.is_symbol() {
        return "[symbol]".to_owned();
    }
    if value.is_big_int() {
        return "[bigint]".to_owned();
    }
    if value.is_object() && !value.is_string() {
        return "[object]".to_owned();
    }
    let Some(string) = value.to_string(scope) else {
        return "[value]".to_owned();
    };
    // Each UTF-16 code unit takes at least one byte of UTF-8, so a longer
    // string is over the bound without being measured. Measuring one makes V8
    // flatten it: a copy of the whole string, however long.
    if string.length() > MAX_CONSOLE_RECORD_BYTES
        || string.utf8_length(scope) > MAX_CONSOLE_RECORD_BYTES
    {
        return "[large string]".to_owned();
    }
    string.to_rust_string_lossy(scope)
}

pub(crate) fn push_bounded(target: &mut String, value: &str, limit: usize) {
    for ch in value.chars() {
        let width = ch.len_utf8();
        if width > limit.saturating_sub(target.len()) {
            break;
        }
        target.push(ch);
    }
}

unsafe extern "C" fn heap_limit_reached(
    data: *mut std::ffi::c_void,
    current_heap_limit: usize,
    _initial_heap_limit: usize,
) -> usize {
    // SAFETY: IsolateSlot retains the Arc until after V8 disposes the isolate.
    let diagnostics = unsafe { &*data.cast::<Emitter>() };
    diagnostics.heap_limit_reached();
    // V8 continues its existing GC and heap-limit enforcement.
    current_heap_limit
}

impl Drop for IsolateSlot {
    fn drop(&mut self) {
        let Some(mut isolate) = self.isolate.take() else {
            drop(self.globals.take());
            return;
        };

        let entered = Entered::new(&mut *isolate);
        drop(self.globals.take());
        // OwnedIsolate::drop requires the isolate to be current and performs
        // the matching exit itself. Disarm this guard to avoid a double exit.
        entered.handoff_exit_to_owned_drop();
        drop(isolate);
        if let Some(diagnostics) = &self.diagnostics {
            diagnostics.isolate(IsolateEvent::Destroyed);
        }
    }
}

/// An entered isolate in which the task's JavaScript runs: a module's
/// evaluation, or a call with the serialization of its output, and in both what
/// it queued.
///
/// A `WeakRef` that is made or dereferenced holds its target strongly until the
/// run of JavaScript it is in ends. Under the explicit microtask policy V8 ends
/// one only at the end of a microtask checkpoint, which a failed load does not
/// reach and a stopped run may not reach or finish, so dropping this ends it:
/// on every way out of the run, before the isolate is exited.
struct TaskRun<'a>(Entered<'a>);

impl<'a> TaskRun<'a> {
    fn new(isolate: &'a mut v8::Isolate) -> Self {
        Self(Entered::new(isolate))
    }

    fn isolate(&mut self) -> &mut v8::Isolate {
        self.0.isolate()
    }
}

impl Drop for TaskRun<'_> {
    fn drop(&mut self) {
        // This only forgets V8's list of those targets. It runs no JavaScript
        // and no microtask, and is safe while execution is being terminated.
        self.isolate().clear_kept_objects();
    }
}

/// An entry guard for an isolate owned by the current worker thread.
///
/// The exclusive borrow makes the raw pointer valid and keeps the isolate
/// alive until the guard is dropped. Scope values are created through
/// `isolate()` and therefore drop before this guard on every return path.
struct Entered<'a> {
    isolate: NonNull<v8::Isolate>,
    active: bool,
    _exclusive_isolate: PhantomData<&'a mut v8::Isolate>,
}

impl<'a> Entered<'a> {
    fn new(isolate: &'a mut v8::Isolate) -> Self {
        let isolate = NonNull::from(isolate);
        // SAFETY: the exclusive borrow proves this isolate belongs to the
        // current worker thread; the Worker never migrates between threads.
        unsafe {
            isolate.as_ref().enter();
        }
        Self {
            isolate,
            active: true,
            _exclusive_isolate: PhantomData,
        }
    }

    fn isolate(&mut self) -> &mut v8::Isolate {
        // SAFETY: `_exclusive_isolate` represents the unique mutable borrow
        // created in `new`, and callers use the returned borrow only to create
        // scopes that are dropped before this guard.
        unsafe { self.isolate.as_mut() }
    }

    fn handoff_exit_to_owned_drop(mut self) {
        self.active = false;
    }
}

impl Drop for Entered<'_> {
    fn drop(&mut self) {
        if self.active {
            // SAFETY: all scopes created through this guard are lexically
            // nested below it, so they have dropped before this exit.
            unsafe {
                self.isolate.as_ref().exit();
            }
        }
    }
}
