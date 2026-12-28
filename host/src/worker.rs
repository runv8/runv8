use std::cell::RefCell;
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
    deadline: Instant,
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
    deadline: Instant,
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
/// its fixes in a patch release, and a patch release adds no feature: the
/// JavaScript features that V8 turned on in between stay off until the next
/// minor release. The last flag keeps the finished WebAssembly stacks that an
/// isolate holds on to at the 4 MB they were limited to; V8's default is now 500.
const V8_FLAGS: [&str; 5] = [
    "--no-js-iterator-join",
    "--no-js-iterator-includes",
    "--no-js-joint-iteration",
    "--no-js-pr-3883",
    "--wasm-stack-pool-capacity-mb=4",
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
            deadline,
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
            deadline,
        } = entered;
        // Read here, outside the host's lifecycle hold, so the clock read is
        // not paid under that lock.
        let entry_cpu_ns = thread_cpu_ns();
        module::reset_dynamic_import_marker();
        self.begin_call_state(key, deadline);
        let mut failure = None;
        let result = slot.create_empty_context().and_then(|_| {
            slot.initialize_module(
                module.code_utf8.as_bytes(),
                &module.env,
                deadline,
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
                deadline,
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
            deadline,
            entry_time,
            invoke_sequence,
        } = prepared;
        // Read here, outside the host's lifecycle hold, so the clock read is
        // not paid under that lock.
        let entry_cpu_ns = thread_cpu_ns();
        let registry = DeadlineRegistry::global();
        module::reset_dynamic_import_marker();
        self.begin_call_state(key, deadline);
        let mut exception_class = CompletedInvoke::Exception;
        let mut failure = None;
        let result = self.tasks.get_mut(key).expect("task checked above").invoke(
            input,
            deadline,
            &mut exception_class,
            &mut failure,
        );
        let completion_observed_at = Instant::now();
        let cpu_used_ns = cpu_since(entry_cpu_ns);
        let outcome = registry.finish(&token, completion_observed_at);
        let class = match &result {
            Ok(_) => CompletedInvoke::Ok,
            Err(EngineError::InvalidJson) => CompletedInvoke::InvalidJson,
            Err(EngineError::TooLarge) => CompletedInvoke::Limit,
            Err(_) => exception_class,
        };
        token.record_invoke_exit(
            outcome,
            class,
            completion_observed_at.saturating_duration_since(entry_time),
        );
        // A call that was stopped did not fail by what it threw or returned.
        if outcome == ExecutionOutcome::Completed
            && let Some(line) = failure
        {
            record_failure(line);
        }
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
    if handle.is_proxy() || handle.get_script_line_number().is_none() {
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
        deadline: Instant,
        failure: &mut Option<String>,
    ) -> Result<(), EngineError> {
        check_operation_deadline(deadline)?;
        let isolate = self.isolate.as_mut().ok_or(EngineError::UnknownTask)?;
        let globals = self.globals.as_mut().ok_or(EngineError::UnknownTask)?;
        let mut run = TaskRun::new(&mut **isolate);
        v8::scope_with_context!(let context_scope, run.isolate(), &globals.context);
        v8::tc_scope!(let try_catch, context_scope);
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
                let value = v8::String::new(try_catch, value).ok_or(EngineError::JsException)?;
                if object.create_data_property(try_catch, name.into(), value.into()) != Some(true) {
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
                *failure = reason::not_loaded(try_catch, deadline, why, caught);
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
        Ok(())
    }

    fn invoke(
        &mut self,
        input: &[u8],
        deadline: Instant,
        exception_class: &mut CompletedInvoke,
        failure: &mut Option<String>,
    ) -> Result<Vec<u8>, EngineError> {
        check_operation_deadline(deadline)?;
        let isolate = self.isolate.as_mut().ok_or(EngineError::UnknownTask)?;
        let globals = self.globals.as_mut().ok_or(EngineError::UnknownTask)?;
        let handle = globals
            .handle
            .as_ref()
            .ok_or(EngineError::TaskAlreadyInitialized)?;
        let reflect_own_keys = &globals.reflect_own_keys;
        let mut run = TaskRun::new(&mut **isolate);
        v8::scope_with_context!(let context_scope, run.isolate(), &globals.context);
        v8::tc_scope!(let try_catch, context_scope);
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
            *failure = reason::thrown(try_catch, deadline, reason::THREW, caught);
            return Err(EngineError::JsException);
        };
        let imported = || reason::fixed(reason::FAILED, module::DYNAMIC_IMPORT);
        if module::dynamic_import_was_rejected() {
            *failure = Some(imported());
            return Err(EngineError::UnsupportedImport);
        }
        check_operation_deadline(deadline)?;
        if output.is_promise() {
            *failure = Some(reason::fixed(reason::NOT_JSON, NotJson::Promise.why()));
            return Err(EngineError::UnsupportedAsync);
        }
        let serialized =
            crate::json::serialize_output(try_catch, output, reflect_own_keys, deadline);
        if module::dynamic_import_was_rejected() {
            *failure = Some(imported());
            return Err(EngineError::UnsupportedImport);
        }
        serialized.map_err(|unsent| {
            *failure = match &unsent {
                Unsent::NotJson(why) => Some(reason::fixed(reason::NOT_JSON, why.why())),
                Unsent::Failed(EngineError::TooLarge) => {
                    Some(reason::fixed(reason::NOT_JSON, "larger than 1 MiB"))
                }
                // A `toJSON`, a getter or a trap threw.
                Unsent::Failed(EngineError::JsException) => {
                    let caught = caught!(try_catch);
                    reason::thrown(try_catch, deadline, reason::THREW, caught)
                }
                Unsent::Failed(_) => None,
            };
            unsent.into_error()
        })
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
/// evaluation, or a call with the serialization of its output.
///
/// A `WeakRef` that is made or dereferenced holds its target strongly until the
/// run of JavaScript it is in ends. Under the explicit microtask policy V8 ends
/// one only at a microtask checkpoint, which the Host never makes, so dropping
/// this ends it: on every way out of the run, before the isolate is exited.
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

#[cfg(test)]
mod console_admission_tests {
    use super::*;
    use std::time::Duration;

    fn call(
        now: Instant,
        deadline_in: Option<Duration>,
        records: usize,
        bytes: usize,
        allowance: LogAllowance,
    ) -> CallState {
        let mut state = CallState {
            deadline: now + deadline_in.unwrap_or(Duration::from_secs(60)),
            logs: VecDeque::new(),
            bytes,
            seq: 0,
            allowance,
        };
        for seq in 0..records {
            state.logs.push_back(ConsoleLog {
                level: "stdout",
                seq: seq as u64,
                message: String::new(),
            });
        }
        state
    }

    /// Whether a record written in a call is kept, by the call's own bounds and
    /// by the task's allowance, and what is left of the allowance.
    #[test]
    fn a_record_is_admitted_by_the_call_and_by_the_allowance() {
        let now = Instant::now();
        let full = LogAllowance::full(now);
        let no_lines = LogAllowance { lines: 0.5, ..full };
        let no_bytes = LogAllowance { bytes: 0.0, ..full };
        let cases = [
            // name, records kept so far, bytes so far, allowance, deadline passed, admitted
            ("a quiet task's first record", 0, 0, full, false, true),
            ("the last record the call keeps", MAX_CONSOLE_RECORDS - 1, 0, full, false, true),
            ("the call's record cap", MAX_CONSOLE_RECORDS, 0, full, false, false),
            ("the call's byte cap", 0, MAX_CONSOLE_BYTES, full, false, false),
            ("the call's deadline", 0, 0, full, true, false),
            ("less than one line left", 0, 0, no_lines, false, false),
            ("no bytes left", 0, 0, no_bytes, false, false),
        ];
        for (name, records, bytes, allowance, late, admitted) in cases {
            let deadline_in = late.then_some(Duration::ZERO);
            let mut state = call(now, deadline_in, records, bytes, allowance);
            assert_eq!(state.admits(), admitted, "{name}");
            let spent = if admitted { 1.0 } else { 0.0 };
            assert_eq!(state.allowance.lines, allowance.lines - spent, "{name}: lines left");
        }
    }

    /// What a formatted record costs, and when it is not kept at all: a record
    /// of many lines spends a line for each line break, so that what the
    /// container runtime sees is bounded, not only the number of calls.
    #[test]
    fn a_formatted_record_costs_its_bytes_and_its_lines() {
        let now = Instant::now();
        let full = LogAllowance::full(now);
        let many_lines = "a\n".repeat(100);
        let cases: [(&str, &str, usize, bool, bool, f64, f64); 5] = [
            // name, message, bytes so far, deadline passed, kept, lines spent, bytes spent
            ("one line", "hello", 0, false, true, 0.0, 5.0),
            ("a record of 100 lines", &many_lines, 0, false, true, 100.0, 200.0),
            ("past the deadline after formatting", "hello", 0, true, false, 0.0, 0.0),
            ("past the call's byte cap", "hello", MAX_CONSOLE_BYTES - 4, false, false, 0.0, 0.0),
            ("exactly the call's byte cap", "hello", MAX_CONSOLE_BYTES - 5, false, true, 0.0, 5.0),
        ];
        for (name, message, bytes, late, kept, lines, spent_bytes) in cases {
            let deadline_in = late.then_some(Duration::ZERO);
            let mut state = call(now, deadline_in, 0, bytes, full);
            assert_eq!(state.keep(message), kept, "{name}");
            assert_eq!(state.allowance.lines, full.lines - lines, "{name}: lines");
            assert_eq!(state.allowance.bytes, full.bytes - spent_bytes, "{name}: bytes");
        }
        // The next record waits for the lines a long one spent.
        let mut state = call(now, None, 0, 0, full);
        assert!(state.keep(&"a\n".repeat(LOG_LINES_BURST as usize + 10)));
        assert!(!state.admits(), "the allowance is negative until time pays it back");
        let later = state.allowance.refilled(now + Duration::from_secs(1));
        assert!(later.lines >= 1.0, "a second pays back the burst and the excess");
    }

    /// A burst is spent line by line; once it is gone no record passes until
    /// time refills the allowance, and the refill never passes the burst.
    #[test]
    fn the_allowance_runs_out_and_refills_with_time() {
        let t0 = Instant::now();
        let mut allowance = LogAllowance::full(t0);
        let mut kept = 0;
        for _ in 0..1000 {
            let mut state = call(t0, None, 0, 0, allowance);
            if state.admits() {
                kept += 1;
            }
            allowance = state.allowance;
        }
        assert_eq!(kept, LOG_LINES_BURST as usize, "the burst, at one instant");
        let steps = [
            // seconds later, lines available afterwards
            (0.0, 0.0),
            (1.0 / LOG_LINES_PER_SEC, 1.0),
            (0.1, (0.1 * LOG_LINES_PER_SEC).min(LOG_LINES_BURST)),
            (1.0, LOG_LINES_BURST),
            (60.0, LOG_LINES_BURST),
        ];
        for (seconds, lines) in steps {
            let refilled = LogAllowance { lines: 0.0, ..allowance }
                .refilled(allowance.at + Duration::from_secs_f64(seconds));
            assert!(
                (refilled.lines - lines).abs() < 0.5,
                "{seconds} s later: {} lines, expected {lines}",
                refilled.lines
            );
            assert!(refilled.bytes <= LOG_BYTES_BURST);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_v8::{FAR, Task, on_v8_thread};

    /// What the console writes for the value of `source`, and by how many bytes
    /// the heap grew while it did.
    fn console_text(source: &'static str) -> (String, usize) {
        on_v8_thread(move || {
            let isolate = &mut v8::Isolate::new(Default::default());
            v8::scope!(let scope, isolate);
            let context = v8::Context::new(scope, Default::default());
            let scope = &mut v8::ContextScope::new(scope, context);
            let code = v8::String::new(scope, source).expect("source string");
            let value = v8::Script::compile(scope, code, None)
                .and_then(|script| script.run(scope))
                .expect("the script runs");
            let before = scope.get_heap_statistics().used_heap_size();
            let text = console_value(scope, value);
            let after = scope.get_heap_statistics().used_heap_size();
            (text, after.saturating_sub(before))
        })
    }

    /// What the flags are for, seen from a module's side.
    #[test]
    fn the_features_held_back_for_a_minor_release_are_off() {
        let seen = "(p => [typeof Iterator.prototype.join, typeof Iterator.prototype.includes, \
             typeof Iterator.zip, typeof Iterator.zipKeyed, Promise.try(() => p) === p].join())\
             (Promise.resolve())";
        assert_eq!(
            console_text(seen).0,
            "undefined,undefined,undefined,undefined,false"
        );
    }

    /// The bound of a record is in UTF-8 bytes, whatever the string's length in
    /// UTF-16 code units.
    #[test]
    fn a_string_is_written_up_to_the_record_bound_in_utf8_bytes() {
        let cases: [(&'static str, Option<String>); 12] = [
            // the string, what is written of it unless it is too large
            ("'a'.repeat(1024)", Some("a".repeat(1024))),
            ("'a'.repeat(1025)", None),
            ("'é'.repeat(512)", Some("é".repeat(512))),
            ("'é'.repeat(511) + 'abc'", None),
            ("'é'.repeat(1024)", None),
            ("'漢'.repeat(341) + 'a'", Some("漢".repeat(341) + "a")),
            ("'漢'.repeat(341) + 'ab'", None),
            ("'😀'.repeat(256)", Some("😀".repeat(256))),
            ("'😀'.repeat(256) + 'a'", None),
            // A lone surrogate is written as U+FFFD, three bytes.
            ("'\\ud800'.repeat(341) + 'a'", Some("\u{fffd}".repeat(341) + "a")),
            ("'\\udc00'.repeat(341) + 'ab'", None),
            ("'a'.repeat(1023) + 'é'", None),
        ];
        for (source, written) in cases {
            let expected = written.unwrap_or_else(|| "[large string]".to_owned());
            assert_eq!(console_text(source).0, expected, "{source}");
        }
    }

    /// V8 holds a concatenated string in pieces; counting its UTF-8 bytes would
    /// first copy all of it into one.
    #[test]
    fn a_long_concatenated_string_is_refused_without_being_copied() {
        let (text, grown) = console_text("'x'.repeat(64 << 20)");
        assert_eq!(text, "[large string]");
        assert!(grown < 1 << 20, "the heap grew by {grown} bytes");
    }

    /// What the next call of `task` finds after a full collection, which frees
    /// whatever nothing holds strongly any more.
    fn call_after_a_collection(task: &mut Task) -> String {
        let slot = task.worker.tasks.get_mut(&task.key).expect("the task");
        let isolate = slot.isolate.as_mut().expect("its isolate");
        Entered::new(&mut **isolate).isolate().low_memory_notification();
        let output = task.call(FAR).expect("the call that looks");
        String::from_utf8(output).expect("UTF-8 output")
    }

    /// A `WeakRef` holds its target until the run of JavaScript that made or
    /// dereferenced it ends, not for as long as the task lives.
    #[test]
    fn what_a_weak_ref_holds_is_let_go_when_initialize_or_a_call_ends() {
        // name, top level, what a call before the one that looks does (none: the
        // first call looks), whether that call succeeds
        let cases = [
            ("made by initialization", "ref = new WeakRef({});", "", true),
            ("made by a call", "", "ref = new WeakRef({}); return 1", true),
            (
                "made by a call that throws",
                "",
                "ref = new WeakRef({}); throw new Error()",
                false,
            ),
            (
                "made while the output is written",
                "",
                "return {get a() { ref = new WeakRef({}); return 1 }}",
                true,
            ),
            (
                "made by a call whose output is refused",
                "",
                "ref = new WeakRef({}); return 1n",
                false,
            ),
            (
                "dereferenced by a call",
                "let strong = {}; ref = new WeakRef(strong);",
                "ref.deref(); strong = null; return 1",
                true,
            ),
        ];
        for (name, top_level, first, succeeds) in cases {
            let source = format!(
                "let ref, calls = 0; {top_level}
                 export function handle() {{
                     if (!calls++) {{ {first} }}
                     return ref.deref() === undefined ? 'let go' : 'held';
                 }}"
            );
            on_v8_thread(move || {
                let mut task = Task::initialize(source);
                if !first.is_empty() {
                    assert_eq!(task.call(FAR).is_ok(), succeeds, "{name}");
                }
                assert_eq!(call_after_a_collection(&mut task), r#""let go""#, "{name}");
            });
        }
    }

    /// A call starts only if its whole second is left before its caller's
    /// deadline: one with less is refused unrun, and the task stays.
    #[test]
    fn a_call_starts_only_with_its_whole_time_left() {
        on_v8_thread(|| {
            let mut task = Task::initialize(
                "let runs = 0;
                 export function handle() {
                     runs += 1;
                     const end = Date.now() + 400;
                     while (Date.now() < end);
                     return runs;
                 }"
                .to_owned(),
            );
            for left in [Duration::ZERO, Duration::from_millis(200), Duration::from_millis(900)] {
                let gate = ExecutionStartGate::new();
                let refused = task.worker.prepare_gated_invoke_entry(
                    &task.key,
                    Instant::now() + left,
                    1,
                    &gate,
                );
                assert!(matches!(refused, Err(EngineError::QueueDeadlineExceeded)), "{left:?}");
            }
            assert!(task.worker.take_destroy_acks().expect("receipts").is_empty());
            let first = task.call(Duration::from_millis(1100)).expect("the call runs");
            assert_eq!(first, b"1");
        });
    }

    /// Letting go of what `WeakRef`s hold runs none of the task's microtasks.
    #[test]
    fn ending_a_call_runs_no_microtask() {
        on_v8_thread(|| {
            let mut task = Task::initialize(
                "let ran = false, calls = 0;
                 export function handle() {
                     if (calls++) return ran;
                     Promise.resolve().then(() => { ran = true });
                     return 1;
                 }"
                .to_owned(),
            );
            task.call(FAR).expect("the call that queues");
            assert_eq!(task.call(FAR).expect("the call that looks"), b"false");
        });
    }

    /// The thread's CPU time grows while it computes and not while it waits,
    /// which is what tells it from the time a call took.
    #[test]
    fn thread_cpu_time_counts_computing_and_not_waiting() {
        let start = thread_cpu_ns();
        assert!(start.is_some(), "the thread's CPU clock cannot be read");

        let waited_from = Instant::now();
        thread::sleep(Duration::from_millis(100));
        let waited_wall = waited_from.elapsed().as_nanos() as u64;
        let waited_cpu = cpu_since(start).expect("the clock was read twice");
        assert!(waited_wall >= 100_000_000);
        assert!(
            waited_cpu < 20_000_000,
            "waiting used {waited_cpu} ns of CPU"
        );

        // Computing is counted whatever share of a CPU the thread gets (a CPU
        // limit stretches the time it takes, not the CPU it needs), so spin
        // until 50 ms of CPU have been counted, with a wall-clock bound.
        let computing_from = thread_cpu_ns();
        let give_up = Instant::now() + Duration::from_secs(60);
        let mut sink = 0u64;
        let computed_cpu = loop {
            for _ in 0..10_000 {
                sink = sink.wrapping_add(1);
            }
            let used = cpu_since(computing_from).expect("the clock was read twice");
            if used >= 50_000_000 || Instant::now() >= give_up {
                break used;
            }
        };
        std::hint::black_box(sink);
        assert!(
            computed_cpu >= 50_000_000,
            "computing for 60 s counted only {computed_cpu} ns of CPU"
        );
    }

    /// A reading that failed is no time at all, not a reading of 0 that would
    /// make the thread's whole total the call's.
    #[test]
    fn a_failed_clock_reading_counts_no_time() {
        assert_eq!(cpu_since(None), None);
        assert_eq!(cpu_since(Some(u64::MAX)), None);
    }

    /// The board keeps each task's last published usage apart from the
    /// others', and a removed task has none.
    #[test]
    fn usage_board_keeps_the_last_publication_per_task() {
        let key = |id: &str| TaskKey {
            task_id: id.to_string(),
            generation: crate::Generation {
                boot_id: "boot".to_string(),
                owner_session: "session".to_string(),
                create_sequence: 1,
            },
        };
        let usage = |used| WorkerStats {
            heap_used_bytes: used,
            heap_limit_bytes: 64,
            external_bytes: 0,
            cpu_ns: 2,
        };
        let board = UsageBoard::default();
        let shared = board.clone();
        assert_eq!(board.get(&key("a")), None);
        shared.publish(&key("a"), usage(1));
        shared.publish(&key("b"), usage(2));
        shared.publish(&key("a"), usage(3));
        assert_eq!(board.get(&key("a")), Some(usage(3)));
        assert_eq!(board.get(&key("b")), Some(usage(2)));
        shared.remove(&key("a"));
        assert_eq!(board.get(&key("a")), None);
        assert_eq!(board.get(&key("b")), Some(usage(2)));
    }
}
