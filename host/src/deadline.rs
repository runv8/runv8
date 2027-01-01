use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, TryLockError};
use std::thread;
use std::time::{Duration, Instant};

use crate::TaskKey;
use crate::diag_log::{CompletedInvoke, HostCounters, Invocation, InvokeEvent, TimeoutClaimant};

const ACTIVE: u8 = 0;
const COMPLETED: u8 = 1;
const TIMED_OUT: u8 = 2;
const KILLED: u8 = 3;
const CANCELLED: u8 = 4;
pub(crate) const MAX_WAITING_PER_TASK: usize = 64;

static GLOBAL: OnceLock<DeadlineRegistry> = OnceLock::new();
static NEXT_QUEUE_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionOutcome {
    Completed,
    TimedOut,
    Killed,
    AlreadyFinished,
    Cancelled,
}

struct Execution {
    id: u64,
    key: TaskKey,
    diagnostic: OnceLock<Invocation>,
    timeout_claimant: OnceLock<TimeoutClaimant>,
    deadline: Instant,
    handle: v8::IsolateHandle,
    outcome: AtomicU8,
    entry_required: AtomicBool,
    entered: AtomicBool,
    cancelled_before_entry: AtomicBool,
}

#[derive(Clone)]
pub struct DeadlineToken(Arc<Execution>);

impl DeadlineToken {
    pub(crate) fn record_invoke_exit(
        &self,
        outcome: ExecutionOutcome,
        class: CompletedInvoke,
        duration: Duration,
    ) {
        let Some(diagnostic) = self.0.diagnostic.get() else {
            return;
        };
        let duration_us = duration.as_micros().min(u128::from(u64::MAX)) as u64;
        let event = match outcome {
            ExecutionOutcome::Completed => InvokeEvent::Completed { class, duration_us },
            ExecutionOutcome::TimedOut => {
                let Some(&claimant) = self.0.timeout_claimant.get() else {
                    return;
                };
                InvokeEvent::TimedOut {
                    claimant,
                    duration_us,
                }
            }
            ExecutionOutcome::Killed => InvokeEvent::Killed { duration_us },
            _ => return,
        };
        diagnostic.emit(&self.0.key, event);
    }

    fn require_entry(&self) {
        DeadlineRegistry::global().require_entry(self);
    }

    /// Whether the run this token watches has been told to stop, or is past its time. It is
    /// the Host's own record, set before V8 is told: what V8 still says of a termination after
    /// it has unwound depends on the `TryCatch`es around it.
    pub(crate) fn is_stopped(&self) -> bool {
        self.0.outcome.load(Ordering::Acquire) != ACTIVE || Instant::now() >= self.0.deadline
    }

    /// When the run's time is up.
    pub(crate) fn deadline(&self) -> Instant {
        self.0.deadline
    }

    pub fn key(&self) -> &TaskKey {
        &self.0.key
    }
}

/// Per-operation publication gate shared by the host lifecycle and the V8
/// owner thread. A KILL before `begin_entry` prevents user code from entering;
/// a KILL after it atomically selects the token's terminal outcome.
pub struct ExecutionStartGate {
    diagnostic: Option<Invocation>,
    state: Mutex<StartGateState>,
}

#[derive(Default)]
struct StartGateState {
    kill_pending: bool,
    cancelled: bool,
    /// The call ended because its caller left: cancelled before entry for that, or let go of
    /// as it waited.
    ended_by_leaving: bool,
    entered: bool,
    token: Option<DeadlineToken>,
}

#[derive(Clone)]
pub struct PublishedExecution {
    pub token: DeadlineToken,
}

impl ExecutionStartGate {
    pub fn new() -> Self {
        Self::for_invoke(None)
    }

    pub(crate) fn for_invoke(diagnostic: Option<Invocation>) -> Self {
        Self {
            diagnostic,
            state: Mutex::new(StartGateState::default()),
        }
    }

    /// Counts this gate's call as completed, where it is answered.
    pub(crate) fn record_completed(
        &self,
        key: &TaskKey,
        class: CompletedInvoke,
        duration: Duration,
    ) {
        if let Some(diagnostic) = &self.diagnostic {
            let duration_us = duration.as_micros().min(u128::from(u64::MAX)) as u64;
            diagnostic.emit(key, InvokeEvent::Completed { class, duration_us });
        }
    }

    /// Counts this gate's call as timed out, where no turn was left to run.
    pub(crate) fn record_expired(&self, key: &TaskKey, duration: Duration) {
        if let Some(diagnostic) = &self.diagnostic {
            let duration_us = duration.as_micros().min(u128::from(u64::MAX)) as u64;
            diagnostic.emit(
                key,
                InvokeEvent::TimedOut {
                    claimant: TimeoutClaimant::Finish,
                    duration_us,
                },
            );
        }
    }

    /// Publish the already-armed deadline token before the owner may enter V8.
    /// Returns false when KILL won while the worker was preparing the call.
    pub fn publish(&self, token: DeadlineToken) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(diagnostic) = &self.diagnostic {
            let _ = token.0.diagnostic.set(diagnostic.clone());
        }
        token.require_entry();
        // A call cancelled before its token existed stays cancelled, even if
        // a kill came after: it ran nothing, so it kills nothing.
        if state.cancelled {
            let _ = DeadlineRegistry::global().cancel_before_entry(&token);
        }
        state.token = Some(token);
        !state.kill_pending && !state.cancelled
    }

    /// This lock acquisition is the actual-entry boundary. KILL and entry
    /// cannot both win before/after publication.
    pub fn begin_entry(&self) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.kill_pending || state.cancelled || state.entered {
            return false;
        }
        let Some(token) = state.token.as_ref() else {
            return false;
        };
        if !DeadlineRegistry::global().begin_entry(token) {
            if token.0.cancelled_before_entry.load(Ordering::Acquire) {
                state.cancelled = true;
            }
            return false;
        }
        state.entered = true;
        true
    }

    /// Enters a later turn while this gate is still private to the worker's lifecycle hold.
    /// `caller_is_waiting` reads only the answer deadline and the caller's departure flag.
    pub(crate) fn enter_turn(
        &self,
        key: TaskKey,
        handle: v8::IsolateHandle,
        left: Duration,
        owner: &Self,
        caller_is_waiting: impl FnOnce(Instant) -> bool,
    ) -> Option<(DeadlineToken, Instant)> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.kill_pending || state.cancelled || state.token.is_some() {
            return None;
        }
        let (token, now) = DeadlineRegistry::global().enter_turn(
            key,
            handle,
            left,
            owner.diagnostic.as_ref(),
            caller_is_waiting,
        )?;
        state.token = Some(token.clone());
        state.entered = true;
        Some((token, now))
    }

    pub(crate) fn try_lock_for_control(&self) -> Result<ExecutionStartGateOwnerGuard<'_>, ()> {
        let state = match self.state.try_lock() {
            Ok(state) => state,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return Err(()),
        };
        Ok(ExecutionStartGateOwnerGuard { state })
    }

    fn mark_kill_pending(state: &mut StartGateState) -> Option<PublishedExecution> {
        state.kill_pending = true;
        state
            .token
            .clone()
            .map(|token| PublishedExecution { token })
    }

    pub fn is_kill_pending(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .kill_pending
    }

    /// Cancels only a call that has not crossed the owner-thread entry point.
    pub fn cancel_before_entry(&self) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::cancel(&mut state)
    }

    fn cancel(state: &mut StartGateState) -> bool {
        if state.entered || state.kill_pending {
            return false;
        }
        if let Some(token) = state.token.as_ref()
            && !DeadlineRegistry::global().cancel_before_entry(token)
        {
            return false;
        }
        state.cancelled = true;
        true
    }

    /// `cancel_before_entry` for a caller that has left. A call the Host had cancelled already
    /// did not end for that.
    pub(crate) fn cancel_for_leaving(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.cancelled && Self::cancel(&mut state) {
            state.ended_by_leaving = true;
        }
    }

    /// Says that an entered call was let go of because its caller left.
    pub(crate) fn let_go_for_leaving(&self) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ended_by_leaving = true;
    }

    pub(crate) fn ended_by_leaving(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ended_by_leaving
    }

    pub fn is_cancelled(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .cancelled
    }

    pub fn has_entered(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entered
    }
}

pub(crate) struct ExecutionStartGateOwnerGuard<'a> {
    state: MutexGuard<'a, StartGateState>,
}

impl ExecutionStartGateOwnerGuard<'_> {
    pub(crate) fn token(&self) -> Option<DeadlineToken> {
        self.state.token.clone()
    }

    pub(crate) fn request_kill_pending(&mut self) -> Option<PublishedExecution> {
        ExecutionStartGate::mark_kill_pending(&mut self.state)
    }

    pub(crate) fn has_entered(&self) -> bool {
        self.state.entered
    }

    /// `ExecutionStartGate::cancel_before_entry` in the caller's hold of the
    /// gate and, once a token is published, of the deadline registry.
    pub(crate) fn cancel_before_entry(
        &mut self,
        deadline: Option<&mut DeadlineRegistryOwnerGuard<'_>>,
    ) -> bool {
        if self.state.entered || self.state.kill_pending {
            return false;
        }
        if let Some(token) = self.state.token.as_ref() {
            let Some(deadline) = deadline else {
                return false;
            };
            if !cancel_before_entry_with_state(&deadline.state, token) {
                return false;
            }
        }
        self.state.cancelled = true;
        true
    }
}

impl Default for ExecutionStartGate {
    fn default() -> Self {
        Self::new()
    }
}

struct RegistryState {
    next_id: u64,
    active: HashMap<TaskKey, Arc<Execution>>,
    /// When the watchdog's present sleep is set to end; None: it sleeps until
    /// woken. No execution it watches is due before this, so only one that
    /// becomes watched with an earlier deadline has to wake it. The thread can
    /// wake later, by as long as the system kept it from running, also between
    /// working out the time left and going to sleep. JavaScript runs on until
    /// then, but `finish` makes no success of what ended past its deadline.
    watchdog_until: Option<Instant>,
}

pub struct DeadlineRegistry {
    state: Mutex<RegistryState>,
    wake: Condvar,
    watchdog_started: AtomicBool,
}

impl DeadlineRegistry {
    fn new() -> Self {
        Self {
            state: Mutex::new(RegistryState {
                next_id: 1,
                active: HashMap::new(),
                watchdog_until: None,
            }),
            wake: Condvar::new(),
            watchdog_started: AtomicBool::new(false),
        }
    }

    pub fn initialize() -> io::Result<()> {
        let registry = Self::global();
        if registry
            .watchdog_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(());
        }
        let (ready_sender, ready_receiver) = std::sync::mpsc::sync_channel(0);
        let spawn = thread::Builder::new()
            .name("runv8-deadline-watchdog".to_owned())
            .spawn(move || {
                let _ = ready_sender.send(());
                watchdog_loop(registry);
            });
        if let Err(error) = spawn {
            registry.watchdog_started.store(false, Ordering::Release);
            return Err(error);
        }
        ready_receiver
            .recv()
            .map_err(|_| io::Error::other("deadline watchdog failed to initialize"))?;
        Ok(())
    }

    pub fn global() -> &'static Self {
        GLOBAL.get_or_init(Self::new)
    }

    pub(crate) fn try_lock_for_control(&self) -> Result<DeadlineRegistryOwnerGuard<'_>, ()> {
        let state = match self.state.try_lock() {
            Ok(state) => state,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return Err(()),
        };
        Ok(DeadlineRegistryOwnerGuard { state })
    }

    pub fn arm_for_gated_entry(
        &self,
        key: TaskKey,
        handle: v8::IsolateHandle,
        deadline: Instant,
    ) -> DeadlineToken {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::register(&mut state, key, handle, deadline, false)
    }

    fn enter_turn(
        &self,
        key: TaskKey,
        handle: v8::IsolateHandle,
        left: Duration,
        diagnostic: Option<&Invocation>,
        caller_is_waiting: impl FnOnce(Instant) -> bool,
    ) -> Option<(DeadlineToken, Instant)> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        if !caller_is_waiting(now) {
            return None;
        }
        let deadline = now + left;
        let token = Self::register(&mut state, key, handle, deadline, true);
        // The call was already reported entered. Report how the later turn stops under its name.
        if let Some(diagnostic) = diagnostic {
            let _ = token.0.diagnostic.set(diagnostic.clone());
        }
        self.wake_for_entry(&state, deadline);
        Some((token, now))
    }

    fn register(
        state: &mut RegistryState,
        key: TaskKey,
        handle: v8::IsolateHandle,
        deadline: Instant,
        entered: bool,
    ) -> DeadlineToken {
        assert!(
            !state.active.contains_key(&key),
            "a task may have only one unfinished execution token"
        );
        let id = state.next_id;
        state.next_id = id
            .checked_add(1)
            .expect("execution token identity space exhausted");
        let execution = Arc::new(Execution {
            id,
            key: key.clone(),
            diagnostic: OnceLock::new(),
            timeout_claimant: OnceLock::new(),
            deadline,
            handle,
            outcome: AtomicU8::new(ACTIVE),
            entry_required: AtomicBool::new(true),
            entered: AtomicBool::new(entered),
            cancelled_before_entry: AtomicBool::new(false),
        });
        state.active.insert(key, Arc::clone(&execution));
        DeadlineToken(execution)
    }

    fn require_entry(&self, token: &DeadlineToken) {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if is_current(&state, &token.0) {
            token.0.entry_required.store(true, Ordering::Release);
        }
    }

    fn begin_entry(&self, token: &DeadlineToken) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !is_current(&state, &token.0)
            || token.0.outcome.load(Ordering::Acquire) != ACTIVE
            || token.0.cancelled_before_entry.load(Ordering::Acquire)
        {
            return false;
        }
        if Instant::now() >= token.0.deadline {
            token
                .0
                .cancelled_before_entry
                .store(true, Ordering::Release);
            return false;
        }
        token.0.entered.store(true, Ordering::Release);
        if let Some(diagnostic) = token.0.diagnostic.get() {
            diagnostic.emit(&token.0.key, InvokeEvent::Entered);
        }
        self.wake_for_entry(&state, token.0.deadline);
        true
    }

    fn wake_for_entry(&self, state: &RegistryState, deadline: Instant) {
        // Only entry can give the watchdog an earlier deadline. It finds out when an
        // execution has gone away on waking.
        if state.watchdog_until.is_none_or(|until| deadline < until) {
            self.wake.notify_one();
        }
    }

    fn cancel_before_entry(&self, token: &DeadlineToken) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cancel_before_entry_with_state(&state, token)
    }

    /// Atomically selects normal completion or the immutable terminal winner.
    /// A completion observed at or after the absolute deadline is a timeout,
    /// even when the watchdog thread has not yet run.
    pub fn finish(
        &self,
        token: &DeadlineToken,
        completion_observed_at: Instant,
    ) -> ExecutionOutcome {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !is_current(&state, &token.0) {
            return outcome(token.0.outcome.load(Ordering::Acquire));
        }
        let current_time = Instant::now();
        let outcome = match token.0.outcome.load(Ordering::Acquire) {
            ACTIVE if token.0.cancelled_before_entry.load(Ordering::Acquire) => {
                token.0.outcome.store(CANCELLED, Ordering::Release);
                ExecutionOutcome::Cancelled
            }
            ACTIVE
                if !token.0.entry_required.load(Ordering::Acquire)
                    || token.0.entered.load(Ordering::Acquire) =>
            {
                if completion_observed_at.max(current_time) >= token.0.deadline {
                    claim_timeout(&token.0, TimeoutClaimant::Finish)
                } else {
                    token.0.outcome.store(COMPLETED, Ordering::Release);
                    ExecutionOutcome::Completed
                }
            }
            ACTIVE => {
                token.0.outcome.store(CANCELLED, Ordering::Release);
                ExecutionOutcome::Cancelled
            }
            terminal => outcome(terminal),
        };
        state.active.remove(token.key());
        outcome
    }

    /// Claims KILL for exactly the currently active execution token.
    pub fn terminate(&self, token: &DeadlineToken) -> ExecutionOutcome {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        terminate_with_state(&state, token)
    }
}

pub(crate) struct DeadlineRegistryOwnerGuard<'a> {
    state: MutexGuard<'a, RegistryState>,
}

impl DeadlineRegistryOwnerGuard<'_> {
    pub(crate) fn terminate(&mut self, token: &DeadlineToken) -> ExecutionOutcome {
        terminate_with_state(&self.state, token)
    }
}

fn cancel_before_entry_with_state(state: &RegistryState, token: &DeadlineToken) -> bool {
    if !is_current(state, &token.0)
        || token.0.outcome.load(Ordering::Acquire) != ACTIVE
        || token.0.entered.load(Ordering::Acquire)
    {
        return false;
    }
    token
        .0
        .cancelled_before_entry
        .store(true, Ordering::Release);
    true
}

fn terminate_with_state(state: &RegistryState, token: &DeadlineToken) -> ExecutionOutcome {
    if !is_current(state, &token.0) {
        return match token.0.outcome.load(Ordering::Acquire) {
            COMPLETED => ExecutionOutcome::AlreadyFinished,
            terminal => outcome(terminal),
        };
    }
    let result = match token.0.outcome.load(Ordering::Acquire) {
        ACTIVE
            if (!token.0.entry_required.load(Ordering::Acquire)
                || token.0.entered.load(Ordering::Acquire))
                && Instant::now() >= token.0.deadline =>
        {
            claim_timeout(&token.0, TimeoutClaimant::Terminate)
        }
        // A call cancelled before entry stays cancelled: it ran nothing, and
        // the task's own destruction gives the receipt.
        ACTIVE
            if token.0.cancelled_before_entry.load(Ordering::Acquire)
                && !token.0.entered.load(Ordering::Acquire) =>
        {
            ExecutionOutcome::Cancelled
        }
        ACTIVE => claim_kill(&token.0),
        terminal => outcome(terminal),
    };
    result
}

fn watchdog_loop(registry: &'static DeadlineRegistry) {
    loop {
        let mut state = registry
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let next_deadline = state
            .active
            .values()
            .filter(|execution| {
                execution.outcome.load(Ordering::Acquire) == ACTIVE
                    && (!execution.entry_required.load(Ordering::Acquire)
                        || (execution.entered.load(Ordering::Acquire)
                            && !execution.cancelled_before_entry.load(Ordering::Acquire)))
            })
            .map(|execution| execution.deadline)
            .min();
        state.watchdog_until = next_deadline;
        let Some(deadline) = next_deadline else {
            drop(registry.wake.wait(state));
            continue;
        };
        let now = Instant::now();
        if now < deadline {
            let (new_state, _) = registry
                .wake
                .wait_timeout(state, deadline.saturating_duration_since(now))
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            drop(new_state);
            continue;
        }
        for execution in state.active.values() {
            if execution.outcome.load(Ordering::Acquire) == ACTIVE
                && (!execution.entry_required.load(Ordering::Acquire)
                    || (execution.entered.load(Ordering::Acquire)
                        && !execution.cancelled_before_entry.load(Ordering::Acquire)))
                && Instant::now() >= execution.deadline
            {
                claim_timeout(execution, TimeoutClaimant::Watchdog);
            }
        }
    }
}

fn is_current(state: &RegistryState, execution: &Execution) -> bool {
    state
        .active
        .get(&execution.key)
        .is_some_and(|current| current.id == execution.id)
}

fn claim_timeout(execution: &Execution, claimant: TimeoutClaimant) -> ExecutionOutcome {
    if execution
        .outcome
        .compare_exchange(ACTIVE, TIMED_OUT, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
    {
        // The worker's finish takes the same registry lock as each claimant.
        let _ = execution.timeout_claimant.set(claimant);
        let _ = execution.handle.terminate_execution();
        if claimant == TimeoutClaimant::Watchdog
            && let Some(diagnostic) = execution.diagnostic.get()
        {
            diagnostic.emit(&execution.key, InvokeEvent::WatchdogClaimed);
        }
        ExecutionOutcome::TimedOut
    } else {
        outcome(execution.outcome.load(Ordering::Acquire))
    }
}

fn claim_kill(execution: &Execution) -> ExecutionOutcome {
    if execution
        .outcome
        .compare_exchange(ACTIVE, KILLED, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
    {
        let _ = execution.handle.terminate_execution();
        if let Some(diagnostic) = execution.diagnostic.get() {
            diagnostic.emit(&execution.key, InvokeEvent::KillClaimed);
        }
        ExecutionOutcome::Killed
    } else {
        outcome(execution.outcome.load(Ordering::Acquire))
    }
}

fn outcome(value: u8) -> ExecutionOutcome {
    match value {
        COMPLETED => ExecutionOutcome::AlreadyFinished,
        TIMED_OUT => ExecutionOutcome::TimedOut,
        KILLED => ExecutionOutcome::Killed,
        CANCELLED => ExecutionOutcome::Cancelled,
        _ => ExecutionOutcome::AlreadyFinished,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduledInvoke {
    queue_id: u64,
    schedule_id: u64,
}

#[derive(Debug)]
pub struct PendingInvoke<T> {
    pub value: T,
    pub caller_deadline: Instant,
}

struct ScheduledPayload<T> {
    ticket: ScheduledInvoke,
    pending: PendingInvoke<T>,
}

#[derive(Debug)]
pub enum BeginOutcome<T> {
    Started(PendingInvoke<T>),
    Expired(T),
    NotEntered(PendingInvoke<T>),
    Cancelled,
}

#[derive(Debug)]
pub struct QueuePromotion<T> {
    pub expired: Vec<T>,
    pub ticket_exhausted: Vec<T>,
    pub scheduled: Option<ScheduledInvoke>,
}

#[derive(Debug)]
pub enum QueueAdmission<T> {
    Start(ScheduledInvoke),
    Queued,
    Expired(T),
    Full(T),
    TicketExhausted(T),
}

pub struct PerTaskInvokeQueue<T> {
    queue_id: u64,
    next_schedule_id: u64,
    scheduled: Option<ScheduledPayload<T>>,
    active: bool,
    waiting: VecDeque<PendingInvoke<T>>,
    counters: Option<Arc<HostCounters>>,
}

impl<T> PerTaskInvokeQueue<T> {
    pub fn new() -> Self {
        let queue_id = NEXT_QUEUE_ID
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .expect("invoke queue identity space exhausted");
        Self {
            queue_id,
            next_schedule_id: 1,
            scheduled: None,
            active: false,
            waiting: VecDeque::with_capacity(MAX_WAITING_PER_TASK),
            counters: None,
        }
    }

    fn ticket(&mut self) -> Option<ScheduledInvoke> {
        let next = self.next_schedule_id.checked_add(1)?;
        let ticket = ScheduledInvoke {
            queue_id: self.queue_id,
            schedule_id: self.next_schedule_id,
        };
        self.next_schedule_id = next;
        Some(ticket)
    }

    fn schedule(&mut self, pending: PendingInvoke<T>) -> Result<ScheduledInvoke, T> {
        let Some(ticket) = self.ticket() else {
            return Err(pending.value);
        };
        self.scheduled = Some(ScheduledPayload { ticket, pending });
        Ok(ticket)
    }

    pub fn admit(
        &mut self,
        value: T,
        caller_deadline: Instant,
        now: Instant,
        may_schedule: bool,
    ) -> QueueAdmission<T> {
        if caller_deadline <= now {
            return QueueAdmission::Expired(value);
        }
        let pending = PendingInvoke {
            value,
            caller_deadline,
        };
        if may_schedule && !self.active && self.scheduled.is_none() && self.waiting.is_empty() {
            return match self.schedule(pending) {
                Ok(ticket) => QueueAdmission::Start(ticket),
                Err(value) => QueueAdmission::TicketExhausted(value),
            };
        }
        if self.waiting.len() >= MAX_WAITING_PER_TASK {
            return QueueAdmission::Full(pending.value);
        }
        self.waiting.push_back(pending);
        if let Some(counters) = &self.counters {
            counters.enqueue();
        }
        QueueAdmission::Queued
    }

    pub fn promote_next(&mut self, now: Instant) -> QueuePromotion<T> {
        let mut promotion = QueuePromotion {
            expired: Vec::new(),
            ticket_exhausted: Vec::new(),
            scheduled: None,
        };
        if self.active || self.scheduled.is_some() {
            return promotion;
        }
        while let Some(pending) = self.waiting.pop_front() {
            if let Some(counters) = &self.counters {
                counters.dequeue(1);
            }
            if pending.caller_deadline <= now {
                promotion.expired.push(pending.value);
                continue;
            }
            match self.schedule(pending) {
                Ok(ticket) => {
                    promotion.scheduled = Some(ticket);
                    break;
                }
                Err(value) => promotion.ticket_exhausted.push(value),
            }
        }
        promotion
    }

    /// Begins an exactly-matching scheduled operation only if `enter` commits
    /// the owner-thread execution boundary. The callback runs while the
    /// scheduled payload is still owned by this queue. A rejected entry keeps
    /// the payload attached to the returned outcome so the caller can publish
    /// the right result after releasing scheduler/lifecycle locks.
    pub fn begin_with_entry(
        &mut self,
        scheduled: ScheduledInvoke,
        actual_start: Instant,
        enter: impl FnOnce(&PendingInvoke<T>) -> bool,
    ) -> BeginOutcome<T> {
        let matches = self.scheduled.as_ref().is_some_and(|entry| {
            entry.ticket.queue_id == scheduled.queue_id
                && entry.ticket.schedule_id == scheduled.schedule_id
                && scheduled.queue_id == self.queue_id
        });
        if !matches {
            return BeginOutcome::Cancelled;
        }
        let expired = self
            .scheduled
            .as_ref()
            .is_some_and(|entry| entry.pending.caller_deadline <= actual_start);
        if expired {
            let entry = self
                .scheduled
                .take()
                .expect("matching scheduled entry exists");
            return BeginOutcome::Expired(entry.pending.value);
        }
        let entered = {
            let entry = self
                .scheduled
                .as_ref()
                .expect("matching scheduled entry exists");
            enter(&entry.pending)
        };
        let entry = self
            .scheduled
            .take()
            .expect("matching scheduled entry exists");
        if !entered {
            return BeginOutcome::NotEntered(entry.pending);
        }
        self.active = true;
        BeginOutcome::Started(entry.pending)
    }

    pub fn expire(&mut self, now: Instant) -> Vec<T> {
        let mut expired = Vec::new();
        if self
            .scheduled
            .as_ref()
            .is_some_and(|entry| entry.pending.caller_deadline <= now)
        {
            expired.push(
                self.scheduled
                    .take()
                    .expect("scheduled entry exists")
                    .pending
                    .value,
            );
        }
        let waiting = self.waiting.len();
        let mut retained = VecDeque::with_capacity(MAX_WAITING_PER_TASK);
        while let Some(pending) = self.waiting.pop_front() {
            if pending.caller_deadline <= now {
                expired.push(pending.value);
            } else {
                retained.push_back(pending);
            }
        }
        self.waiting = retained;
        if let Some(counters) = &self.counters {
            counters.dequeue(waiting - self.waiting.len());
        }
        expired
    }

    /// Takes out the waiting work `of` names; the rest keeps its order.
    pub fn cancel_waiting(&mut self, of: impl Fn(&T) -> bool) -> Vec<T> {
        let mut cancelled = Vec::new();
        for _ in 0..self.waiting.len() {
            let Some(pending) = self.waiting.pop_front() else {
                break;
            };
            if of(&pending.value) {
                cancelled.push(pending.value);
            } else {
                self.waiting.push_back(pending);
            }
        }
        if let Some(counters) = &self.counters {
            counters.dequeue(cancelled.len());
        }
        cancelled
    }

    fn is_reclaimable(&self) -> bool {
        !self.active && self.scheduled.is_none() && self.waiting.is_empty()
    }

    pub fn finish(&mut self, now: Instant) -> Vec<T> {
        self.active = false;
        self.expire(now)
    }

    pub fn waiting_len(&self) -> usize {
        self.waiting.len()
    }

    pub fn is_active(&self) -> bool {
        self.active
    }

    pub fn is_scheduled(&self) -> bool {
        self.scheduled.is_some()
    }
}

impl<T> Drop for PerTaskInvokeQueue<T> {
    fn drop(&mut self) {
        if let Some(counters) = &self.counters {
            counters.dequeue(self.waiting.len());
        }
    }
}

impl<T> Default for PerTaskInvokeQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
pub enum WorkerQueueAdmission<T> {
    Start {
        key: TaskKey,
        scheduled: ScheduledInvoke,
    },
    Queued,
    Expired {
        value: T,
    },
    Full {
        value: T,
    },
    TicketExhausted {
        value: T,
    },
}

#[derive(Debug)]
pub struct WorkerPromotion<T> {
    pub expired: Vec<(TaskKey, T)>,
    pub ticket_exhausted: Vec<(TaskKey, T)>,
    pub scheduled: Option<(TaskKey, ScheduledInvoke)>,
}

pub struct WorkerInvokeQueue<T> {
    queues: HashMap<TaskKey, PerTaskInvokeQueue<T>>,
    ready: VecDeque<TaskKey>,
    ready_set: HashSet<TaskKey>,
    scheduled: Option<(TaskKey, ScheduledInvoke)>,
    active: Option<(TaskKey, ScheduledInvoke)>,
    counters: Option<Arc<HostCounters>>,
}

impl<T> WorkerInvokeQueue<T> {
    pub(super) fn new_with_counters(counters: Option<Arc<HostCounters>>) -> Self {
        Self {
            queues: HashMap::new(),
            ready: VecDeque::new(),
            ready_set: HashSet::new(),
            scheduled: None,
            active: None,
            counters,
        }
    }

    pub fn admit(
        &mut self,
        key: TaskKey,
        value: T,
        caller_deadline: Instant,
        now: Instant,
    ) -> WorkerQueueAdmission<T> {
        let queue = self.queues.entry(key.clone()).or_insert_with(|| {
            let mut queue = PerTaskInvokeQueue::new();
            queue.counters.clone_from(&self.counters);
            queue
        });
        let may_schedule = self.active.is_none()
            && self.scheduled.is_none()
            && self.ready.is_empty()
            && !queue.is_active()
            && !queue.is_scheduled();
        match queue.admit(value, caller_deadline, now, may_schedule) {
            QueueAdmission::Start(scheduled) => {
                self.scheduled = Some((key.clone(), scheduled));
                WorkerQueueAdmission::Start { key, scheduled }
            }
            QueueAdmission::Queued => {
                self.enqueue_ready(key);
                WorkerQueueAdmission::Queued
            }
            QueueAdmission::Expired(value) => WorkerQueueAdmission::Expired { value },
            QueueAdmission::Full(value) => WorkerQueueAdmission::Full { value },
            QueueAdmission::TicketExhausted(value) => {
                WorkerQueueAdmission::TicketExhausted { value }
            }
        }
    }

    fn enqueue_ready(&mut self, key: TaskKey) {
        if self.ready_set.insert(key.clone()) {
            self.ready.push_back(key);
        }
    }

    pub fn begin_with_entry(
        &mut self,
        key: &TaskKey,
        scheduled: ScheduledInvoke,
        actual_start: Instant,
        enter: impl FnOnce(&PendingInvoke<T>) -> bool,
    ) -> BeginOutcome<T> {
        let exact_reservation = self
            .scheduled
            .as_ref()
            .is_some_and(|(scheduled_key, ticket)| scheduled_key == key && *ticket == scheduled);
        if !exact_reservation || self.active.is_some() {
            return BeginOutcome::Cancelled;
        }
        let Some(queue) = self.queues.get_mut(key) else {
            return BeginOutcome::Cancelled;
        };
        let outcome = queue.begin_with_entry(scheduled, actual_start, enter);
        if matches!(outcome, BeginOutcome::Cancelled) {
            // A stale command is not authority to release a replacement
            // reservation for the same task key.
            return outcome;
        }
        self.scheduled = None;
        if matches!(outcome, BeginOutcome::Started(_)) {
            self.active = Some((key.clone(), scheduled));
        } else if self
            .queues
            .get(key)
            .is_some_and(|queue| queue.waiting_len() > 0)
        {
            self.enqueue_ready(key.clone());
        }
        outcome
    }

    pub(crate) fn cancel_scheduled(
        &mut self,
        key: &TaskKey,
        scheduled: ScheduledInvoke,
    ) -> Option<T> {
        let exact_reservation = self
            .scheduled
            .as_ref()
            .is_some_and(|(scheduled_key, ticket)| scheduled_key == key && *ticket == scheduled);
        if !exact_reservation {
            return None;
        }
        let queue = self.queues.get_mut(key)?;
        let matches = queue
            .scheduled
            .as_ref()
            .is_some_and(|entry| entry.ticket == scheduled && scheduled.queue_id == queue.queue_id);
        if !matches {
            return None;
        }
        let pending = queue.scheduled.take()?.pending;
        self.scheduled = None;
        if self
            .queues
            .get(key)
            .is_some_and(|queue| queue.waiting_len() > 0)
        {
            self.enqueue_ready(key.clone());
        }
        Some(pending.value)
    }

    pub fn finish(&mut self, key: &TaskKey, scheduled: ScheduledInvoke, now: Instant) -> Vec<T> {
        let exact_reservation = self
            .active
            .as_ref()
            .is_some_and(|(active_key, ticket)| active_key == key && *ticket == scheduled);
        if !exact_reservation {
            return Vec::new();
        }
        self.active = None;
        let expired = self
            .queues
            .get_mut(key)
            .map(|queue| queue.finish(now))
            .unwrap_or_default();
        if self
            .queues
            .get(key)
            .is_some_and(|queue| queue.waiting_len() > 0)
        {
            self.enqueue_ready(key.clone());
        }
        expired
    }

    pub fn start_next_for_worker(&mut self, now: Instant) -> WorkerPromotion<T> {
        let mut promotion = WorkerPromotion {
            expired: Vec::new(),
            ticket_exhausted: Vec::new(),
            scheduled: None,
        };
        if self.active.is_some() || self.scheduled.is_some() {
            return promotion;
        }
        while let Some(key) = self.ready.pop_front() {
            self.ready_set.remove(&key);
            let Some(queue) = self.queues.get_mut(&key) else {
                continue;
            };
            let next = queue.promote_next(now);
            promotion
                .expired
                .extend(next.expired.into_iter().map(|value| (key.clone(), value)));
            promotion.ticket_exhausted.extend(
                next.ticket_exhausted
                    .into_iter()
                    .map(|value| (key.clone(), value)),
            );
            if let Some(scheduled) = next.scheduled {
                self.scheduled = Some((key.clone(), scheduled));
                promotion.scheduled = Some((key, scheduled));
                break;
            }
        }
        promotion
    }

    pub fn expire(&mut self, now: Instant) -> Vec<(TaskKey, T)> {
        let mut expired = Vec::new();
        for (key, queue) in &mut self.queues {
            expired.extend(
                queue
                    .expire(now)
                    .into_iter()
                    .map(|value| (key.clone(), value)),
            );
        }
        if self.scheduled.as_ref().is_some_and(|(key, _)| {
            self.queues
                .get(key)
                .is_none_or(|queue| !queue.is_scheduled())
        }) {
            let (key, _) = self
                .scheduled
                .take()
                .expect("scheduled reservation checked above");
            if self
                .queues
                .get(&key)
                .is_some_and(|queue| queue.waiting_len() > 0 && !queue.is_active())
            {
                self.enqueue_ready(key);
            }
        }
        expired
    }

    /// Whether the task has accepted work that may still enter: scheduled to
    /// the worker or waiting. The task's running work is not counted.
    pub fn has_unentered(&self, key: &TaskKey) -> bool {
        self.queues
            .get(key)
            .is_some_and(|queue| queue.scheduled.is_some() || !queue.waiting.is_empty())
    }

    /// The task's work that has not entered and that `of` names: its
    /// reservation scheduled to the worker but not begun (the worker then
    /// finds its command cancelled) and its waiting work. Whether the
    /// worker's reservation was freed is returned with it: other work may be
    /// scheduled then.
    pub fn cancel_not_entered(
        &mut self,
        key: &TaskKey,
        of: impl Fn(&T) -> bool,
    ) -> (Vec<T>, bool) {
        let mut cancelled = Vec::new();
        let scheduled = self
            .queues
            .get(key)
            .and_then(|queue| queue.scheduled.as_ref())
            .filter(|entry| of(&entry.pending.value))
            .map(|entry| entry.ticket);
        let freed = scheduled
            .and_then(|ticket| self.cancel_scheduled(key, ticket))
            .map(|value| cancelled.push(value))
            .is_some();
        cancelled.extend(self.cancel_waiting(key, of));
        (cancelled, freed)
    }

    /// Takes out the task's waiting work `of` names. A task with work left keeps its place among
    /// the ready ones.
    pub fn cancel_waiting(&mut self, key: &TaskKey, of: impl Fn(&T) -> bool) -> Vec<T> {
        let Some(queue) = self.queues.get_mut(key) else {
            return Vec::new();
        };
        let cancelled = queue.cancel_waiting(of);
        if queue.waiting_len() == 0 {
            self.ready.retain(|ready| ready != key);
            self.ready_set.remove(key);
        }
        cancelled
    }

    pub fn remove_task_if_idle(&mut self, key: &TaskKey) -> bool {
        let is_active = self
            .active
            .as_ref()
            .is_some_and(|(active_key, _)| active_key == key);
        let is_scheduled = self
            .scheduled
            .as_ref()
            .is_some_and(|(scheduled_key, _)| scheduled_key == key);
        if is_active || is_scheduled {
            return false;
        }
        let reclaimable = self
            .queues
            .get(key)
            .map(|queue| queue.is_reclaimable())
            .unwrap_or(true);
        if !reclaimable {
            return false;
        }
        self.queues.remove(key);
        self.ready.retain(|ready| ready != key);
        self.ready_set.remove(key);
        true
    }

    pub fn is_active(&self, key: &TaskKey) -> bool {
        self.active
            .as_ref()
            .is_some_and(|(active_key, _)| active_key == key)
    }
}
