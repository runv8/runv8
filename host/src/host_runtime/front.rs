//! The calls of the requests the Host accepted itself (`net/front.rs`). Such a call goes through
//! the same queue as an Invoke of the Manager's connection; its answer comes back to the net
//! thread, which drives it: entry deadline, completion. A caller that leaves takes its call
//! back as it goes (`Answering`). A call goes to the task the Manager's word names as it is
//! admitted (`Grant`), and to none once the Host is shut.

use std::any::Any;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::os::fd::{AsRawFd, OwnedFd};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak, mpsc};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use ::tokio::sync::{Notify, oneshot};
use ::tokio::task::spawn_local;
use ::tokio::time::sleep_until;
use runv8_host::TaskKey;

use super::{
    CallerWake, Host, InvokeAdmissionError, InvokeOutput, InvokeTicket, Registry, WorkerReply,
    worker_unavailable,
};
use crate::deadline::ExecutionStartGate;
use crate::diag_log::{Emitter, HostCounters};
use crate::host_runtime::room::Seats;
use crate::times;

/// Set on the sequence of a call the Host admitted for a connection of its own, so that the
/// Manager, which keeps no record of it, can take the receipt that names it.
const HOST_SEQUENCE: u64 = 1 << 63;

/// The words the Manager writes for this Host and this Host only reads, mapped to read. Word 0
/// is the ban; each further one names the task that takes a Pod's requests, by its
/// `CreateSequence`, or holds 0.
#[derive(Clone, Copy)]
pub(crate) struct Grants(&'static [AtomicU64]);

impl Grants {
    /// Maps the table of the descriptor, for the life of the process. The descriptor itself
    /// may be closed after.
    pub(crate) fn map(fd: &OwnedFd) -> Option<Self> {
        // SAFETY: F_GET_SEALS only reads of a descriptor we hold.
        let seals = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GET_SEALS) };
        // A table that could shrink would fault a read.
        if seals < 0 || seals & libc::F_SEAL_SHRINK == 0 {
            return None;
        }
        // SAFETY: a zeroed stat is valid, and writable for the call.
        let mut status: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: as above.
        if unsafe { libc::fstat(fd.as_raw_fd(), &mut status) } != 0 {
            return None;
        }
        let size = usize::try_from(status.st_size).ok()?;
        if size < size_of::<u64>() || size % size_of::<u64>() != 0 {
            return None;
        }
        // SAFETY: a new mapping, at an address the kernel chooses, of a descriptor we hold.
        let mapped = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                libc::PROT_READ,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        if mapped == libc::MAP_FAILED {
            return None;
        }
        // SAFETY: the mapping is `size` readable bytes, aligned to a page, never unmapped, and
        // the sealed size cannot shrink under it, so the slice lives for the process. The pages
        // are read-only here. The documentation of `std::sync::atomic` ("Atomic accesses to
        // read-only memory", Rust 1.100) says that atomic accesses on read-only memory are in
        // general undefined behavior, and excepts loads with `Ordering::Relaxed` of at most 8
        // bytes on x86_64 and aarch64; an acquire is that load followed by an acquire fence.
        // Nothing else is ever done with these atomics: the slice is private to `Grants`, whose
        // one access is such a load. `AtomicU64::from_ptr` is not used, as it asks for a
        // pointer that is valid for writes too. The other writer is the Manager, in its own
        // process, with atomic stores of the same 8 bytes.
        let words = unsafe {
            std::slice::from_raw_parts(mapped.cast::<AtomicU64>(), size / size_of::<u64>())
        };
        Some(Self(words))
    }

    fn load(&self, index: usize) -> u64 {
        let value = self
            .0
            .get(index)
            .map_or(0, |word| word.load(Ordering::Relaxed));
        fence(Ordering::Acquire);
        value
    }
}

/// What one Pod's requests are admitted by: its word, and whose tasks the word's numbers are.
pub(crate) struct Grant {
    pub(crate) grants: Grants,
    pub(crate) slot: u32,
    pub(crate) boot_id: String,
    pub(crate) owner_session: String,
    /// The Pod's sandbox, for the records.
    pub(crate) sandbox: Arc<str>,
}

impl Grant {
    /// The `CreateSequence` the word names, when it names one and nothing is banned. The word
    /// is read before the ban: one written after a ban is read with the ban in place.
    fn named(&self) -> Option<u64> {
        let named = self.grants.load(self.slot as usize);
        let banned = self.grants.load(0);
        (self.slot != 0 && named != 0 && banned == 0).then_some(named)
    }

    /// Whether the key is that of the owner's task of the number. An owner never gives a number
    /// to two tasks.
    fn is(&self, key: &TaskKey, sequence: u64) -> bool {
        let generation = &key.generation;
        // The owners of a shared Host give the same numbers, under the same BootID: the
        // OwnerSession is what tells their tasks apart.
        generation.create_sequence == sequence
            && generation.owner_session == self.owner_session
            && generation.boot_id == self.boot_id
    }
}

/// How a worker tells the net thread that a call has its answer, and the net thread a worker
/// that the call's caller has left.
#[derive(Default)]
pub(crate) struct FrontWake {
    answered: Notify,
    /// Set once, and only in a hold of `entry`.
    gone: AtomicBool,
    /// A later turn of the call is entered in a hold of it (`stays`): none is entered once
    /// the caller has left.
    entry: Mutex<()>,
}

impl FrontWake {
    pub(super) fn wake(&self) {
        // Keeps one permit when nobody waits yet.
        self.answered.notify_one();
    }

    pub(super) fn gone(&self) -> bool {
        self.gone.load(Ordering::Acquire)
    }

    /// Keeps the caller from leaving for as long as what it returns is held.
    pub(super) fn stays(&self) -> MutexGuard<'_, ()> {
        self.entry.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn leave(&self) {
        let _entry = self.stays();
        self.gone.store(true, Ordering::Release);
    }
}

/// The answer of a call: the output, or the Host's error code.
pub(crate) struct Answered {
    pub(crate) result: Result<InvokeOutput, &'static str>,
    /// The room the output takes until it is written.
    pub(crate) held: Option<Box<dyn Any + Send>>,
}

impl Host {
    /// Admits a call of a request the Host accepted itself, all in one hold of the lifecycle
    /// lock: that the Host is not shut and the word names a task, that task and its room, and
    /// then its state and limits. A refusal that comes once the task is known, and that has no
    /// record yet, is recorded after the hold.
    fn admit_front_invoke<S>(
        &self,
        grant: &Grant,
        input_json: String,
        seat: impl FnOnce(&Arc<Seats>, &TaskKey) -> Option<S>,
        deadline: Instant,
        sequence: u64,
        wake: Option<CallerWake>,
    ) -> Result<(InvokeTicket, S), &'static str> {
        let diagnostic = self
            .diagnostics
            .as_ref()
            .map(|log| log.invocation(&format!("front-{}", sequence & !HOST_SEQUENCE)));
        let mut registry = self.registry();
        let named = grant
            .named()
            .filter(|_| !self.shut.load(Ordering::SeqCst))
            .ok_or("task_busy")?;
        // Looked for again for the record of a refusal, so that an admission copies no key for it.
        let find = |registry: &Registry| {
            registry
                .tasks
                .keys()
                .find(|key| grant.is(key, named))
                .cloned()
        };
        let key = find(&registry).ok_or("unknown_task")?;
        if registry.apply_prepare_result(&key) {
            return Err("unknown_task");
        }
        let code = match self.admit_invoke(
            &mut registry,
            key,
            input_json,
            seat,
            deadline,
            sequence,
            diagnostic,
            wake,
        ) {
            Ok(admitted) => return Ok(admitted),
            Err(InvokeAdmissionError::Rejected(error)) => return Err(error.code),
            Err(InvokeAdmissionError::Host(error)) => error.code,
            Err(InvokeAdmissionError::QueueExpired(_)) => "queue_deadline_exceeded",
        };
        let key = find(&registry);
        drop(registry);
        if let (Some(log), Some(key)) = (&self.diagnostics, key) {
            log.answered(
                &grant.sandbox,
                &key,
                sequence & !HOST_SEQUENCE,
                Some(code),
                // Since the call began, its entry time before its deadline.
                (deadline - times::get().entry_deadline).elapsed(),
            );
        }
        Err(code)
    }
}

#[derive(Clone)]
pub(crate) struct FrontHost(Weak<Host>);

impl FrontHost {
    pub(super) fn new(host: Weak<Host>) -> Self {
        Self(host)
    }

    /// `Host::shut`.
    pub(crate) fn shut(&self) {
        if let Some(host) = self.0.upgrade() {
            host.shut();
        }
    }

    pub(crate) fn is_shut(&self) -> bool {
        self.0
            .upgrade()
            .is_none_or(|host| host.shut.load(Ordering::SeqCst))
    }

    /// Records that a Pod's socket could not be accepted on; whether the record was queued.
    pub(crate) fn accept_failed(&self, sandbox: &Arc<str>, code: i32, count: u64) -> bool {
        self.0.upgrade().is_some_and(|host| {
            host.diagnostics
                .as_ref()
                .is_some_and(|log| log.accept_failed(sandbox, code, count))
        })
    }

    /// The log of a Host that records.
    pub(crate) fn diagnostics(&self) -> Option<Emitter> {
        self.0.upgrade()?.diagnostics.clone()
    }

    /// The counters of `host.summary`, of a Host that reports.
    pub(crate) fn counters(&self) -> Option<Arc<HostCounters>> {
        let host = self.0.upgrade()?;
        host.diagnostics
            .as_ref()
            .map(|log| Arc::clone(log.counters()))
    }

    /// Starts a call, on the net thread, of the task the Pod's word names now. `seat` takes the
    /// call's room among that task's in the Host's seats, or refuses it; what it gives is
    /// dropped once the call is complete. The call is kept in `calls` until it is finished.
    /// Dropping what is returned before the answer has come says that the caller has left.
    pub(crate) fn call<S: Any>(
        &self,
        calls: &Rc<Calls>,
        grant: &Grant,
        input_json: String,
        seat: impl FnOnce(&Arc<Seats>, &TaskKey) -> Option<S>,
    ) -> Result<Answering, &'static str> {
        static SEQUENCE: AtomicU64 = AtomicU64::new(1);
        let host = self.0.upgrade().ok_or("worker_unavailable")?;
        let sequence = HOST_SEQUENCE | SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let deadline = Instant::now() + times::get().entry_deadline;
        let wake = Arc::new(FrontWake::default());
        let (ticket, seat) = host.admit_front_invoke(
            grant,
            input_json,
            seat,
            deadline,
            sequence,
            Some(CallerWake::Front(Arc::clone(&wake))),
        )?;
        let (sender, receiver) = oneshot::channel();
        let answering = Answering {
            answer: receiver,
            caller: Some(Caller {
                host: Weak::clone(&self.0),
                wake: Arc::clone(&wake),
                gate: Arc::clone(&ticket.gate),
                worker_id: ticket.worker_id,
            }),
        };
        // Kept in the step that admitted it: there is no moment in which the call holds its
        // seat and a Check cannot see it. The Host is not held by it: it outlives this
        // thread's work only by the workers.
        let call = calls.keep(
            (deadline, sequence),
            Open {
                host: Weak::clone(&self.0),
                ticket,
                out: sender,
                sandbox: Arc::clone(&grant.sandbox),
                seat: Box::new(seat),
            },
        );
        spawn_local(drive(Rc::clone(calls), call, wake));
        Ok(answering)
    }
}

/// The calls the net thread has admitted and not finished, by entry deadline and call number:
/// the oldest first. The net thread's own, so no lock.
#[derive(Default)]
pub(crate) struct Calls(RefCell<BTreeMap<(Instant, u64), Rc<Call>>>);

/// One call, from its admission until it is finished.
struct Call {
    /// Its entry deadline and number.
    at: (Instant, u64),
    /// What it holds, taken out once, by whichever finishes it.
    open: RefCell<Option<Open>>,
}

/// What a call holds until it is finished.
struct Open {
    host: Weak<Host>,
    ticket: InvokeTicket,
    /// The way out to the client.
    out: oneshot::Sender<Answered>,
    /// Its Pod's, for the record of how it ended.
    sandbox: Arc<str>,
    /// The call's room among its task's.
    seat: Box<dyn Any>,
}

impl Open {
    /// The reply its worker has sent.
    fn sent(&self) -> Option<WorkerReply> {
        match self.ticket.response.try_recv() {
            Ok(reply) => Some(reply),
            Err(mpsc::TryRecvError::Disconnected) => {
                Some(WorkerReply::plain(Err(worker_unavailable())))
            }
            Err(mpsc::TryRecvError::Empty) => None,
        }
    }

    /// The reply the call can be finished with now: its worker's, or, past its entry deadline,
    /// the expiry of a call that has not entered and from here on never will.
    fn reply(&self, deadline: Instant) -> Option<WorkerReply> {
        if let Some(reply) = self.sent() {
            return Some(reply);
        }
        let now = Instant::now();
        if now < deadline {
            return None;
        }
        if self.ticket.gate.cancel_before_entry() {
            if let Some(host) = self.host.upgrade() {
                host.expire_queued_invokes(self.ticket.worker_id, now);
            }
            return Some(WorkerReply::queued_expiry(now));
        }
        // A worker can reply, and an End mark the gate, between the look above and the refusal:
        // this look is the moment of the judgement.
        self.sent()
    }

    /// Records how the call ended. One that ended because its caller left, before it entered or
    /// while it waited, has not failed.
    fn record(&self, host: &Host, reply: &WorkerReply, admitted: Instant) {
        let Some(log) = &host.diagnostics else {
            return;
        };
        if self.ticket.gate.ended_by_leaving() {
            return;
        }
        log.answered(
            &self.sandbox,
            &self.ticket.key,
            self.ticket.invoke_sequence & !HOST_SEQUENCE,
            reply.result.as_ref().err().map(|error| error.code),
            admitted.elapsed(),
        );
    }

    /// All that is left of a call that has its reply.
    fn complete(self, mut reply: WorkerReply, entry_deadline: Instant) {
        let Some(host) = self.host.upgrade() else {
            return;
        };
        self.record(&host, &reply, entry_deadline - times::get().entry_deadline);
        let held = reply.held.take();
        let ended_task = reply.receipt.is_some();
        let result = host
            .complete_invoke(self.ticket, reply)
            .map_err(|error| error.code);
        if ended_task {
            // No answer on the Manager's connection carries this receipt: it goes on its own.
            host.ack_wake.notify();
        }
        let _ = self.out.send(Answered {
            result,
            held: held.map(|held| Box::new(held) as Box<dyn Any + Send>),
        });
        drop(self.seat);
    }
}

impl Calls {
    fn keep(&self, at: (Instant, u64), open: Open) -> Rc<Call> {
        let call = Rc::new(Call {
            at,
            open: RefCell::new(Some(open)),
        });
        self.0.borrow_mut().insert(at, Rc::clone(&call));
        call
    }

    /// The one way a call is finished, by `drive` or by a Check: true once it is, by this or
    /// before, false while it has nothing to be finished with. It runs nothing that comes back
    /// to these calls.
    fn finish(&self, call: &Call) -> bool {
        let Some(open) = call.open.borrow_mut().take() else {
            return true;
        };
        let Some(reply) = open.reply(call.at.0) else {
            *call.open.borrow_mut() = Some(open);
            return false;
        };
        self.0.borrow_mut().remove(&call.at);
        open.complete(reply, call.at.0);
        true
    }

    /// Finishes, the oldest first, the calls `grace` past their entry deadline, and says
    /// whether one could not be: it is owed its worker's reply.
    pub(crate) fn overdue(&self, grace: Duration) -> bool {
        loop {
            let oldest = self.0.borrow().values().next().cloned();
            let Some(call) = oldest else {
                return false;
            };
            if call
                .at
                .0
                .checked_add(grace)
                .is_none_or(|due| Instant::now() < due)
            {
                return false;
            }
            if !self.finish(&call) {
                return true;
            }
        }
    }
}

/// A call's answer, as its caller waits for it. Dropped with no answer taken from it, it takes
/// the call back: a call not entered never enters, and one that waits enters no further turn.
/// JavaScript that is running goes on, and is not waited for.
pub(crate) struct Answering {
    answer: oneshot::Receiver<Answered>,
    /// None once the answer has been taken: nothing is left to take back.
    caller: Option<Caller>,
}

/// What takes a call back.
struct Caller {
    host: Weak<Host>,
    wake: Arc<FrontWake>,
    gate: Arc<ExecutionStartGate>,
    worker_id: u16,
}

impl Future for Answering {
    type Output = Result<Answered, oneshot::error::RecvError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let polled = Pin::new(&mut self.answer).poll(cx);
        if polled.is_ready() {
            self.caller = None;
        }
        polled
    }
}

impl Drop for Answering {
    fn drop(&mut self) {
        // The net thread drops it, with the request or with its connection's task (so before
        // that connection is counted off), holding no lock of the Host's: none is retaken here.
        let Some(caller) = self.caller.take() else {
            return;
        };
        caller.wake.leave();
        // From here on the call has entered or never does. For one that never does there is
        // nothing to wake its worker for.
        caller.gate.cancel_for_leaving();
        if !caller.gate.has_entered() {
            return;
        }
        // One that waits is let go of at its worker's next turn.
        if let Some(sender) = caller
            .host
            .upgrade()
            .as_ref()
            .and_then(|host| host.workers.get(usize::from(caller.worker_id)))
        {
            sender.nudge();
        }
    }
}

/// Finishes a call at whichever of its events finds it can be: its worker's wake, and its entry
/// deadline. Every admitted call is finished once, whether or not its caller is still there.
async fn drive(calls: Rc<Calls>, call: Rc<Call>, wake: Arc<FrontWake>) {
    let mut due = pin!(sleep_until(call.at.0.into()));
    let mut passed = false;
    while !calls.finish(&call) {
        let mut answered = pin!(wake.answered.notified());
        poll_fn(|cx| {
            if answered.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            if !passed && due.as_mut().poll(cx).is_ready() {
                passed = true;
                return Poll::Ready(());
            }
            Poll::Pending
        })
        .await;
    }
}
