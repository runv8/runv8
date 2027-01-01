//! The turns of calls, and the calls whose `fetch` has not settled.
//!
//! Such a call is held by its worker, which runs its timers as further turns, and leaves only to
//! be answered. It has given back its place in the worker's scheduler, so other calls run
//! meanwhile. Every turn ends the same way: what each call of the task has come to is decided in
//! one hold of the lifecycle lock, and the answers go out after it.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use super::room::{Room, TaskRoom};
use super::{
    CallerWake, Host, HostError, QueuedInvoke, SharedDestroyLane, SharedInvokeQueue,
    SharedRegistry, SharedTerminalReceipts, TaskPhase, WorkerReply, active_timeout_publication,
    emit_console_logs, host_error_from_engine, internal_worker_error, record_worker_terminal_acks,
    reserve_if_over, worker_unavailable,
};
use crate::deadline::ExecutionStartGate;
use crate::diag_log::CompletedInvoke;
use crate::log_queue::LogQueue;
use crate::net;
use crate::reason;
use crate::times;
use crate::worker::{TurnInput, Turned, Worker};
use crate::workers::{Answer, NextTimer, Output, Own, Ran};
use runv8_host::wire::TerminationMode;
use runv8_host::{EngineError, TaskKey};

const NO_ROOM: &str = "the answers its Host has not sent yet leave no room for it";

/// What a worker shares with the Host.
pub(super) struct WorkerShared {
    pub(super) worker_id: u16,
    pub(super) registry: SharedRegistry,
    pub(super) invoke_queue: SharedInvokeQueue,
    pub(super) terminal_receipts: SharedTerminalReceipts,
    pub(super) destroy_lane: SharedDestroyLane,
    pub(super) log_sink: Arc<LogQueue>,
    /// The room for answers not yet written, one for all workers.
    pub(super) answer_room: Arc<Room>,
    /// The Host, to schedule the next call. Weak: the Host holds this worker's sender, and a
    /// worker that held the Host would never see its channel close.
    pub(super) host: Arc<OnceLock<Weak<Host>>>,
}

struct Waiting {
    /// The call's number in its isolate.
    number: u64,
    work: QueuedInvoke,
    entered: Instant,
    /// The running time of the turns it owns.
    used: Duration,
    next: Option<NextTimer>,
    body_ready: Option<Instant>,
}

/// When a call that entered at `entered` has waited too long.
pub(super) fn answer_by(entered: Instant) -> Instant {
    entered + times::get().wait_time
}

/// Why such a call failed, with the time it had: in seconds where it is whole ones.
fn wait_exceeded() -> String {
    let wait = times::get().wait_time;
    let (count, unit) = if wait.subsec_millis() == 0 {
        (u128::from(wait.as_secs()), "s")
    } else {
        (wait.as_millis(), "ms")
    };
    format!("it did not answer within {count} {unit}")
}

impl Waiting {
    fn deadline(&self) -> Instant {
        answer_by(self.entered)
    }

    fn connection_closed(&self) -> bool {
        self.work
            .wake
            .as_ref()
            .is_some_and(CallerWake::reader_ended)
    }

    fn overdue(&self, now: Instant) -> bool {
        self.connection_closed() || now >= self.deadline()
    }

    /// Why a call that stops waiting now, without an answer, does.
    fn unanswered(&self, killed: bool, now: Instant) -> Unanswered {
        if killed {
            Unanswered::Terminating
        } else if now >= self.deadline() {
            Unanswered::TooLong
        } else {
            Unanswered::ConnectionClosed
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Unanswered {
    Terminating,
    TooLong,
    ConnectionClosed,
}

impl Unanswered {
    fn error(self) -> HostError {
        match self {
            Self::Terminating => terminating(),
            Self::TooLong => HostError {
                code: "invoke_wait_exceeded",
                message: "invoke was not answered within the time it may wait",
            },
            Self::ConnectionClosed => worker_unavailable(),
        }
    }
}

fn terminating() -> HostError {
    HostError {
        code: "task_terminating",
        message: "task was destroyed before the invoke was answered",
    }
}

/// A worker's waiting calls, by task. Empty, it has allocated nothing.
#[derive(Default)]
pub(super) struct WaitingCalls(HashMap<TaskKey, TaskWaiting>);

#[derive(Default)]
struct TaskWaiting {
    calls: Vec<Waiting>,
    /// The boundary of an abort timer's ties once a timer at that time has entered.
    abort_tie: Option<Instant>,
}

struct DueTimer {
    key: TaskKey,
    number: u64,
    at: Instant,
    abort_tie: Option<Instant>,
}

impl WaitingCalls {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The next timer, response body turn, or waiting deadline.
    pub(super) fn until(&self) -> Option<Instant> {
        self.0
            .values()
            .flat_map(|task| &task.calls)
            .map(|call| {
                call.next
                    .map(|next| next.at)
                    .into_iter()
                    .chain(call.body_ready)
                    .fold(call.deadline(), Instant::min)
            })
            .min()
    }

    fn abort_boundary(&self, key: &TaskKey) -> Option<Instant> {
        let task = self.0.get(key)?;
        task.calls
            .iter()
            .filter_map(|call| call.next?.abort)
            .chain(task.abort_tie)
            .min()
    }

    fn retain_abort_tie(&mut self, key: &TaskKey, started: Option<Instant>) {
        if let Some(task) = self.0.get_mut(key) {
            task.abort_tie = started.or(task.abort_tie).filter(|at| {
                task.calls
                    .iter()
                    .any(|call| call.next.is_some_and(|next| next.at == *at))
            });
        }
    }

    fn earliest_due(&self, now: Instant) -> Option<DueTimer> {
        let (due, key, number) = self
            .0
            .iter()
            .flat_map(|(key, task)| task.calls.iter().map(move |call| (key, call)))
            .filter_map(|(key, call)| {
                let at = call.next?.at;
                (at <= now).then_some((at, key, call.number))
            })
            .min_by_key(|(at, _, number)| (*at, *number))?;
        // Across isolates keep the usual choice of owner. Timers tied with an abort timeout
        // in that isolate follow their registration order across calls.
        let abort_tie = self.abort_boundary(key).filter(|at| *at == due);
        let number = if abort_tie.is_some() {
            self.0
                .get(key)?
                .calls
                .iter()
                .filter_map(|call| {
                    let next = call.next?;
                    (next.at == due).then_some((next.order, call.number))
                })
                .min()?
                .1
        } else {
            number
        };
        Some(DueTimer {
            key: key.clone(),
            number,
            at: due,
            abort_tie,
        })
    }

    fn earliest_body(&self) -> Option<(Instant, TaskKey, u64)> {
        self.0
            .iter()
            .flat_map(|(key, task)| task.calls.iter().map(move |call| (key, call)))
            .filter_map(|(key, call)| Some((call.body_ready?, key, call.number)))
            .min_by_key(|(at, _, number)| (*at, *number))
            .map(|(at, key, number)| (at, key.clone(), number))
    }

    fn contains(&self, key: &TaskKey) -> bool {
        self.0.contains_key(key)
    }

    fn get_mut(&mut self, key: &TaskKey, number: u64) -> Option<&mut Waiting> {
        self.0
            .get_mut(key)?
            .calls
            .iter_mut()
            .find(|call| call.number == number)
    }

    fn push(&mut self, key: &TaskKey, call: Waiting) {
        self.0.entry(key.clone()).or_default().calls.push(call);
    }

    /// Takes the calls of a task that `leaves` picks.
    fn take(&mut self, key: &TaskKey, leaves: impl Fn(&Waiting) -> bool) -> Vec<Waiting> {
        let Some(task) = self.0.get_mut(key) else {
            return Vec::new();
        };
        let taken = task.calls.extract_if(.., |call| leaves(call)).collect();
        if task.calls.is_empty() {
            self.0.remove(key);
        }
        taken
    }

    /// Ends a task's waiting calls, before the task is destroyed.
    pub(super) fn end_task(&mut self, worker: &Worker, key: &TaskKey) {
        // A call's requests end before the call is answered.
        worker.end_fetches(key);
        for call in self.0.remove(key).unwrap_or_default().calls {
            call.work.gate.record_completed(
                key,
                CompletedInvoke::Exception,
                call.entered.elapsed(),
            );
            call.work.send_reply(WorkerReply::plain(Err(terminating())));
        }
    }
}

/// The call a turn belongs to.
pub(super) enum TurnOf {
    /// The turn was the call itself, which holds its place in the scheduler.
    Call {
        work: QueuedInvoke,
        entered: Instant,
    },
    /// A timer, or the results of requests, of the waiting call of this number.
    Later {
        number: u64,
        abort_tie: Option<Instant>,
    },
}

/// Ends a turn that was entered.
pub(super) fn end_turn(
    shared: &WorkerShared,
    worker: &mut Worker,
    waiting: &mut WaitingCalls,
    key: &TaskKey,
    turn: TurnOf,
    turned: Result<Turned, EngineError>,
) {
    // A turn that destroyed the task recorded its receipt.
    let receipt = record_worker_terminal_acks(worker, &shared.terminal_receipts, key);
    let now = Instant::now();
    let gone = receipt.is_some();
    let (ran, used) = match turned {
        Ok(Turned { ran, used }) => (ran, used),
        Err(error) => (Err(error), Duration::ZERO),
    };
    let (ran, stopped) = match ran {
        Ok(ran) => (ran, None),
        Err(error) => (Ran::default(), Some(host_error_from_engine(error))),
    };

    let mut call = None;
    let (gate, invoke_sequence, timer, abort_tie) = match turn {
        TurnOf::Call { work, entered } => {
            let owner = (Arc::clone(&work.gate), work.invoke_sequence, None, None);
            call = Some((work, entered));
            owner
        }
        TurnOf::Later { number, abort_tie } => {
            let Some(owner) = waiting.get_mut(key, number) else {
                return;
            };
            owner.used = owner.used.saturating_add(used);
            (
                Arc::clone(&owner.work.gate),
                owner.work.invoke_sequence,
                Some(number),
                abort_tie,
            )
        }
    };

    // The turn's own answer, when it goes out from here without the call having waited.
    let mut own: Option<(QueuedInvoke, Instant, Result<Answer, HostError>)> = None;
    // Waiting calls that leave: with an answer, or without.
    let mut answered = Vec::new();
    let mut unanswered = Vec::new();
    // The waiting call of this turn, when the turn destroyed the task.
    let mut owner = None;
    {
        let mut lifecycle = shared
            .registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Only the task that still holds this call's gate.
        let entry = lifecycle.tasks.get_mut(key).filter(|entry| {
            entry
                .invoke_gates
                .iter()
                .any(|candidate| Arc::ptr_eq(candidate, &gate))
        });
        let killed = entry
            .as_ref()
            .is_some_and(|entry| entry.termination == Some(TerminationMode::Kill));
        let mut parked = None;
        if let Some((work, entered)) = call {
            match ran.own {
                Some(Own::Waiting(number)) => {
                    parked = Some(number);
                    waiting.push(
                        key,
                        Waiting {
                            number,
                            work,
                            entered,
                            used,
                            next: None,
                            body_ready: None,
                        },
                    );
                }
                Some(Own::Answered(answer)) if !killed => own = Some((work, entered, Ok(answer))),
                Some(Own::Answered(answer)) => {
                    work.gate.record_completed(key, answer.class, now - entered);
                    own = Some((work, entered, Err(terminating())));
                }
                None => {
                    let error = stopped.unwrap_or_else(internal_worker_error);
                    own = Some((work, entered, Err(error)));
                }
            }
        }
        if gone {
            if let Some(number) = timer {
                owner = waiting.take(key, |call| call.number == number).pop();
            }
            for call in waiting.take(key, |_| true) {
                unanswered.push((call, Unanswered::Terminating));
            }
        } else {
            for settled in ran.settled {
                let Some(call) = waiting
                    .take(key, |call| call.number == settled.number)
                    .pop()
                else {
                    continue;
                };
                // Whether it was in time is decided once, before its answer is made: one that took
                // room goes out.
                if killed {
                    unanswered.push((call, Unanswered::Terminating));
                } else {
                    answered.push((call, settled.answer));
                }
            }
            for work in ran.waiting {
                if let Some(call) = waiting.get_mut(key, work.number) {
                    call.next = work.next;
                    call.body_ready = work.body_ready;
                }
            }
            for call in waiting.take(key, |call| killed || call.overdue(now)) {
                let why = call.unanswered(killed, now);
                unanswered.push((call, why));
            }
            waiting.retain_abort_tie(key, abort_tie);
        }
        if let Some(entry) = entry {
            let mut queue = shared
                .invoke_queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // A call that waits gives back its place in the scheduler, here; one answered in
            // its own turn keeps it until its answer is completed on the connection.
            if let Some(number) = parked
                && let Some(call) = waiting.get_mut(key, number)
            {
                let reservation = call
                    .work
                    .entered_reservation
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                if let Some(reservation) = reservation {
                    let at = Instant::now();
                    let expired = queue
                        .finish(key, reservation, at)
                        .into_iter()
                        .map(|work| (key.clone(), work))
                        .collect();
                    Host::fail_expired_queued_invokes(expired, at);
                    if let Some(host) = shared.host.get().and_then(Weak::upgrade) {
                        host.promote_worker_queue(shared.worker_id, &mut queue);
                    }
                }
            }
            // A timer's turn that destroyed the task holds no place in the scheduler that would
            // keep the task's other calls out until its answer is completed: those accepted,
            // the one on its way to this worker too, never enter, and no more are accepted.
            if gone && timer.is_some() {
                entry.phase = TaskPhase::Terminated;
                let (cancelled, freed) = queue.cancel_not_entered(key, |_| true);
                Host::fail_queued_invokes(
                    cancelled
                        .into_iter()
                        .map(|work| (key.clone(), work))
                        .collect(),
                    terminating(),
                );
                if freed && let Some(host) = shared.host.get().and_then(Weak::upgrade) {
                    host.promote_worker_queue(shared.worker_id, &mut queue);
                }
            }
            drop(queue);
            entry.invoke_running = false;
            entry.turn_gate = None;
            entry.waiting = waiting.contains(key);
            reserve_if_over(
                key,
                entry,
                &shared.invoke_queue,
                &shared.terminal_receipts,
                &shared.destroy_lane,
            );
        }
    }

    let mut replies = Vec::new();
    for (call, why) in unanswered {
        replies.push(end_unanswered(worker, key, call, why));
    }
    for (call, answer) in answered {
        let (class, reply) = reply_of(worker, key, answer);
        call.work
            .gate
            .record_completed(key, class, now - call.entered);
        replies.push((call.work, reply));
    }
    // The call whose turn this was, unless it waits on.
    let own = match (own, owner) {
        (Some((work, entered, Ok(answer))), _) => {
            let (class, reply) = reply_of(worker, key, answer);
            work.gate.record_completed(key, class, now - entered);
            Some((work, reply))
        }
        (Some((work, _, Err(error))), _) => Some((work, WorkerReply::plain(Err(error)))),
        (None, Some(call)) => {
            let error = stopped.unwrap_or_else(internal_worker_error);
            Some((call.work, WorkerReply::plain(Err(error))))
        }
        (None, None) => None,
    };
    let own = own.map(|(work, mut reply)| {
        reply.error_publication = active_timeout_publication(
            &reply.result,
            &gate,
            &shared.terminal_receipts,
            key,
            invoke_sequence,
        );
        (work, reply.with_receipt(receipt))
    });
    emit_console_logs(worker, &shared.log_sink, key);
    for (work, reply) in own.into_iter().chain(replies) {
        work.send_reply(reply);
    }
}

/// The reply for a call's answer, holding the room its output took, and how
/// the call is counted. An answer there was no room for is a failure. No lock
/// is held here.
fn reply_of(worker: &mut Worker, key: &TaskKey, answer: Answer) -> (CompletedInvoke, WorkerReply) {
    let reply = match answer.output {
        Output::Held(output, held) => match String::from_utf8(output) {
            Ok(output) => WorkerReply::output(output, held),
            Err(_) => WorkerReply::plain(Err(HostError {
                code: "internal_error",
                message: "host worker returned invalid JSON bytes",
            })),
        },
        Output::HeldBytes {
            metadata,
            body,
            held,
        } => WorkerReply::output_bytes(metadata, body, held),
        Output::Failed(error) => WorkerReply::plain(Err(host_error_from_engine(error))),
        Output::NoRoom => {
            worker.log_failure(key, reason::started("the answer was dropped", NO_ROOM));
            let error = HostError {
                code: "too_large",
                message: "no room for the output among the answers not yet sent",
            };
            return (CompletedInvoke::Limit, WorkerReply::plain(Err(error)));
        }
    };
    (answer.class, reply)
}

/// Lets go of a waiting call that will have no answer from its module.
fn end_unanswered(
    worker: &mut Worker,
    key: &TaskKey,
    call: Waiting,
    why: Unanswered,
) -> (QueuedInvoke, WorkerReply) {
    worker.forget_waiting(key, call.number);
    if why == Unanswered::ConnectionClosed {
        call.work.gate.let_go_for_leaving();
    }
    if why == Unanswered::TooLong {
        worker.log_failure(key, reason::started("fetch failed", &wait_exceeded()));
    }
    call.work
        .gate
        .record_completed(key, CompletedInvoke::Exception, call.entered.elapsed());
    (call.work, WorkerReply::plain(Err(why.error())))
}

/// Answers the calls that have waited too long, and those whose connection has closed.
pub(super) fn end_overdue(shared: &WorkerShared, worker: &mut Worker, waiting: &mut WaitingCalls) {
    let now = Instant::now();
    let overdue: Vec<TaskKey> = waiting
        .0
        .iter()
        .filter(|(_, task)| task.calls.iter().any(|call| call.overdue(now)))
        .map(|(key, _)| key.clone())
        .collect();
    for key in overdue {
        let ended: Vec<(Waiting, Unanswered)> = {
            let mut lifecycle = shared
                .registry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let calls = waiting.take(&key, |call| call.overdue(now));
            waiting.retain_abort_tie(&key, None);
            let entry = lifecycle.tasks.get_mut(&key).filter(|entry| {
                calls.iter().any(|call| {
                    entry
                        .invoke_gates
                        .iter()
                        .any(|gate| Arc::ptr_eq(gate, &call.work.gate))
                })
            });
            let killed = entry
                .as_ref()
                .is_some_and(|entry| entry.termination == Some(TerminationMode::Kill));
            if let Some(entry) = entry {
                entry.waiting = waiting.contains(&key);
                // The last of the calls a term was waiting for.
                reserve_if_over(
                    &key,
                    entry,
                    &shared.invoke_queue,
                    &shared.terminal_receipts,
                    &shared.destroy_lane,
                );
            }
            calls
                .into_iter()
                .map(|call| {
                    let why = call.unanswered(killed, now);
                    (call, why)
                })
                .collect()
        };
        let replies: Vec<_> = ended
            .into_iter()
            .map(|(call, why)| end_unanswered(worker, &key, call, why))
            .collect();
        emit_console_logs(worker, &shared.log_sink, &key);
        for (work, reply) in replies {
            work.send_reply(reply);
        }
    }
}

/// Runs the earliest due work as a turn of its call. False when there is nothing to run.
pub(super) fn run_due_turn(
    shared: &WorkerShared,
    worker: &mut Worker,
    waiting: &mut WaitingCalls,
) -> bool {
    let (now, arrival) = net::oldest(shared.worker_id);
    let timer = waiting.earliest_due(now);
    let arrived = arrival.and_then(|arrival| {
        let cutoff = waiting.abort_boundary(&arrival.key);
        (cutoff.is_none_or(|at| arrival.at < at)
            && timer.as_ref().is_none_or(|timer| arrival.at <= timer.at))
        .then_some((arrival, cutoff))
    });
    let ready_body = waiting.earliest_body();
    let ordinary_at = arrived
        .as_ref()
        .map(|(arrival, _)| arrival.at)
        .or_else(|| timer.as_ref().map(|timer| timer.at));
    let run_body = ready_body
        .as_ref()
        .is_some_and(|(at, _, _)| ordinary_at.is_none_or(|ordinary| *at < ordinary));
    let after_body = ready_body
        .as_ref()
        .and_then(|(at, _, _)| at.checked_add(Duration::from_nanos(1)));
    let mut events = Vec::new();
    let (key, number, abort_tie) = if let Some((_, key, number)) = ready_body.filter(|_| run_body) {
        (key, number, None)
    } else if let Some((arrival, cutoff)) = arrived {
        // The inbox uses an exclusive boundary. Include arrivals tied with the ready
        // body, but stop before a later arrival. Instant has nanosecond resolution.
        let cutoff = cutoff.into_iter().chain(after_body).min();
        events = net::take_call(shared.worker_id, &arrival, cutoff);
        if events.is_empty() {
            return true;
        }
        (arrival.key, arrival.call, None)
    } else if let Some(timer) = timer {
        (timer.key, timer.number, timer.abort_tie)
    } else {
        return false;
    };
    // What came for a call that no longer waits is dropped here.
    let Some(call) = waiting.get_mut(&key, number) else {
        return true;
    };
    if run_body {
        call.body_ready = None;
    }
    let left = times::get().run_time.saturating_sub(call.used);
    let gate = Arc::new(ExecutionStartGate::new());
    // Entry is decided as a call's first one is: under the lifecycle lock, so that a kill is
    // seen here or finds the turn's gate.
    let prepared = {
        let mut lifecycle = shared
            .registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = lifecycle.tasks.get_mut(&key).filter(|entry| {
            entry.phase == TaskPhase::Invoking
                && entry.termination != Some(TerminationMode::Kill)
                && entry
                    .invoke_gates
                    .iter()
                    .any(|candidate| Arc::ptr_eq(candidate, &call.work.gate))
        });
        let has_receipt = shared
            .terminal_receipts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&key);
        let Some(entry) = entry.filter(|_| !has_receipt) else {
            // The task is on its way out, and takes the call with it.
            call.next = None;
            call.body_ready = None;
            waiting.retain_abort_tie(&key, None);
            return true;
        };
        // Keep a caller the Host accepted from leaving between this look and the entry.
        let _stays = call.work.wake.as_ref().and_then(CallerWake::stays);
        // A call that only has to be answered runs nothing more. The positive-budget entry
        // checks again at the instant the execution is registered.
        if call.overdue(Instant::now()) {
            return true;
        }
        if left.is_zero() {
            entry.invoke_running = true;
            None
        } else {
            match worker.prepare_gated_turn_entry(
                &key,
                left,
                call.work.invoke_sequence,
                &gate,
                &call.work.gate,
                |now| !call.overdue(now),
            ) {
                Ok(Some(prepared)) => {
                    entry.invoke_running = true;
                    entry.turn_gate = Some(Arc::clone(&gate));
                    let unsent = Arc::clone(&entry.unsent_bytes);
                    Some((prepared, TaskRoom::new(&shared.answer_room, unsent)))
                }
                // The caller is done waiting. The worker answers it in the next round.
                Ok(None) => return true,
                Err(_) => {
                    call.next = None;
                    call.body_ready = None;
                    drop(_stays);
                    waiting.retain_abort_tie(&key, None);
                    return true;
                }
            }
        }
    };
    let input = if run_body {
        TurnInput::ResponseBody(number)
    } else if events.is_empty() {
        TurnInput::Timer(number)
    } else {
        TurnInput::Responses(number, &mut events)
    };
    let abort_tie = abort_tie.filter(|_| prepared.is_some());
    let turned = match prepared {
        Some((prepared, answers)) => worker.run_turn(&key, input, prepared, &answers),
        // Nothing left of its running time: the task ends as for a turn past its deadline.
        None => {
            call.work.gate.record_expired(&key, call.entered.elapsed());
            worker
                .expire_turn(&key, call.work.invoke_sequence)
                .map(|()| Turned {
                    ran: Err(EngineError::DeadlineExceeded),
                    used: Duration::ZERO,
                })
        }
    };
    // What came is the isolate's now, in its heap or, for the bytes of a body, in an ArrayBuffer
    // of its own: what `fetch()` held of the room is given back.
    drop(events);
    end_turn(
        shared,
        worker,
        waiting,
        &key,
        TurnOf::Later { number, abort_tie },
        turned,
    );
    true
}
