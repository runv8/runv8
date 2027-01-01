use std::ops::ControlFlow;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, SyncSender};
use std::sync::Arc;
use std::time::Instant;

use runv8_execution::isolate::{InitializeCompletion, TaskPhase};
use runv8_execution::schedule::{BeginOutcome, ScheduledInvoke};
use runv8_host::{DestroyAck, DestroyCause, DestroyExecutionKind, EngineError, TaskKey};
use runv8_runtime::prepare::PrepareOutcome;
use runv8_runtime::{end, prepare};

use super::command_queue::CommandReceiver;
use super::room::TaskRoom;
use super::waiting::{self, TurnOf, WaitingCalls, WorkerShared};
use super::{
    AckWake, CallerWake, ErrorPublication, ErrorPublicationKind, HostError, Registry,
    SharedDestroyLane, SharedInvokeQueue, SharedRegistry, SharedTerminalReceipts, TaskEntry,
    TerminalReceipt, WorkerCommand, WorkerReply, WorkerResult, host_error_from_engine,
    reserve_destruction_on_lane, worker_unavailable,
};
use crate::adapters::logs::diag_log::Emitter;
use crate::adapters::logs::log_queue::LogQueue;
use crate::adapters::v8::worker::{
    GatedInitializationEntry, GatedInvokeEntry, TurnInput, UsageBoard, Worker,
};
use crate::driver::deadline::ExecutionStartGate;
use crate::driver::net;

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
        match entry
            .phase
            .after_initialize(terminal, entry.termination.is_some())
        {
            InitializeCompletion::Unchanged => {}
            InitializeCompletion::Phase(phase) => entry.phase = phase,
            InitializeCompletion::ReserveDestruction => {
                reserve_destruction_on_lane(Some(destroy_lane), key, entry);
            }
        }
    }
}

pub(super) fn worker_loop(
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
                        owner_token.operation.key.clone(),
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
    prepare::initialize(
        worker,
        || {
            // End can hold Initialize off and release its source before allocation.
            owns_task(
                &registry
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            )
        },
        |worker| {
            worker
                .allocate_prepared_initialization(key, deadline)
                .map_err(host_error_from_engine)
        },
        |worker, pending| {
            // Lifecycle validation and gate/deadline publication are one
            // owner transaction. The pending isolate is dropped outside it.
            let lifecycle = registry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if owns_task(&lifecycle) {
                ControlFlow::Continue(
                    worker.enter_prepared_initialization(key, deadline, gate, pending),
                )
            } else {
                ControlFlow::Break(pending)
            }
        },
        |worker, attempt| {
            let result = match attempt {
                ControlFlow::Continue(GatedInitializationEntry::Entered(entered)) => worker
                    .initialize_after_entry(key, entered)
                    .map(|_| WorkerResult::Initialized(worker_id, worker.fetches(key)))
                    .map_err(host_error_from_engine),
                ControlFlow::Continue(GatedInitializationEntry::Rejected(rejected)) => worker
                    .reject_prepared_initialization(key, rejected)
                    .map(|_| WorkerResult::Initialized(worker_id, worker.fetches(key)))
                    .map_err(host_error_from_engine),
                ControlFlow::Break(pending) => {
                    drop(pending);
                    Err(lifecycle_changed())
                }
            };
            let receipt = record_worker_terminal_acks(worker, terminal_receipts, key);
            emit_console_logs(worker, log_sink, key);
            WorkerReply::plain(result).with_receipt(receipt)
        },
        lifecycle_changed,
    )
    .unwrap_or_else(|error| WorkerReply::plain(Err(error)))
}

enum EntryAttemptFailure {
    Lifecycle(HostError),
    Engine(EngineError),
    RejectedToken {
        token: crate::driver::deadline::DeadlineToken,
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
pub(super) fn reserve_if_over(
    key: &TaskKey,
    entry: &mut TaskEntry,
    invoke_queue: &SharedInvokeQueue,
    terminal_receipts: &SharedTerminalReceipts,
    destroy_lane: &SharedDestroyLane,
) {
    // Its run destroyed the task (a kill or a deadline): the receipt is
    // already published, and the completion moves it to Terminated.
    if end::reserve_after_invoke(
        entry.phase,
        entry.termination.is_some(),
        entry.invoke_running,
        entry.waiting,
        || {
            terminal_receipts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains_key(key)
        },
        || {
            invoke_queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .has_unentered(key)
        },
    ) {
        reserve_destruction_on_lane(Some(destroy_lane), key, entry);
    }
}

/// Publishes the receipts the worker recorded during its last call, and
/// returns the one of `key`: the receipt of the task that call ended.
pub(super) fn record_worker_terminal_acks(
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
    end::publish_receipts(
        key,
        acks,
        |ack| &ack.key,
        |ack| {
            receipts.insert(ack.key.clone(), TerminalReceipt::new(ack));
        },
    )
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

pub(super) fn active_timeout_publication(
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

pub(super) fn emit_console_logs(worker: &mut Worker, sink: &LogQueue, key: &TaskKey) {
    let Ok(records) = worker.take_console_logs() else {
        return;
    };
    sink.push_call(key, records);
}
