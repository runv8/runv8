use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, TryLockError};
use std::thread;
use std::time::{Duration, Instant};

use runv8_execution::isolate::{InitializeRefusal, TaskPhase};
use runv8_host::wire::{
    self, EndMode, EndResult, EndState, ForgetResult, Method, PreparePayload, Request,
    RequestPayload, Response, StatsResult, TerminationMode, WireError,
};
use runv8_host::{DestroyAck, TaskKey};
use runv8_runtime::end::{self, ForgetRefusal};
use runv8_runtime::prepare::{self, OperationRefusal, PrepareOperation};

use super::response::response_dispatch_loop;
use super::{
    AnswerOrder, CallerWake, CheckTicket, ConnectionResponseWork, ControlOperationToken,
    ControlResponseTicket, Host, HostError, InitializeResponseTicket, InvokeAdmissionError,
    InvokeResponseTicket, Registry, ResponseWake, TaskEntry, WorkerCommand, WorkerReply,
    CONTROL_OWNER_OPERATION_CAPACITY, MAX_TASKS, failure_response, internal_worker_error,
    stats_unavailable, success_response, worker_unavailable,
};
use crate::adapters::logs::diag_log::{ConnectionEvent, WireDirection};
use crate::adapters::road;
use crate::adapters::settings::{limits, times};
use crate::driver::deadline::{DeadlineRegistry, ExecutionStartGate};
use crate::driver::net;

enum ControlAdmission {
    Direct(Response),
    Pending(ControlResponseTicket),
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

impl Host {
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
        entry
            .phase
            .admit_initialize(entry.termination.is_some(), entry.initialized)
            .map_err(|refusal| match refusal {
                InitializeRefusal::Busy => HostError {
                    code: "task_busy",
                    message: "task state transition is in progress",
                },
                InitializeRefusal::Terminating => HostError {
                    code: "task_terminating",
                    message: "task is terminating",
                },
                InitializeRefusal::AlreadyInitialized => HostError {
                    code: "task_already_initialized",
                    message: "task module is already initialized",
                },
            })?;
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
        let worker_id = prepare::least_loaded_worker(&load, registry.next_worker) as u16;
        let worker_sender = self
            .workers
            .get(usize::from(worker_id))
            .ok_or_else(internal_worker_error)?;
        let Registry {
            pending_owner_operations,
            next_control_operation_id,
            ..
        } = &mut *registry;
        let operation_id = prepare::reserve_operation(
            pending_owner_operations,
            next_control_operation_id,
            CONTROL_OWNER_OPERATION_CAPACITY,
        )
        .map_err(|refusal| HostError {
            code: "worker_busy",
            message: match refusal {
                OperationRefusal::Full => "host control operation capacity is full",
                OperationRefusal::IdExhausted => {
                    "host control operation identity space is exhausted"
                }
            },
        })?;
        let phase_version = 1;
        let token = Arc::new(ControlOperationToken {
            operation: PrepareOperation {
                key: key.clone(),
                worker_id,
                phase_version,
                operation_id,
            },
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
        let kill = end::kill_requested(
            entry.termination == Some(TerminationMode::Kill),
            mode == TerminationMode::Kill,
        );
        let raised = Some(if kill {
            TerminationMode::Kill
        } else {
            TerminationMode::Drain
        });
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
        if !entry.phase.can_end() {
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
        if end::reserve_on_request(
            entry.phase,
            idle,
            initialize_held_off,
            entry.invoke_running,
            entry.waiting,
            kill,
            || queue.has_unentered(&key),
        ) {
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
        end::forget(
            terminal_receipts.get(&key).map(|receipt| &receipt.ack),
            &named,
            terminated,
            || queue.remove_task_if_idle(&key),
        )
        .map_err(|refusal| match refusal {
            ForgetRefusal::Mismatch => mismatch,
            ForgetRefusal::Busy => HostError {
                code: "task_busy",
                message: "the task cannot be forgotten yet",
            },
        })?;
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
}

/// The answer to a Forget that names its receipt.
fn forgotten_result() -> ForgetResult {
    ForgetResult { forgotten: true }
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
        let (read, passed) = road::receive_message(self.stream.as_raw_fd(), buffer, 0)?;
        if let road::Passed::Descriptor(passed) = passed {
            *self.passed = Some(passed);
        }
        Ok(read)
    }
}

pub(super) fn serve_connection(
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
    let binding_name_bytes = limits::binding_limits().name_bytes;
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
                            ConnectionEvent::Lost(crate::adapters::logs::diag_exit::exit_reason(error))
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
                        .map(|error| ConnectionEvent::Lost(crate::adapters::logs::diag_exit::exit_reason(error)))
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
