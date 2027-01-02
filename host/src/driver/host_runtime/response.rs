use std::collections::VecDeque;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use runv8_host::wire::{
    self, CheckResult, InitializeResult, InvokeResult, LogEventPayload, Method, PrepareResult,
    Response, WireError,
};
use runv8_host::{DestroyAck, EngineError};

use super::room::Hold;
use super::{
    AnswerOrder, CheckTicket, ConnectionResponseWork, ControlResponseTicket, ErrorPublication,
    Host, HostError, InitializeResponseTicket, InvokeOutput, InvokeResponseTicket, WorkerReply,
    WorkerResult, CONTROL_OWNER_OPERATION_CAPACITY, failure_response, host_error_from_engine,
    internal_worker_error, success_response, worker_unavailable,
};
use crate::adapters::logs::log_queue::LogRecord;
use crate::adapters::settings::times;

/// A batch of console records the invoke connection's writer takes at once:
/// at most this many, or about this many bytes of their messages. Responses
/// and acknowledgments go first; a batch's frame already begun is the most of
/// it that can be in front of one.
const LOG_BATCH_RECORDS: usize = 16;
const LOG_BATCH_BYTES: usize = 16 << 10;
const LOG_HELD_WAIT: Duration = Duration::from_micros(250);

impl Host {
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

pub(super) fn response_dispatch_loop(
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
                                    Some(shutdown(&stream, crate::adapters::logs::diag_exit::exit_reason(&error)));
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
                                    Some(shutdown(&stream, crate::adapters::logs::diag_exit::exit_reason(&error)));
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
                            Some(shutdown(&stream, crate::adapters::logs::diag_exit::exit_reason(&error)));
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
                            Some(shutdown(&stream, crate::adapters::logs::diag_exit::exit_reason(&error)));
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
                                    Some(shutdown(&stream, crate::adapters::logs::diag_exit::exit_reason(&error)));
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
                    writer_stop = Some(shutdown(&stream, crate::adapters::logs::diag_exit::exit_reason(&error)));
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
                    writer_stop = Some(shutdown(&stream, crate::adapters::logs::diag_exit::exit_reason(&error)));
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
                writer_stop = Some(shutdown(&stream, crate::adapters::logs::diag_exit::exit_reason(&error)));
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
                writer_stop = Some(shutdown(&stream, crate::adapters::logs::diag_exit::exit_reason(&error)));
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
                    writer_stop = Some(shutdown(&stream, crate::adapters::logs::diag_exit::exit_reason(&error)));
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
                            Some(shutdown(&stream, crate::adapters::logs::diag_exit::exit_reason(&error)));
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
