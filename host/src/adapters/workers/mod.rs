//! Modules written the way Workers are: `export default { fetch(request, env, ctx) }`.
//!
//! `workers.js` is what such a module sees. This file runs it before the module, finds the
//! module's `fetch`, and runs the turns of its calls: the call itself, and after it one timer or
//! the results of its requests at a time for as long as the call waits: for the Promise `fetch`
//! returned, or for the body of its Response. The request and the response cross in the shapes
//! `handle` takes and returns.

mod encoding;
mod source;
mod web_api;
mod web_crypto;

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use crate::adapters::control::body;
use crate::adapters::logs::diag_log::{CompletedInvoke, Emitter};
use crate::adapters::settings::limits;
use crate::adapters::v8::json::{self, HeldWriteError, Unsent};
use crate::adapters::v8::worker::{call_reporting, caught, is_syntax_error, record_unless_stopped};
use crate::adapters::v8::{module, reason};
use crate::driver::deadline::DeadlineToken;
use crate::driver::host_runtime::CallerWakeWeak;
use crate::driver::host_runtime::room::{Hold, OutputReserve, TaskRoom, reserve_output};
use crate::driver::net;
use crate::{EngineError, wire};

static SOURCE: source::Source = source::Source::new("runv8:workers", include_str!("workers.js"));
const THREW: &str = "fetch threw";
const FAILED: &str = "fetch failed";
const TIMER_THREW: &str = "a timer threw";
const RESPONSE_THREW: &str = "taking a response of fetch() threw";
const MICROTASK_THREW: &str = "a microtask threw";
const LISTENER_THREW: &str = "an event listener threw";

/// The zero of the clock `workers.js` tells time by: monotonic, unlike `Date`.
static CLOCK: LazyLock<Instant> = LazyLock::new(Instant::now);

fn clock_millis(at: Instant) -> f64 {
    at.saturating_duration_since(*CLOCK).as_secs_f64() * 1000.0
}

/// The functions of `workers.js` that the Host calls.
pub(crate) struct Adapter<'s> {
    call: v8::Local<'s, v8::Function>,
    output: v8::Local<'s, v8::Function>,
    body_turn: v8::Local<'s, v8::Function>,
    fire: v8::Local<'s, v8::Function>,
    head: v8::Local<'s, v8::Function>,
    body: v8::Local<'s, v8::Function>,
    failed: v8::Local<'s, v8::Function>,
    file: v8::Local<'s, v8::Function>,
    binding: v8::Local<'s, v8::Function>,
}

/// What a module's calls go through.
pub(crate) struct Fetcher<'s> {
    adapter: Adapter<'s>,
    default: v8::Local<'s, v8::Object>,
    fetch: v8::Local<'s, v8::Function>,
}

/// A `Fetcher` kept between calls, with the calls that are waiting.
pub(crate) struct FetcherGlobals {
    call: v8::Global<v8::Function>,
    output: v8::Global<v8::Function>,
    body_turn: v8::Global<v8::Function>,
    fire: v8::Global<v8::Function>,
    head: v8::Global<v8::Function>,
    body: v8::Global<v8::Function>,
    failed: v8::Global<v8::Function>,
    file: v8::Global<v8::Function>,
    default: v8::Global<v8::Object>,
    fetch: v8::Global<v8::Function>,
    /// Empty until a call has no answer after its first turn.
    waiting: Vec<WaitingCall>,
    last_number: u64,
}

/// What the later turns of a call need.
struct WaitingCall {
    number: u64,
    record: v8::Global<v8::Object>,
    /// The handler's return value until an internal reader takes over.
    returned: Option<v8::Global<v8::Value>>,
}

/// The live calls of one isolate, including calls without any outbound requests.
#[derive(Default)]
struct CallOwners(HashMap<u64, CallOwner>);

struct CallOwner {
    answer_by: Instant,
    wake: Option<CallerWakeWeak>,
}

#[derive(Default)]
struct BodySinks(RefCell<HashMap<u64, BodySink>>);

struct BodySink {
    ready: Option<Instant>,
    data: Result<BodyBytes, BodyError>,
}

struct BodyBytes {
    bytes: Vec<u8>,
    held: Hold,
}

enum BodyError {
    Failed(EngineError),
    NoRoom,
}

impl From<OutputReserve> for BodyError {
    fn from(error: OutputReserve) -> Self {
        match error {
            OutputReserve::TooLarge => Self::Failed(EngineError::TooLarge),
            OutputReserve::NoRoom => Self::NoRoom,
            OutputReserve::Allocation => Self::Failed(EngineError::OutOfMemory),
        }
    }
}

impl From<HeldWriteError> for BodyError {
    fn from(error: HeldWriteError) -> Self {
        match error {
            HeldWriteError::Unsent(error) => Self::Failed(error.into_error()),
            HeldWriteError::NoRoom => Self::NoRoom,
        }
    }
}

impl BodyBytes {
    fn new(room: &TaskRoom) -> Result<Self, BodyError> {
        let held = room.hold(0).ok_or(BodyError::NoRoom)?;
        Ok(Self {
            bytes: Vec::new(),
            held,
        })
    }

    fn extend(
        &mut self,
        count: usize,
        write: impl FnOnce(&mut [u8]) -> usize,
    ) -> Result<(), BodyError> {
        if count == 0 {
            return Ok(());
        }
        let start = self.bytes.len();
        let length = start
            .checked_add(count)
            .ok_or(BodyError::Failed(EngineError::TooLarge))?;
        reserve_output(&mut self.bytes, &self.held, length)?;
        self.bytes.resize(length, 0);
        if write(&mut self.bytes[start..]) == count {
            Ok(())
        } else {
            Err(BodyError::Failed(EngineError::JsException))
        }
    }
}

impl CallOwner {
    fn reader_ended(&self) -> bool {
        self.wake.as_ref().is_some_and(CallerWakeWeak::reader_ended)
    }
}

fn call_open(scope: &v8::PinScope<'_, '_>, number: u64) -> bool {
    scope
        .get_slot::<CallOwners>()
        .and_then(|owners| owners.0.get(&number))
        .is_some_and(|owner| !owner.reader_ended() && Instant::now() < owner.answer_by)
}

/// What a call's answer holds.
pub(crate) enum Output {
    /// The output, with the room it has until it is written or dropped.
    Held(Vec<u8>, Hold),
    HeldBytes {
        metadata: String,
        body: Vec<u8>,
        held: Hold,
    },
    /// There was no room for the output, which was dropped at once.
    NoRoom,
    Failed(EngineError),
}

/// The answer of a call, and how the diagnostic log counts it.
pub(crate) struct Answer {
    pub(crate) output: Output,
    pub(crate) class: CompletedInvoke,
}

impl Answer {
    /// Takes room for an output as the answer is made: the answers of all the calls a turn
    /// settles would otherwise be in memory before any had room.
    pub(crate) fn new(
        result: Result<Vec<u8>, EngineError>,
        syntax_error: bool,
        room: &TaskRoom,
    ) -> Self {
        let output = match result {
            Ok(output) => match room.hold(output.len()) {
                Some(held) => Output::Held(output, held),
                None => Output::NoRoom,
            },
            Err(error) => Output::Failed(error),
        };
        Self::with_output(output, syntax_error)
    }

    fn with_output(output: Output, syntax_error: bool) -> Self {
        let class = match &output {
            Output::Held(..) | Output::HeldBytes { .. } | Output::NoRoom => CompletedInvoke::Ok,
            Output::Failed(EngineError::InvalidJson) => CompletedInvoke::InvalidJson,
            Output::Failed(EngineError::TooLarge) => CompletedInvoke::Limit,
            Output::Failed(EngineError::OutOfMemory) => CompletedInvoke::OutOfMemory,
            Output::Failed(_) if syntax_error => CompletedInvoke::SyntaxError,
            Output::Failed(_) => CompletedInvoke::Exception,
        };
        Self { output, class }
    }
}

enum AnswerProgress {
    Pending,
    Collect,
    Done(Answer),
}

/// What the first turn of a call said of it.
pub(crate) enum Own {
    Answered(Answer),
    /// It waits for its Promise or for the body of its Response: the number its later turns go by.
    Waiting(u64),
}

/// A waiting call that this turn answered.
pub(crate) struct Settled {
    pub(crate) number: u64,
    pub(crate) answer: Answer,
}

#[derive(Clone, Copy)]
pub(crate) struct NextTimer {
    pub(crate) at: Instant,
    pub(crate) order: u64,
    pub(crate) abort: Option<Instant>,
}

/// What one turn did.
#[derive(Default)]
pub(crate) struct Ran {
    /// None for a later turn.
    pub(crate) own: Option<Own>,
    pub(crate) settled: Vec<Settled>,
    pub(crate) waiting: Vec<WaitingWork>,
}

pub(crate) struct WaitingWork {
    pub(crate) number: u64,
    pub(crate) next: Option<NextTimer>,
    pub(crate) body_ready: Option<Instant>,
}

/// What every turn needs of the isolate and of the run that watches it. It holds no handle of
/// the turn's: each step makes its own, and lets go of them.
pub(crate) struct Turn<'a> {
    pub(crate) reflect_own_keys: &'a v8::Global<v8::Function>,
    pub(crate) syntax_error_prototype: Option<&'a v8::Global<v8::Value>>,
    pub(crate) run: &'a DeadlineToken,
    pub(crate) room: reason::Room<'a>,
    /// Where each answer the turn makes takes its room.
    pub(crate) answers: &'a TaskRoom,
    /// The lines on why calls of this turn failed, for the task's log.
    pub(crate) failures: &'a mut Vec<String>,
}

/// Runs `workers.js` in the current context, which defines its globals there.
pub(crate) fn install<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    diagnostics: Option<&Emitter>,
) -> Option<Adapter<'s>> {
    let script = SOURCE.compile(scope, diagnostics)?;
    let define: v8::Local<v8::Function> = script.run(scope)?.try_into().ok()?;
    let timer_time = v8::Function::new(scope, timer_time_callback)?;
    let enter = v8::Function::new(scope, enter_callback)?;
    let current = v8::Function::new(scope, current_callback)?;
    let report = v8::Function::new(scope, report_callback)?;
    let bytes_of = v8::Function::new(scope, body_bytes_callback)?;
    let text_of = v8::Function::new(scope, body_text_callback)?;
    let copy_of = v8::Function::new(scope, body_copy_callback)?;
    let receiver = v8::undefined(scope).into();
    let start = v8::Function::new(scope, start_callback)?;
    let read = v8::Function::new(scope, read_callback)?;
    let load = web_api::loader(scope, diagnostics)?;
    let validate = v8::Function::new(scope, validate_callback)?;
    let cancel = v8::Function::new(scope, cancel_callback)?;
    let call_open = v8::Function::new(scope, call_open_callback)?;
    let remember_dom_exception = v8::Function::new(scope, reason::remember_dom_exception)?;
    let unit_capacity = encoding::capacity(scope)?;
    let read_units = v8::Function::new(scope, encoding::read_units)?;
    let write_units = v8::Function::new(scope, encoding::write_units)?;
    // V8 declares String::kMaxLength as a nonnegative C++ int.
    let max_string_length = v8::Integer::new_from_unsigned(scope, v8::String::MAX_LENGTH as u32);
    let crypto_digest = v8::Function::new(scope, web_crypto::digest)?;
    let crypto_key = v8::Function::new(scope, web_crypto::key)?;
    let crypto_sign = v8::Function::new(scope, web_crypto::sign)?;
    let crypto_verify = v8::Function::new(scope, web_crypto::verify)?;
    let crypto_random = v8::Function::new(scope, web_crypto::random)?;
    let body_ready = v8::Function::new(scope, body_ready_callback)?;
    let append_body_chunk = v8::Function::new(scope, append_body_chunk_callback)?;
    let limits = limits::fetch_limits();
    let max_total = v8::Integer::new_from_unsigned(scope, limits.requests_per_call);
    let max_active = v8::Integer::new_from_unsigned(scope, limits.concurrent_requests_per_call);
    let max_timers = v8::Integer::new_from_unsigned(scope, limits.max_timers);
    let max_key = v8::Integer::new_from_unsigned(scope, limits::binding_limits().key_bytes);
    let arguments = [
        timer_time.into(),
        enter.into(),
        current.into(),
        report.into(),
        bytes_of.into(),
        text_of.into(),
        copy_of.into(),
        start.into(),
        read.into(),
        max_total.into(),
        max_active.into(),
        max_timers.into(),
        max_key.into(),
        load.into(),
        validate.into(),
        cancel.into(),
        call_open.into(),
        remember_dom_exception.into(),
        unit_capacity.into(),
        read_units.into(),
        write_units.into(),
        max_string_length.into(),
        crypto_digest.into(),
        crypto_key.into(),
        crypto_sign.into(),
        crypto_verify.into(),
        crypto_random.into(),
        body_ready.into(),
        append_body_chunk.into(),
    ];
    let functions = define.call(scope, receiver, &arguments)?.to_object(scope)?;
    let group = function(scope, functions, "group")?.try_into().ok()?;
    web_api::install(scope, group)?;
    SOURCE.make_cache(scope, script);
    Some(Adapter {
        call: function(scope, functions, "call")?.try_into().ok()?,
        output: function(scope, functions, "output")?.try_into().ok()?,
        body_turn: function(scope, functions, "bodyTurn")?.try_into().ok()?,
        fire: function(scope, functions, "fire")?.try_into().ok()?,
        head: function(scope, functions, "head")?.try_into().ok()?,
        body: function(scope, functions, "body")?.try_into().ok()?,
        failed: function(scope, functions, "failed")?.try_into().ok()?,
        file: function(scope, functions, "file")?.try_into().ok()?,
        binding: function(scope, functions, "binding")?.try_into().ok()?,
    })
}

/// Gives a request of the call to the net thread and returns its number, or undefined if the
/// guarded call closed while it was getting room.
fn start_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut return_value: v8::ReturnValue,
) {
    match start_request(scope, &args) {
        Ok(Some(id)) => return_value.set_double(id as f64),
        Ok(None) => (),
        Err(message) => throw_type_error(scope, message),
    }
}

const UNREADABLE: &str = "fetch() could not read its arguments";
const BODY_TOO_LARGE: &str = "fetch() got a request body larger than 512 KiB";
const SHARED_BODY: &str = "a SharedArrayBuffer cannot be a request body";
const TOO_LATE: &str = "fetch() did not send: the call has waited too long for its answer";

struct RequestHead {
    method: String,
    url: String,
    headers: Vec<(String, String)>,
}

enum RequestBody<'s> {
    Text(v8::Local<'s, v8::String>),
    Buffer(v8::Local<'s, v8::ArrayBuffer>),
}

/// An argument as a string. A string is at least as many bytes as it has units, so one over the
/// limit is refused unread.
fn argument_text<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    limit: usize,
    too_large: &'static str,
) -> Result<String, &'static str> {
    let string = value.to_string(scope).ok_or(UNREADABLE)?;
    if string.length() > limit {
        return Err(too_large);
    }
    Ok(string.to_rust_string_lossy(scope))
}

fn request_head<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: &v8::FunctionCallbackArguments<'s>,
    first: i32,
) -> Result<RequestHead, &'static str> {
    let (limit, too_large) = (net::MAX_REQUEST_HEAD, net::HEAD_TOO_LARGE);
    let method = argument_text(scope, args.get(first), limit, too_large)?;
    let url = argument_text(scope, args.get(first + 1), limit, too_large)?;
    let pairs = v8::Local::<v8::Array>::try_from(args.get(first + 2)).map_err(|_| UNREADABLE)?;
    // A name and a value for each line, the one fetch() adds among them.
    if pairs.length() as usize > 2 * (net::MAX_HEADERS + 1) {
        return Err(too_large);
    }
    let mut headers = Vec::with_capacity(pairs.length() as usize / 2);
    let mut size = 0;
    for index in (0..pairs.length()).step_by(2) {
        let name = pairs.get_index(scope, index).ok_or(UNREADABLE)?;
        let name = argument_text(scope, name, limit, too_large)?;
        let value = pairs.get_index(scope, index + 1).ok_or(UNREADABLE)?;
        let value = argument_text(scope, value, limit, too_large)?;
        if name != net::ADDED_HEADER {
            size += name.len() + value.len();
        }
        if size > limit {
            return Err(too_large);
        }
        headers.push((name, value));
    }
    Ok(RequestHead {
        method,
        url,
        headers,
    })
}

fn request_body<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    body: v8::Local<'s, v8::Value>,
) -> Result<Option<RequestBody<'s>>, &'static str> {
    if body.is_null_or_undefined() {
        return Ok(None);
    }
    if let Ok(buffer) = v8::Local::<v8::ArrayBuffer>::try_from(body) {
        // This is the private copy `body_copy_callback` made.
        if buffer.byte_length() > net::MAX_REQUEST_BODY {
            return Err(BODY_TOO_LARGE);
        }
        return Ok(Some(RequestBody::Buffer(buffer)));
    }
    let text = body.to_string(scope).ok_or(UNREADABLE)?;
    if text.length() > net::MAX_REQUEST_BODY {
        return Err(BODY_TOO_LARGE);
    }
    Ok(Some(RequestBody::Text(text)))
}

/// Checks a request held in the JavaScript queue or refused before it can be queued.
fn validate_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    _return_value: v8::ReturnValue,
) {
    let checked = request_head(scope, &args, 0).and_then(|head| {
        if let Some(RequestBody::Text(text)) = request_body(scope, args.get(3))?
            && text.utf8_length(scope) > net::MAX_REQUEST_BODY
        {
            return Err(BODY_TOO_LARGE);
        }
        net::validate_outbound(&head.method, &head.url, &head.headers)
    });
    if let Err(message) = checked {
        throw_type_error(scope, message);
    }
}

fn cancel_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    _return_value: v8::ReturnValue,
) {
    let (Some(call), Some(id)) = (
        args.get(0).number_value(scope),
        args.get(1).number_value(scope),
    ) else {
        return;
    };
    if let Some(fetches) = scope.get_slot::<net::TaskFetches>() {
        fetches.cancel(call as u64, id as u64);
    }
}

fn call_open_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut return_value: v8::ReturnValue,
) {
    let number = args.get(0).number_value(scope);
    return_value.set_bool(number.is_some_and(|number| call_open(scope, number as u64)));
}

fn body_ready_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    _return_value: v8::ReturnValue,
) {
    let Ok(number) = v8::Local::<v8::Number>::try_from(args.get(0)) else {
        return;
    };
    let number = number.value() as u64;
    if call_open(scope, number)
        && let Some(sink) = scope
            .get_slot_mut::<BodySinks>()
            .and_then(|sinks| sinks.0.get_mut().get_mut(&number))
    {
        sink.ready.get_or_insert_with(Instant::now);
    }
}

fn append_body_chunk_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut return_value: v8::ReturnValue,
) {
    let Ok(number) = v8::Local::<v8::Number>::try_from(args.get(0)) else {
        return;
    };
    let number = number.value() as u64;
    if !call_open(scope, number) {
        return;
    }
    let Some(sinks) = scope.get_slot::<BodySinks>() else {
        return;
    };
    let result = {
        // V8's byte copies use no JavaScript. Release the sink before making a JS error.
        let mut sinks = sinks.0.borrow_mut();
        let Some(sink) = sinks.get_mut(&number) else {
            return;
        };
        let Ok(data) = &mut sink.data else {
            return;
        };
        let chunk = args.get(1);
        let format = args.get(2);
        copy_body_chunk(scope, data, chunk, format).map_err(|error| {
            let message = match &error {
                BodyError::Failed(EngineError::TooLarge) => "the response body is too large",
                BodyError::Failed(EngineError::OutOfMemory) => "could not store the response body",
                BodyError::NoRoom => "no room for the response body",
                BodyError::Failed(_) if !format.is_undefined() => {
                    "could not read the response body snapshot"
                }
                BodyError::Failed(_) => "the response body stream must yield Uint8Array chunks",
            };
            sink.data = Err(error);
            message
        })
    };
    match result {
        Ok(()) => return_value.set_bool(true),
        Err(message) => {
            if let Some(message) = v8::String::new(scope, message) {
                return_value.set(v8::Exception::type_error(scope, message));
            }
        }
    }
}

fn copy_body_chunk<'s>(
    scope: &v8::PinScope<'s, '_>,
    data: &mut BodyBytes,
    chunk: v8::Local<'s, v8::Value>,
    format: v8::Local<'s, v8::Value>,
) -> Result<(), BodyError> {
    let unreadable = || BodyError::Failed(EngineError::JsException);
    if format.is_undefined() {
        let view = v8::Local::<v8::Uint8Array>::try_from(chunk).map_err(|_| unreadable())?;
        return data.extend(view.byte_length(), |tail| view.copy_contents(tail));
    }
    if !format.is_boolean() {
        return Err(unreadable());
    }
    let text = v8::Local::<v8::String>::try_from(chunk).map_err(|_| unreadable())?;
    let units = text.length();
    // Every UTF-16 code unit in a private body string needs at least one output byte,
    // including a surrogate pair (four bytes). Refuse an oversized string before scanning.
    if units > wire::MAX_JSON_BYTES.saturating_sub(data.bytes.len()) {
        return Err(BodyError::Failed(EngineError::TooLarge));
    }
    if format.is_false() {
        return data.extend(text.utf8_length(scope), |tail| {
            text.write_utf8_v2(scope, tail, v8::WriteFlags::kReplaceInvalidUtf8, None)
        });
    }
    if !text.contains_only_onebyte() {
        return Err(unreadable());
    }
    data.extend(units, |tail| {
        text.write_one_byte_v2(scope, 0, tail, v8::WriteFlags::empty());
        tail.len()
    })
}

fn can_send(scope: &v8::PinScope<'_, '_>, call: u64, answer_by: f64, guarded: bool) -> bool {
    if guarded {
        call_open(scope, call)
    } else {
        clock_millis(Instant::now()) < answer_by
    }
}

fn send_result(
    result: Result<Option<u64>, &'static str>,
    guarded: bool,
    too_late: &'static str,
) -> Result<Option<u64>, &'static str> {
    match result {
        Ok(None) if !guarded => Err(too_late),
        result => result,
    }
}

fn start_request<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: &v8::FunctionCallbackArguments<'s>,
) -> Result<Option<u64>, &'static str> {
    let call = args.get(0).number_value(scope).ok_or(UNREADABLE)? as u64;
    let head = request_head(scope, args, 1)?;
    let body = match request_body(scope, args.get(4))? {
        None => None,
        Some(RequestBody::Text(text)) => {
            let bytes = text.to_rust_string_lossy(scope).into_bytes();
            if bytes.len() > net::MAX_REQUEST_BODY {
                return Err(BODY_TOO_LARGE);
            }
            Some(bytes)
        }
        Some(RequestBody::Buffer(buffer)) => Some(buffer_bytes(scope, buffer).ok_or(UNREADABLE)?),
    };
    let request = net::outbound(head.method, &head.url, head.headers, body)?;
    let answer_by = args.get(5).number_value(scope).ok_or(UNREADABLE)?;
    let guarded = args.get(6).is_true();
    let result = scope
        .get_slot::<net::TaskFetches>()
        .ok_or(UNREADABLE)?
        .start(call, request, || can_send(scope, call, answer_by, guarded));
    send_result(result, guarded, TOO_LATE)
}

const READ_TOO_LATE: &str = "get() did not read: the call has waited too long for its answer";

/// Asks the net thread for a file of a binding and returns the request's number.
/// `workers.js` has checked the key.
fn read_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut return_value: v8::ReturnValue,
) {
    match read_request(scope, &args) {
        Ok(Some(id)) => return_value.set_double(id as f64),
        Ok(None) => (),
        Err(message) => throw_type_error(scope, message),
    }
}

fn read_request<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: &v8::FunctionCallbackArguments<'s>,
) -> Result<Option<u64>, &'static str> {
    let call = args.get(0).number_value(scope).ok_or(UNREADABLE)? as u64;
    let file = net::FileRead {
        binding: args.get(1).to_rust_string_lossy(scope),
        key: args.get(2).to_rust_string_lossy(scope),
    };
    let answer_by = args.get(3).number_value(scope).ok_or(UNREADABLE)?;
    let guarded = args.get(4).is_true();
    let result = scope
        .get_slot::<net::TaskFetches>()
        .ok_or(UNREADABLE)?
        .read(call, file, || can_send(scope, call, answer_by, guarded));
    send_result(result, guarded, READ_TOO_LATE)
}

/// The call is over: what is left of its requests is dropped.
fn over(scope: &mut v8::PinScope<'_, '_>, number: u64) {
    if let Some(sinks) = scope.get_slot_mut::<BodySinks>() {
        sinks.0.get_mut().remove(&number);
    }
    if let Some(owners) = scope.get_slot_mut::<CallOwners>() {
        owners.0.remove(&number);
    }
    if let Some(fetches) = scope.get_slot::<net::TaskFetches>() {
        fetches.end_call(number);
    }
}

fn timer_time_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut return_value: v8::ReturnValue,
) {
    return_value.set_double(f64::INFINITY);
    let (Some(number), Some(delay)) = (
        args.get(0).number_value(scope),
        args.get(1).number_value(scope),
    ) else {
        return;
    };
    if let Some(nanos) = timer_nanos(scope, number as u64, delay) {
        // V8's BigInt API takes the least significant 64-bit word first.
        let words = [nanos as u64, (nanos >> u64::BITS) as u64];
        if let Some(value) = v8::BigInt::new_from_words(scope, false, &words) {
            return_value.set(value.into());
        }
    }
}

/// A timer is due at an exact nanosecond on the Host clock, before its call's deadline.
fn timer_nanos(scope: &v8::PinScope<'_, '_>, number: u64, millis: f64) -> Option<u128> {
    let owner = scope.get_slot::<CallOwners>()?.0.get(&number)?;
    if owner.reader_ended() || millis < 0.0 || millis.fract() != 0.0 {
        return None;
    }
    // Delays are whole milliseconds. Values that saturate u128 also exceed u64 seconds.
    let millis = millis as u128;
    let millis_per_sec = Duration::from_secs(1).as_millis();
    let seconds = u64::try_from(millis / millis_per_sec).ok()?;
    let delay = Duration::from_secs(seconds)
        .checked_add(Duration::from_millis((millis % millis_per_sec) as u64))?;
    let at = Instant::now().checked_add(delay)?;
    if at >= owner.answer_by {
        return None;
    }
    Some(at.checked_duration_since(*CLOCK)?.as_nanos())
}

/// Makes a call's record the data that V8 keeps with what is queued from here on, and gives back
/// to it while it runs.
fn enter_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    _return_value: v8::ReturnValue,
) {
    scope.set_continuation_preserved_embedder_data(args.get(0));
}

/// The record of the call whose code is running; undefined outside every call.
fn current_callback(
    scope: &mut v8::PinScope<'_, '_>,
    _args: v8::FunctionCallbackArguments,
    mut return_value: v8::ReturnValue,
) {
    return_value.set(scope.get_continuation_preserved_embedder_data());
}

/// Writes what a microtask or event listener threw to the task's log.
fn report_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    _return_value: v8::ReturnValue,
) {
    let thrown = args.get(0);
    let Some(call) = call_reporting() else {
        return;
    };
    let headline = if args.get(1).is_true() {
        LISTENER_THREW
    } else {
        MICROTASK_THREW
    };
    let line = reason::thrown_value(scope, call.room(), &call.run, headline, thrown);
    record_unless_stopped(&call.run, line);
}

/// A request's body as a new `ArrayBuffer`: the bytes of its Base64 when the second argument is
/// true, or else the UTF-8 of its text.
fn body_bytes_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut return_value: v8::ReturnValue,
) {
    let body = args.get(0).to_rust_string_lossy(scope);
    let bytes = if args.get(1).is_true() {
        body::from_base64(&body)
    } else {
        body.into_bytes()
    };
    return_value.set(array_buffer(scope, bytes).into());
}

/// A new `ArrayBuffer` that holds `bytes`, which are not copied.
fn array_buffer<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    bytes: Vec<u8>,
) -> v8::Local<'s, v8::ArrayBuffer> {
    let store = v8::ArrayBuffer::new_backing_store_from_vec(bytes).make_shared();
    v8::ArrayBuffer::with_backing_store(scope, &store)
}

/// A copy of the bytes of an `ArrayBuffer`.
fn buffer_bytes<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    buffer: v8::Local<'s, v8::ArrayBuffer>,
) -> Option<Vec<u8>> {
    let mut bytes = vec![0; buffer.byte_length()];
    // An empty one may be a detached one, which takes no view.
    if !bytes.is_empty() {
        v8::Uint8Array::new(scope, buffer, 0, bytes.len())?.copy_contents(&mut bytes);
    }
    Some(bytes)
}

/// The bytes of an `ArrayBuffer` or of a view of one, which `fetch()` was given as a body, in a
/// new `ArrayBuffer`. Throws for more than a request body may have, before it copies them.
fn body_copy_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut return_value: v8::ReturnValue,
) {
    let source = args.get(0);
    let bytes = if let Ok(view) = v8::Local::<v8::ArrayBufferView>::try_from(source) {
        let shared = view
            .buffer(scope)
            .is_some_and(|buffer| v8::Local::<v8::Value>::from(buffer).is_shared_array_buffer());
        // A view of a SharedArrayBuffer is refused as one itself is.
        if shared {
            Err(SHARED_BODY)
        } else if view.byte_length() > net::MAX_REQUEST_BODY {
            Err(BODY_TOO_LARGE)
        } else {
            let mut bytes = vec![0; view.byte_length()];
            view.copy_contents(&mut bytes);
            Ok(bytes)
        }
    } else if let Ok(buffer) = v8::Local::<v8::ArrayBuffer>::try_from(source) {
        if buffer.byte_length() > net::MAX_REQUEST_BODY {
            Err(BODY_TOO_LARGE)
        } else {
            buffer_bytes(scope, buffer).ok_or(UNREADABLE)
        }
    } else {
        Err(UNREADABLE)
    };
    match bytes {
        Ok(bytes) => return_value.set(array_buffer(scope, bytes).into()),
        Err(message) => throw_type_error(scope, message),
    }
}

/// The text of a body, decoded as Fetch decodes UTF-8: of a request's, given as Base64, or of a
/// fetched response's, given as its `ArrayBuffer`. With a second argument of true, null instead
/// of the text of bytes that are not UTF-8.
fn body_text_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut return_value: v8::ReturnValue,
) {
    let content = args.get(0);
    let bytes = match v8::Local::<v8::ArrayBuffer>::try_from(content) {
        Ok(buffer) => buffer_bytes(scope, buffer),
        Err(_) => Some(body::from_base64(&content.to_rust_string_lossy(scope))),
    };
    let Some(bytes) = bytes else {
        return throw_type_error(scope, "the body could not be read");
    };
    let text = String::from_utf8_lossy(&bytes);
    // Borrowed exactly when nothing was replaced.
    if args.get(1).is_true() && matches!(text, std::borrow::Cow::Owned(_)) {
        return return_value.set_null();
    }
    match v8::String::new(scope, &text) {
        Some(text) => return_value.set(text.into()),
        None => throw_type_error(scope, "the body is too large to be a string"),
    }
}

fn throw_type_error(scope: &mut v8::PinScope<'_, '_>, message: &str) {
    if let Some(message) = v8::String::new(scope, message) {
        let error = v8::Exception::type_error(scope, message);
        scope.throw_exception(error);
    }
}

fn function<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    object: v8::Local<'s, v8::Object>,
    name: &str,
) -> Option<v8::Local<'s, v8::Value>> {
    let name = v8::String::new(scope, name)?;
    object.get(scope, name.into())
}

impl<'s> Adapter<'s> {
    /// The default export and its `fetch`, if it is an object that has one. `None` is what
    /// reading them threw.
    pub(crate) fn fetcher(
        self,
        scope: &mut v8::PinScope<'s, '_>,
        namespace: v8::Local<'s, v8::Object>,
    ) -> Option<Option<Fetcher<'s>>> {
        let default = function(scope, namespace, "default")?;
        if default.is_function() {
            return Some(None);
        }
        let Ok(default) = v8::Local::<v8::Object>::try_from(default) else {
            return Some(None);
        };
        let fetch = function(scope, default, "fetch")?;
        Some(fetch.try_into().ok().map(|fetch| Fetcher {
            adapter: self,
            default,
            fetch,
        }))
    }
}

impl<'s> Fetcher<'s> {
    /// Puts the object of each binding into `env`, which is not yet frozen.
    pub(crate) fn bind(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        env: v8::Local<'s, v8::Object>,
        names: &[String],
    ) -> Option<()> {
        let receiver: v8::Local<v8::Value> = v8::undefined(scope).into();
        for name in names {
            let name = v8::String::new(scope, name)?;
            let object = self.adapter.binding.call(scope, receiver, &[name.into()])?;
            if env.create_data_property(scope, name.into(), object) != Some(true) {
                return None;
            }
        }
        Some(())
    }

    pub(crate) fn keep(&self, scope: &mut v8::PinScope<'_, '_>) -> FetcherGlobals {
        scope.set_slot(CallOwners::default());
        scope.set_slot(BodySinks::default());
        FetcherGlobals {
            call: v8::Global::new(scope, self.adapter.call),
            output: v8::Global::new(scope, self.adapter.output),
            body_turn: v8::Global::new(scope, self.adapter.body_turn),
            fire: v8::Global::new(scope, self.adapter.fire),
            head: v8::Global::new(scope, self.adapter.head),
            body: v8::Global::new(scope, self.adapter.body),
            failed: v8::Global::new(scope, self.adapter.failed),
            file: v8::Global::new(scope, self.adapter.file),
            default: v8::Global::new(scope, self.default),
            fetch: v8::Global::new(scope, self.fetch),
            waiting: Vec::new(),
            last_number: 0,
        }
    }
}

/// An `env` for a Pod without environment variables.
pub(crate) fn empty_env<'s>(scope: &mut v8::PinScope<'s, '_>) -> Option<v8::Local<'s, v8::Object>> {
    let null = v8::null(scope);
    let env = v8::Object::with_prototype_and_properties(scope, null.into(), &[], &[]);
    (env.set_integrity_level(scope, v8::IntegrityLevel::Frozen) == Some(true)).then_some(env)
}

/// Runs what the task queued, unless the run has stopped. An error says it was stopped,
/// before or while doing so: then nothing may enter V8 for this run again. The interrupt that
/// stopped it is used up, so nothing would stop what ran next. A failing reaction may call a
/// reject function supplied by the task. V8 reports exceptions that escape the job through
/// `report_nothing` and continues.
pub(crate) fn run_microtasks(
    scope: &mut v8::PinScope<'_, '_>,
    run: &DeadlineToken,
) -> Result<(), EngineError> {
    stopped(run)?;
    scope.perform_microtask_checkpoint();
    stopped(run)
}

fn stopped(run: &DeadlineToken) -> Result<(), EngineError> {
    match run.is_stopped() {
        false => Ok(()),
        // The token's outcome, not this, says whether it was the deadline or a kill.
        true => Err(EngineError::DeadlineExceeded),
    }
}

/// Ends what V8 keeps with queued work, so that nothing outside a turn carries a record.
fn leave_record(scope: &mut v8::PinScope<'_, '_>) {
    let undefined = v8::undefined(scope);
    scope.set_continuation_preserved_embedder_data(undefined.into());
}

/// What `fetch` gave the first turn of a call. While what the call queued runs, no more than
/// this is held of it.
pub(crate) struct Called {
    /// The number the call's later turns, and its requests, go by.
    number: u64,
    /// None: it threw.
    returned: Option<v8::Global<v8::Value>>,
    record: v8::Global<v8::Value>,
    syntax_error: bool,
}

impl FetcherGlobals {
    /// The first turn of a call, up to what it queued: calls `fetch`.
    pub(crate) fn enter<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        turn: &mut Turn<'_>,
        input: v8::Local<'s, v8::Value>,
        env: v8::Local<'s, v8::Object>,
        answer_by: Instant,
        wake: Option<CallerWakeWeak>,
    ) -> Called {
        let mut syntax_error = false;
        let receiver: v8::Local<v8::Value> = v8::undefined(scope).into();
        self.last_number += 1;
        let number = self.last_number;
        if let Some(owners) = scope.get_slot_mut::<CallOwners>() {
            owners.0.insert(number, CallOwner { answer_by, wake });
        }
        let returned = {
            let adapter = v8::Local::new(scope, &self.call);
            let fetch = v8::Local::new(scope, &self.fetch);
            let default = v8::Local::new(scope, &self.default);
            let numbered = v8::Number::new(scope, number as f64);
            let answer_by = v8::Number::new(scope, clock_millis(answer_by));
            v8::tc_scope!(let try_catch, scope);
            let returned = adapter.call(
                try_catch,
                receiver,
                &[
                    numbered.into(),
                    answer_by.into(),
                    fetch.into(),
                    default.into(),
                    input,
                    env.into(),
                ],
            );
            if returned.is_none() {
                let exception = try_catch.exception();
                if is_syntax_error(try_catch, turn.syntax_error_prototype, exception) {
                    syntax_error = true;
                }
                let caught = caught!(try_catch);
                // Recorded before what the call queued can use up the call's log.
                let line = reason::thrown(try_catch, turn.room, turn.run, THREW, caught);
                record_unless_stopped(turn.run, line);
            }
            returned
        };
        let record = scope.get_continuation_preserved_embedder_data();
        leave_record(scope);
        Called {
            number,
            returned: returned.map(|returned| v8::Global::new(scope, returned)),
            record: v8::Global::new(scope, record),
            syntax_error,
        }
    }

    /// The rest of the first turn of a call: runs the microtasks, and writes the Response of
    /// every call of the task that has one now.
    pub(crate) fn finish<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        turn: &mut Turn<'_>,
        called: Called,
    ) -> Result<Ran, EngineError> {
        // What the call queued runs now, within its time.
        run_microtasks(scope, turn.run)?;
        let mut ran = Ran::default();
        // The handles of this call's answer are let go of before the waiting calls are looked
        // at.
        let own = {
            v8::scope!(let scope, scope);
            let number = called.number;
            let own = self.own(scope, turn, called);
            // A call answered in its own turn ends here, before its answer goes out.
            if matches!(own, Own::Answered(_)) {
                over(scope, number);
            }
            own
        };
        ran.own = Some(own);
        self.settle(scope, turn, &mut ran)?;
        Ok(ran)
    }

    /// What the first turn of a call said of it.
    fn own<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        turn: &mut Turn<'_>,
        called: Called,
    ) -> Own {
        let number = called.number;
        let syntax_error = called.syntax_error;
        let returned = called
            .returned
            .map(|returned| v8::Local::new(scope, returned));
        let record = v8::Local::new(scope, called.record);
        let record = v8::Local::<v8::Object>::try_from(record).ok();
        let imported = module::dynamic_import_was_rejected()
            || record.is_some_and(|record| used_import(scope, record));
        let answers = turn.answers;
        let failed =
            |error, syntax_error| Own::Answered(Answer::new(Err(error), syntax_error, answers));
        match (returned, record) {
            (Some(_), _) if imported => {
                if let Some(record) = record {
                    close(scope, record);
                }
                turn.failures
                    .extend(reason::fixed(turn.run, FAILED, module::DYNAMIC_IMPORT));
                failed(EngineError::UnsupportedImport, false)
            }
            (Some(returned), Some(record)) => {
                match self.answer(scope, turn, number, record, returned, syntax_error) {
                    AnswerProgress::Done(answer) => Own::Answered(answer),
                    progress => {
                        let returned = matches!(progress, AnswerProgress::Pending)
                            .then(|| v8::Global::new(scope, returned));
                        self.waiting.push(WaitingCall {
                            number,
                            record: v8::Global::new(scope, record),
                            returned,
                        });
                        Own::Waiting(number)
                    }
                }
            }
            (_, record) => {
                if let Some(record) = record {
                    close(scope, record);
                }
                failed(EngineError::JsException, syntax_error)
            }
        }
    }

    /// A later turn of a waiting call: runs its earliest timer and the microtasks, and writes
    /// the Response of every call of the task that has one now.
    pub(crate) fn fire<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        turn: &mut Turn<'_>,
        number: u64,
    ) -> Result<Ran, EngineError> {
        let mut ran = Ran::default();
        let Some(index) = self.waiting.iter().position(|call| call.number == number) else {
            return Ok(ran);
        };
        // The record and the timer's function are let go of before what the callback queued runs.
        {
            v8::scope!(let scope, scope);
            let record = v8::Local::new(scope, &self.waiting[index].record);
            let fire = v8::Local::new(scope, &self.fire);
            let receiver = v8::undefined(scope).into();
            // The callback, and what it queues, are the record's.
            scope.set_continuation_preserved_embedder_data(record.into());
            v8::tc_scope!(let try_catch, scope);
            // What a timer throws fails no call: it goes to the task's log.
            if fire.call(try_catch, receiver, &[record.into()]).is_none() {
                let caught = caught!(try_catch);
                let line = reason::thrown(try_catch, turn.room, turn.run, TIMER_THREW, caught);
                record_unless_stopped(turn.run, line);
            }
        }
        leave_record(scope);
        run_microtasks(scope, turn.run)?;
        if module::dynamic_import_was_rejected() {
            let record = v8::Local::new(scope, &self.waiting[index].record);
            set_imported(scope, record);
        }
        self.settle(scope, turn, &mut ran)?;
        Ok(ran)
    }

    /// A later turn of a waiting call: gives its requests what came for them, runs the
    /// microtasks, and writes the Response of every call of the task that has one now.
    pub(crate) fn deliver<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        turn: &mut Turn<'_>,
        number: u64,
        events: &mut [net::Event],
    ) -> Result<Ran, EngineError> {
        let mut ran = Ran::default();
        let Some(index) = self.waiting.iter().position(|call| call.number == number) else {
            return Ok(ran);
        };
        // The record and the handles of what came are let go of before what was queued runs.
        {
            v8::scope!(let scope, scope);
            let record = v8::Local::new(scope, &self.waiting[index].record);
            scope.set_continuation_preserved_embedder_data(record.into());
            for event in events {
                stopped(turn.run)?;
                if event.cancelled() {
                    continue;
                }
                let receiver = v8::undefined(scope).into();
                let id = v8::Number::new(scope, event.id as f64).into();
                v8::tc_scope!(let try_catch, scope);
                let taken = match &mut event.kind {
                    net::EventKind::Head {
                        status,
                        reason,
                        headers,
                    } => {
                        let status = v8::Number::new(try_catch, f64::from(*status)).into();
                        let reason = latin1(try_catch, reason);
                        let mut pairs: Vec<v8::Local<v8::Value>> =
                            Vec::with_capacity(headers.len() * 2);
                        for (name, value) in headers.iter() {
                            pairs.push(latin1(try_catch, name.as_bytes()));
                            pairs.push(value_text(try_catch, value));
                        }
                        let pairs = v8::Array::new_with_elements(try_catch, &pairs).into();
                        v8::Local::new(try_catch, &self.head).call(
                            try_catch,
                            receiver,
                            &[record.into(), id, status, reason, pairs],
                        )
                    }
                    net::EventKind::Body(bytes) => {
                        // The bytes are the module's from here on: an event is delivered once.
                        let bytes = array_buffer(try_catch, std::mem::take(bytes)).into();
                        v8::Local::new(try_catch, &self.body).call(
                            try_catch,
                            receiver,
                            &[record.into(), id, bytes],
                        )
                    }
                    net::EventKind::File(content) => {
                        let content: v8::Local<v8::Value> = match content.take() {
                            Some(bytes) => array_buffer(try_catch, bytes).into(),
                            None => v8::null(try_catch).into(),
                        };
                        v8::Local::new(try_catch, &self.file).call(
                            try_catch,
                            receiver,
                            &[record.into(), id, content],
                        )
                    }
                    net::EventKind::Failed(why) => {
                        let why = latin1(try_catch, why.as_bytes());
                        v8::Local::new(try_catch, &self.failed).call(
                            try_catch,
                            receiver,
                            &[record.into(), id, why],
                        )
                    }
                };
                if taken.is_none() {
                    let caught = caught!(try_catch);
                    let line =
                        reason::thrown(try_catch, turn.room, turn.run, RESPONSE_THREW, caught);
                    record_unless_stopped(turn.run, line);
                }
                if let Some(fetches) = try_catch.get_slot::<net::TaskFetches>() {
                    fetches.received(event);
                }
            }
        }
        leave_record(scope);
        run_microtasks(scope, turn.run)?;
        if module::dynamic_import_was_rejected() {
            let record = v8::Local::new(scope, &self.waiting[index].record);
            set_imported(scope, record);
        }
        self.settle(scope, turn, &mut ran)?;
        Ok(ran)
    }

    /// Lets go of a call that stopped waiting without an answer. Nothing of the module's runs:
    /// its record keeps no timer, though a continuation may keep the record.
    pub(crate) fn forget(&mut self, scope: &mut v8::PinScope<'_, '_>, number: u64) {
        if let Some(index) = self.waiting.iter().position(|call| call.number == number) {
            let call = self.waiting.swap_remove(index);
            let record = v8::Local::new(scope, &call.record);
            close(scope, record);
            over(scope, number);
        }
    }

    /// Enters the private reader only for the call whose body is ready.
    pub(crate) fn collect_body<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        turn: &mut Turn<'_>,
        number: u64,
    ) -> Result<Ran, EngineError> {
        let mut ran = Ran::default();
        let Some(index) = self
            .waiting
            .iter()
            .position(|call| call.number == number && call.returned.is_none())
        else {
            return Ok(ran);
        };
        stopped(turn.run)?;
        if let Some(sink) = scope
            .get_slot_mut::<BodySinks>()
            .and_then(|sinks| sinks.0.get_mut().get_mut(&number))
        {
            sink.ready = None;
        }
        if call_open(scope, number) {
            let record = v8::Local::new(scope, &self.waiting[index].record);
            scope.set_continuation_preserved_embedder_data(record.into());
            let receiver = v8::undefined(scope).into();
            let collect = v8::Local::new(scope, &self.body_turn);
            let mut syntax_error = false;
            let result = {
                v8::tc_scope!(let try_catch, scope);
                let result = collect.call(try_catch, receiver, &[record.into()]);
                if result.is_none() {
                    let exception = try_catch.exception();
                    syntax_error =
                        is_syntax_error(try_catch, turn.syntax_error_prototype, exception);
                    let caught = caught!(try_catch);
                    turn.failures.extend(reason::thrown(
                        try_catch, turn.room, turn.run, FAILED, caught,
                    ));
                }
                result.map(|value| v8::Global::new(try_catch, value))
            };
            leave_record(scope);
            run_microtasks(scope, turn.run)?;
            if module::dynamic_import_was_rejected() {
                set_imported(scope, record);
            }
            let result = result.map(|value| v8::Local::new(scope, value));
            if call_open(scope, number)
                && !used_import(scope, record)
                && !result.is_some_and(|value| value.is_false())
            {
                let data = scope
                    .get_slot_mut::<BodySinks>()
                    .and_then(|sinks| sinks.0.get_mut().remove(&number))
                    .ok_or(BodyError::Failed(EngineError::JsException))
                    .and_then(|sink| sink.data);
                let output = data.and_then(|data| match result {
                    Some(metadata) => finish_body(scope, turn, metadata, data, true),
                    None => Err(BodyError::Failed(EngineError::JsException)),
                });
                stopped(turn.run)?;
                let answer = body_answer(turn, output, syntax_error);
                close(scope, record);
                over(scope, number);
                self.waiting.remove(index);
                ran.settled.push(Settled { number, answer });
            }
        }
        self.settle(scope, turn, &mut ran)?;
        Ok(ran)
    }

    /// Answers the waiting calls that have what they waited for, and notes when the others have
    /// their next timer. A turn may make any call of the task ready to answer. Here alone is
    /// decided whether one is in time: its answer then goes out, even if the turn ends later, and
    /// one that is not stays with the others, without an answer that would take room, for the end
    /// of the turn to let go of.
    fn settle<'s>(
        &mut self,
        scope: &mut v8::PinScope<'s, '_>,
        turn: &mut Turn<'_>,
        ran: &mut Ran,
    ) -> Result<(), EngineError> {
        let mut index = 0;
        while index < self.waiting.len() {
            stopped(turn.run)?;
            // One call's handles at a time: a turn may settle every call of the task.
            v8::scope!(let scope, scope);
            let call = &self.waiting[index];
            let number = call.number;
            let record = v8::Local::new(scope, &call.record);
            let returned = call
                .returned
                .as_ref()
                .map(|returned| v8::Local::new(scope, returned));
            let handler_pending = returned.is_some_and(|value| {
                v8::Local::<v8::Promise>::try_from(value)
                    .is_ok_and(|promise| promise.state() == v8::PromiseState::Pending)
            });
            if !call_open(scope, number) || handler_pending {
                ran.waiting.push(waiting_work(scope, record, number));
                index += 1;
                continue;
            }
            let progress = if used_import(scope, record) {
                close(scope, record);
                turn.failures
                    .extend(reason::fixed(turn.run, FAILED, module::DYNAMIC_IMPORT));
                AnswerProgress::Done(Answer::with_output(
                    Output::Failed(EngineError::UnsupportedImport),
                    false,
                ))
            } else if let Some(returned) = returned {
                self.answer(scope, turn, number, record, returned, false)
            } else {
                AnswerProgress::Pending
            };
            match progress {
                AnswerProgress::Done(answer) => {
                    self.waiting.remove(index);
                    over(scope, number);
                    ran.settled.push(Settled { number, answer });
                }
                progress => {
                    if matches!(progress, AnswerProgress::Collect) {
                        self.waiting[index].returned = None;
                    }
                    ran.waiting.push(waiting_work(scope, record, number));
                    index += 1;
                }
            }
        }
        Ok(())
    }

    /// Observes a handler's result, and either writes the response or parks its body.
    fn answer<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        turn: &mut Turn<'_>,
        number: u64,
        record: v8::Local<'s, v8::Object>,
        returned: v8::Local<'s, v8::Value>,
        mut syntax_error: bool,
    ) -> AnswerProgress {
        let response = match v8::Local::<v8::Promise>::try_from(returned) {
            Err(_) => returned,
            Ok(promise) if promise.state() == v8::PromiseState::Fulfilled => promise.result(scope),
            Ok(promise) if promise.state() == v8::PromiseState::Pending => {
                return AnswerProgress::Pending;
            }
            Ok(promise) => {
                close(scope, record);
                let thrown = promise.result(scope);
                if is_syntax_error(scope, turn.syntax_error_prototype, Some(thrown)) {
                    syntax_error = true;
                }
                turn.failures.extend(reason::thrown_value(
                    scope, turn.room, turn.run, THREW, thrown,
                ));
                return AnswerProgress::Done(Answer::with_output(
                    Output::Failed(EngineError::JsException),
                    syntax_error,
                ));
            }
        };

        let write = v8::Local::new(scope, &self.output);
        let receiver = v8::undefined(scope).into();
        v8::tc_scope!(let try_catch, scope);
        // The adapter only closes terminal returns. A collector starts in its own turn.
        let Some(output) = write.call(try_catch, receiver, &[record.into(), response]) else {
            let caught = caught!(try_catch);
            turn.failures.extend(reason::thrown(
                try_catch, turn.room, turn.run, THREW, caught,
            ));
            // The output adapter may have thrown before closing the record.
            if !try_catch.has_terminated() && !turn.run.is_stopped() {
                try_catch.reset();
                close(try_catch, record);
            }
            return AnswerProgress::Done(Answer::with_output(
                Output::Failed(EngineError::JsException),
                syntax_error,
            ));
        };
        if output.is_false() {
            return AnswerProgress::Pending;
        }
        if output.is_true() {
            if let Some(sinks) = try_catch.get_slot_mut::<BodySinks>() {
                sinks.0.get_mut().insert(
                    number,
                    BodySink {
                        ready: Some(Instant::now()),
                        data: BodyBytes::new(turn.answers),
                    },
                );
                return AnswerProgress::Collect;
            }
            close(try_catch, record);
            return AnswerProgress::Done(Answer::with_output(
                Output::Failed(EngineError::JsException),
                false,
            ));
        }
        if output.is_null() {
            turn.failures.extend(reason::fixed(
                turn.run,
                FAILED,
                "it did not return a Response",
            ));
            return AnswerProgress::Done(Answer::with_output(
                Output::Failed(EngineError::InvalidJson),
                syntax_error,
            ));
        }
        AnswerProgress::Done(immediate_response(try_catch, turn, output))
    }
}

fn waiting_work<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    record: v8::Local<'s, v8::Object>,
    number: u64,
) -> WaitingWork {
    WaitingWork {
        number,
        next: next_timer(scope, record),
        body_ready: scope
            .get_slot::<BodySinks>()
            .and_then(|sinks| sinks.0.borrow().get(&number)?.ready),
    }
}

fn immediate_response<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    turn: &mut Turn<'_>,
    packet: v8::Local<'s, v8::Value>,
) -> Answer {
    let failed = BodyError::Failed;
    let output = (|| {
        let object = v8::Local::<v8::Object>::try_from(packet)
            .map_err(|_| failed(EngineError::InvalidJson))?;
        let body = property(scope, object, "body").ok_or(failed(EngineError::InvalidJson))?;
        let view = v8::Local::<v8::Uint8Array>::try_from(body).ok();
        let write_json = match view {
            Some(view) => {
                if let Some(text) = fixed_response_text(scope, view)? {
                    let key =
                        v8::String::new(scope, "body").ok_or(failed(EngineError::InvalidJson))?;
                    // The output adapter returns an object with its own body data property.
                    if object.set(scope, key.into(), text.into()) != Some(true) {
                        return Err(failed(EngineError::InvalidJson));
                    }
                    true
                } else {
                    false
                }
            }
            None => true,
        };
        if write_json {
            let reflect = v8::Local::new(scope, turn.reflect_own_keys);
            match json::serialize_worker_response(scope, packet, reflect, turn.run.deadline()) {
                Ok(bytes) => {
                    return Ok(match turn.answers.hold(bytes.len()) {
                        Some(held) => Output::Held(bytes, held),
                        None => Output::NoRoom,
                    });
                }
                Err(Unsent::Failed(EngineError::TooLarge))
                    if view.is_some() || body.is_string() => {}
                Err(error) => return Err(failed(error.into_error())),
            }
        }
        // The bytes are invalid UTF-8 or the escaped form exceeds the output limit.
        let mut data = BodyBytes::new(turn.answers)?;
        if let Some(view) = view {
            data.extend(view.byte_length(), |tail| view.copy_contents(tail))?;
        } else {
            let text = v8::Local::<v8::String>::try_from(body)
                .map_err(|_| failed(EngineError::InvalidJson))?;
            if text.length() > wire::MAX_JSON_BYTES {
                return Err(failed(EngineError::TooLarge));
            }
            data.extend(text.utf8_length(scope), |tail| {
                text.write_utf8_v2(scope, tail, v8::WriteFlags::kReplaceInvalidUtf8, None)
            })?;
        }
        let metadata = response_metadata(scope, object).ok_or(failed(EngineError::InvalidJson))?;
        finish_body(scope, turn, metadata.into(), data, false)
    })();
    body_answer(turn, output, false)
}

/// Reads the adapter's private byte view without first making a second native buffer.
fn fixed_response_text<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    view: v8::Local<'s, v8::Uint8Array>,
) -> Result<Option<v8::Local<'s, v8::String>>, BodyError> {
    let length = view.byte_length();
    if length > wire::MAX_JSON_BYTES {
        return Err(BodyError::Failed(EngineError::TooLarge));
    }
    let unreadable = BodyError::Failed(EngineError::InvalidJson);
    let buffer = view.buffer(scope).ok_or(unreadable)?;
    if !v8::Local::<v8::Value>::from(buffer).is_array_buffer()
        || buffer.is_resizable_by_user_javascript()
        || buffer.was_detached()
    {
        return Err(BodyError::Failed(EngineError::InvalidJson));
    }
    let backing = buffer.get_backing_store();
    let mut scratch = [0; v8::TYPED_ARRAY_MAX_SIZE_IN_HEAP];
    let bytes = view.get_contents(&mut scratch);
    if bytes.len() != length {
        return Err(BodyError::Failed(EngineError::InvalidJson));
    }
    if std::str::from_utf8(bytes).is_err() {
        return Ok(None);
    }
    // The on-heap case uses scratch. An off-heap view stays valid through string allocation
    // because the fixed backing store remains pinned. Nothing here enters JavaScript.
    let text = v8::String::new_from_utf8(scope, bytes, v8::NewStringType::Normal)
        .ok_or(BodyError::Failed(EngineError::OutOfMemory));
    drop(backing);
    text.map(Some)
}

fn response_metadata<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    packet: v8::Local<'s, v8::Object>,
) -> Option<v8::Local<'s, v8::Object>> {
    let status = v8::String::new(scope, "status")?;
    let headers = v8::String::new(scope, "headers")?;
    let values = [
        packet.get(scope, status.into())?,
        packet.get(scope, headers.into())?,
    ];
    let keys = [status.into(), headers.into()];
    let null = v8::null(scope);
    Some(v8::Object::with_prototype_and_properties(
        scope,
        null.into(),
        &keys,
        &values,
    ))
}

fn finish_body<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    turn: &Turn<'_>,
    metadata: v8::Local<'s, v8::Value>,
    data: BodyBytes,
    try_text: bool,
) -> Result<Output, BodyError> {
    let BodyBytes { mut bytes, held } = data;
    trim_response_buffer(&mut bytes, &held);
    let reflect = v8::Local::new(scope, turn.reflect_own_keys);
    let deadline = turn.run.deadline();
    let mut metadata = json::serialize_held(scope, metadata, reflect, deadline, &held)?;
    if metadata
        .len()
        .checked_add(bytes.len())
        .is_none_or(|length| length > wire::MAX_JSON_BYTES)
    {
        return Err(BodyError::Failed(EngineError::TooLarge));
    }
    let text = try_text && json::try_write_response_text(&mut metadata, &bytes, &held, deadline)?;
    trim_response_buffer(&mut metadata, &held);
    if text {
        let capacity = bytes.capacity();
        drop(bytes);
        held.release(capacity);
        return Ok(Output::Held(metadata, held));
    }
    let metadata =
        String::from_utf8(metadata).map_err(|_| BodyError::Failed(EngineError::InvalidJson))?;
    Ok(Output::HeldBytes {
        metadata,
        body: bytes,
        held,
    })
}

fn trim_response_buffer(bytes: &mut Vec<u8>, held: &Hold) {
    let before = bytes.capacity();
    bytes.shrink_to_fit();
    held.release(before - bytes.capacity());
}

fn body_answer(
    turn: &mut Turn<'_>,
    result: Result<Output, BodyError>,
    syntax_error: bool,
) -> Answer {
    let output = match result {
        Ok(output) => output,
        Err(BodyError::NoRoom) => Output::NoRoom,
        Err(BodyError::Failed(error)) => {
            let why = match error {
                EngineError::TooLarge => Some("the response is larger than the output limit"),
                EngineError::OutOfMemory => Some("the Host could not get memory for its result"),
                _ => None,
            };
            turn.failures
                .extend(why.and_then(|why| reason::fixed(turn.run, FAILED, why)));
            Output::Failed(error)
        }
    };
    Answer::with_output(output, syntax_error)
}

/// The value of a header of a fetched response: its UTF-8 text, as the values of a received
/// request are read and as strings are written again, so that the same bytes go on. Bytes that are
/// not UTF-8 become a string whose units are the bytes.
fn value_text<'s>(scope: &mut v8::PinScope<'s, '_>, bytes: &[u8]) -> v8::Local<'s, v8::Value> {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return latin1(scope, bytes);
    };
    v8::String::new(scope, text)
        .unwrap_or_else(|| v8::String::empty(scope))
        .into()
}

/// A string whose units are the bytes. A reason phrase is always read so: a `statusText` given to
/// a Response takes no unit above U+00FF.
fn latin1<'s>(scope: &mut v8::PinScope<'s, '_>, bytes: &[u8]) -> v8::Local<'s, v8::Value> {
    v8::String::new_from_one_byte(scope, bytes, v8::NewStringType::Normal)
        .unwrap_or_else(|| v8::String::empty(scope))
        .into()
}

/// The call's record keeps no timer and no request once the call is over, so that none that
/// waits is started. These are data properties of its own, so setting them runs no JavaScript.
fn close<'s>(scope: &mut v8::PinScope<'s, '_>, record: v8::Local<'s, v8::Object>) {
    let null: v8::Local<v8::Value> = v8::null(scope).into();
    if let Some(state) = property(scope, record, "responseBody")
        .and_then(|value| v8::Local::<v8::Object>::try_from(value).ok())
        && let Some(cell) = property(scope, state, "cell")
            .and_then(|value| v8::Local::<v8::Object>::try_from(value).ok())
        && let Some(key) = v8::String::new(scope, "state")
    {
        let _ = cell.set(scope, key.into(), null);
    }
    let done: v8::Local<v8::Value> = v8::Boolean::new(scope, true).into();
    let infinity: v8::Local<v8::Value> = v8::Number::new(scope, f64::INFINITY).into();
    let zero: v8::Local<v8::Value> = v8::Integer::new(scope, 0).into();
    for (name, value) in [
        ("done", done),
        ("timers", null),
        ("fetches", null),
        ("queue", null),
        ("next", infinity),
        ("nextOrder", zero),
        ("nextAbort", infinity),
        ("responseBody", null),
    ] {
        if let Some(name) = v8::String::new(scope, name) {
            let _ = record.set(scope, name.into(), value);
        }
    }
}

/// Marks a call's record for `import()`. The mark is an own data property, so it can be
/// set without running JavaScript and is kept until the call can answer.
pub(crate) fn set_imported<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    record: v8::Local<'s, v8::Object>,
) {
    let value: v8::Local<v8::Value> = v8::Boolean::new(scope, true).into();
    if let Some(name) = v8::String::new(scope, "imported") {
        let _ = record.set(scope, name.into(), value);
    }
}

fn used_import<'s>(scope: &mut v8::PinScope<'s, '_>, record: v8::Local<'s, v8::Object>) -> bool {
    v8::String::new(scope, "imported")
        .and_then(|name| record.get(scope, name.into()))
        .is_some_and(|value| value.is_true())
}

/// The record's earliest timer and earliest internal timeout.
fn next_timer<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    record: v8::Local<'s, v8::Object>,
) -> Option<NextTimer> {
    Some(NextTimer {
        at: timer_instant(scope, record, "next")?,
        order: number_of(scope, record, "nextOrder")? as u64,
        abort: timer_instant(scope, record, "nextAbort"),
    })
}

/// Reconstructs a timer's Instant. An empty heap stores Infinity in place of a BigInt.
fn timer_instant<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    record: v8::Local<'s, v8::Object>,
    name: &str,
) -> Option<Instant> {
    let name = v8::String::new(scope, name)?;
    let value = v8::Local::<v8::BigInt>::try_from(record.get(scope, name.into())?).ok()?;
    let mut words = [0; (u128::BITS / u64::BITS) as usize];
    if value.word_count() > words.len() || value.to_words_array(&mut words).0 {
        return None;
    }
    let [low, high] = words;
    let nanos = u128::from(low) | (u128::from(high) << u64::BITS);
    let nanos_per_sec = Duration::from_secs(1).as_nanos();
    let seconds = u64::try_from(nanos / nanos_per_sec).ok()?;
    CLOCK.checked_add(Duration::new(seconds, (nanos % nanos_per_sec) as u32))
}

/// A number the record holds as its own.
fn number_of<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    record: v8::Local<'s, v8::Object>,
    name: &str,
) -> Option<f64> {
    property(scope, record, name)?.number_value(scope)
}

fn property<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    object: v8::Local<'s, v8::Object>,
    name: &str,
) -> Option<v8::Local<'s, v8::Value>> {
    let name = v8::String::new(scope, name)?;
    object.get(scope, name.into())
}
