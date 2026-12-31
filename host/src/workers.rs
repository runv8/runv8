//! Modules written the way Workers are: `export default { fetch(request, env, ctx) }`.
//!
//! `workers.js` is what such a module sees. This file runs it before the module, finds the
//! module's `fetch`, and runs the turns of its calls: the call itself, and after it one timer or
//! the results of its requests at a time for as long as the call waits: for the Promise `fetch`
//! returned, or for the body of its Response. The request and the response cross in the shapes
//! `handle` takes and returns.

use std::sync::LazyLock;
use std::time::{Duration, Instant};

use crate::deadline::DeadlineToken;
use crate::diag_log::CompletedInvoke;
use crate::host_runtime::room::{Hold, TaskRoom};
use crate::json::Unsent;
use crate::net;
use crate::worker::{call_reporting, caught, is_syntax_error, record_unless_stopped};
use crate::{EngineError, body, module, reason};

const SOURCE: &str = include_str!("workers.js");
// V8 reads the source where it is instead of copying it into each isolate's heap.
const _: () = assert!(SOURCE.is_ascii());

const RESOURCE_NAME: &str = "runv8:workers";
const THREW: &str = "fetch threw";
const FAILED: &str = "fetch failed";
const TIMER_THREW: &str = "a timer threw";
const RESPONSE_THREW: &str = "taking a response of fetch() threw";
const MICROTASK_THREW: &str = "a microtask threw";

/// The zero of the clock `workers.js` tells time by: monotonic, unlike `Date`.
static CLOCK: LazyLock<Instant> = LazyLock::new(Instant::now);

fn clock_millis(at: Instant) -> f64 {
    at.saturating_duration_since(*CLOCK).as_secs_f64() * 1000.0
}

/// None: no time, such as the `Infinity` of a record without a timer.
fn clock_instant(millis: f64) -> Option<Instant> {
    let since = Duration::try_from_secs_f64(millis / 1000.0).ok()?;
    CLOCK.checked_add(since)
}

/// The functions of `workers.js` that the Host calls.
pub(crate) struct Adapter<'s> {
    call: v8::Local<'s, v8::Function>,
    output: v8::Local<'s, v8::Function>,
    fire: v8::Local<'s, v8::Function>,
    head: v8::Local<'s, v8::Function>,
    body: v8::Local<'s, v8::Function>,
    failed: v8::Local<'s, v8::Function>,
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
    fire: v8::Global<v8::Function>,
    head: v8::Global<v8::Function>,
    body: v8::Global<v8::Function>,
    failed: v8::Global<v8::Function>,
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
    /// The Promise `fetch` returned, or the Response, which waits for its body.
    returned: v8::Global<v8::Value>,
    /// A turn it owned had an `import()` of its code, or of code of no call: that is its
    /// failure. One its code uses in another call's turn only rejects.
    imported: bool,
}

/// What a call's answer holds.
pub(crate) enum Output {
    /// The output, with the room it has until it is written or dropped.
    Held(Vec<u8>, Hold),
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
        let class = match &result {
            Ok(_) => CompletedInvoke::Ok,
            Err(EngineError::InvalidJson) => CompletedInvoke::InvalidJson,
            Err(EngineError::TooLarge) => CompletedInvoke::Limit,
            Err(EngineError::OutOfMemory) => CompletedInvoke::OutOfMemory,
            Err(_) if syntax_error => CompletedInvoke::SyntaxError,
            Err(_) => CompletedInvoke::Exception,
        };
        let output = match result {
            Ok(output) => match room.hold(output.len()) {
                Some(held) => Output::Held(output, held),
                None => Output::NoRoom,
            },
            Err(error) => Output::Failed(error),
        };
        Self { output, class }
    }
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

/// What one turn did.
#[derive(Default)]
pub(crate) struct Ran {
    /// None for a later turn.
    pub(crate) own: Option<Own>,
    pub(crate) settled: Vec<Settled>,
    /// The calls still waiting, each with when its earliest timer is due.
    pub(crate) waiting: Vec<(u64, Option<Instant>)>,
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
pub(crate) fn install<'s>(scope: &mut v8::PinScope<'s, '_>) -> Option<Adapter<'s>> {
    let source = v8::String::new_external_onebyte_static(scope, SOURCE.as_bytes())?;
    let resource_name = v8::String::new(scope, RESOURCE_NAME)?;
    let origin = v8::ScriptOrigin::new(
        scope,
        resource_name.into(),
        0,
        0,
        false,
        0,
        None,
        false,
        false,
        false,
        None,
    );
    let script = v8::Script::compile(scope, source, Some(&origin))?;
    let define: v8::Local<v8::Function> = script.run(scope)?.try_into().ok()?;
    let now = v8::Function::new(scope, clock_callback)?;
    let enter = v8::Function::new(scope, enter_callback)?;
    let current = v8::Function::new(scope, current_callback)?;
    let report = v8::Function::new(scope, report_callback)?;
    let bytes_of = v8::Function::new(scope, body_bytes_callback)?;
    let text_of = v8::Function::new(scope, body_text_callback)?;
    let copy_of = v8::Function::new(scope, body_copy_callback)?;
    let receiver = v8::undefined(scope).into();
    let start = v8::Function::new(scope, start_callback)?;
    let max_total =
        v8::Integer::new_from_unsigned(scope, net::fetch_limits().requests_per_call);
    let arguments = [
        now.into(),
        enter.into(),
        current.into(),
        report.into(),
        bytes_of.into(),
        text_of.into(),
        copy_of.into(),
        start.into(),
        max_total.into(),
    ];
    let functions = define.call(scope, receiver, &arguments)?.to_object(scope)?;
    Some(Adapter {
        call: function(scope, functions, "call")?.try_into().ok()?,
        output: function(scope, functions, "output")?.try_into().ok()?,
        fire: function(scope, functions, "fire")?.try_into().ok()?,
        head: function(scope, functions, "head")?.try_into().ok()?,
        body: function(scope, functions, "body")?.try_into().ok()?,
        failed: function(scope, functions, "failed")?.try_into().ok()?,
    })
}

/// `start(call, method, url, headers, body, answer_by)`: gives a request of the call to the net
/// thread and returns its number. Nothing is sent for a call that has waited too long.
fn start_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut return_value: v8::ReturnValue,
) {
    match start_request(scope, &args) {
        Ok(id) => return_value.set_double(id as f64),
        Err(message) => throw_type_error(scope, message),
    }
}

const UNREADABLE: &str = "fetch() could not read its arguments";
const BODY_TOO_LARGE: &str = "fetch() got a request body larger than 512 KiB";
const SHARED_BODY: &str = "a SharedArrayBuffer cannot be a request body";
const TOO_LATE: &str = "fetch() did not send: the call has waited too long for its answer";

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

fn start_request<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: &v8::FunctionCallbackArguments<'s>,
) -> Result<u64, &'static str> {
    let call = args.get(0).number_value(scope).ok_or(UNREADABLE)? as u64;
    let (limit, too_large) = (net::MAX_REQUEST_HEAD, net::HEAD_TOO_LARGE);
    let method = argument_text(scope, args.get(1), limit, too_large)?;
    let url = argument_text(scope, args.get(2), limit, too_large)?;
    let pairs = v8::Local::<v8::Array>::try_from(args.get(3)).map_err(|_| UNREADABLE)?;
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
    let body = args.get(4);
    let body = if body.is_null_or_undefined() {
        None
    } else if let Ok(buffer) = v8::Local::<v8::ArrayBuffer>::try_from(body) {
        // The copy `body_copy_callback` made, which is no larger than a body may be.
        Some(buffer_bytes(scope, buffer).ok_or(UNREADABLE)?)
    } else {
        let body = argument_text(scope, body, net::MAX_REQUEST_BODY, BODY_TOO_LARGE)?;
        if body.len() > net::MAX_REQUEST_BODY {
            return Err(BODY_TOO_LARGE);
        }
        Some(body.into_bytes())
    };
    let request = net::outbound(method, &url, headers, body)?;
    let answer_by = args.get(5).number_value(scope).ok_or(UNREADABLE)?;
    scope
        .get_slot::<net::TaskFetches>()
        .ok_or(UNREADABLE)?
        .start(call, request, || {
            let in_time = clock_millis(Instant::now()) < answer_by;
            in_time.then_some(()).ok_or(TOO_LATE)
        })
}

/// The call is over: what is left of its requests is dropped.
fn over(scope: &mut v8::PinScope<'_, '_>, number: u64) {
    if let Some(fetches) = scope.get_slot::<net::TaskFetches>() {
        fetches.end_call(number);
    }
}

fn clock_callback(
    _scope: &mut v8::PinScope<'_, '_>,
    _args: v8::FunctionCallbackArguments,
    mut return_value: v8::ReturnValue,
) {
    return_value.set_double(clock_millis(Instant::now()));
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

/// Writes what a microtask threw to the task's log, while the module loads or in a turn.
fn report_callback<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    _return_value: v8::ReturnValue,
) {
    let thrown = args.get(0);
    let Some(call) = call_reporting() else {
        return;
    };
    let line = reason::thrown_value(scope, call.room(), &call.run, MICROTASK_THREW, thrown);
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

impl Fetcher<'_> {
    pub(crate) fn keep(&self, scope: &mut v8::PinScope<'_, '_>) -> FetcherGlobals {
        FetcherGlobals {
            call: v8::Global::new(scope, self.adapter.call),
            output: v8::Global::new(scope, self.adapter.output),
            fire: v8::Global::new(scope, self.adapter.fire),
            head: v8::Global::new(scope, self.adapter.head),
            body: v8::Global::new(scope, self.adapter.body),
            failed: v8::Global::new(scope, self.adapter.failed),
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
    ) -> Called {
        let mut syntax_error = false;
        let receiver: v8::Local<v8::Value> = v8::undefined(scope).into();
        self.last_number += 1;
        let number = self.last_number;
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
        let mut syntax_error = called.syntax_error;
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
                let result = if pending(returned) {
                    None
                } else {
                    self.answer(scope, turn, record, returned, &mut syntax_error)
                };
                match result {
                    Some(result) => Own::Answered(Answer::new(result, syntax_error, answers)),
                    // Its Promise is unsettled, or the body of a fetched response has not come.
                    None => {
                        self.waiting.push(WaitingCall {
                            number,
                            record: v8::Global::new(scope, record),
                            returned: v8::Global::new(scope, returned),
                            imported: false,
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
            // What its code used in other calls' turns does not count.
            set_imported(scope, record, false);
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
        let record = v8::Local::new(scope, &self.waiting[index].record);
        if module::dynamic_import_was_rejected() || used_import(scope, record) {
            self.waiting[index].imported = true;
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
            // What its code used in other calls' turns does not count.
            set_imported(scope, record, false);
            scope.set_continuation_preserved_embedder_data(record.into());
            for event in events {
                stopped(turn.run)?;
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
            }
        }
        leave_record(scope);
        run_microtasks(scope, turn.run)?;
        let record = v8::Local::new(scope, &self.waiting[index].record);
        if module::dynamic_import_was_rejected() || used_import(scope, record) {
            self.waiting[index].imported = true;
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
            let returned = v8::Local::new(scope, &self.waiting[index].returned);
            let record = v8::Local::new(scope, &self.waiting[index].record);
            let now = clock_millis(Instant::now());
            if pending(returned)
                || number_of(scope, record, "answerBy").is_none_or(|by| now >= by)
            {
                let next = next_timer(scope, record);
                ran.waiting.push((self.waiting[index].number, next));
                index += 1;
                continue;
            }
            let mut syntax_error = false;
            let result = if self.waiting[index].imported {
                close(scope, record);
                turn.failures
                    .extend(reason::fixed(turn.run, FAILED, module::DYNAMIC_IMPORT));
                Some(Err(EngineError::UnsupportedImport))
            } else {
                self.answer(scope, turn, record, returned, &mut syntax_error)
            };
            let Some(result) = result else {
                let next = next_timer(scope, record);
                ran.waiting.push((self.waiting[index].number, next));
                index += 1;
                continue;
            };
            let call = self.waiting.remove(index);
            over(scope, call.number);
            ran.settled.push(Settled {
                number: call.number,
                answer: Answer::new(result, syntax_error, turn.answers),
            });
        }
        Ok(())
    }

    /// Writes the answer of a call whose `fetch` returned `returned`, a Promise that has
    /// settled or any other value. `None`: it is a fetched response whose body has not come.
    fn answer<'s>(
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        turn: &mut Turn<'_>,
        record: v8::Local<'s, v8::Object>,
        returned: v8::Local<'s, v8::Value>,
        syntax_error: &mut bool,
    ) -> Option<Result<Vec<u8>, EngineError>> {
        let response = match v8::Local::<v8::Promise>::try_from(returned) {
            Err(_) => returned,
            Ok(promise) if promise.state() == v8::PromiseState::Fulfilled => promise.result(scope),
            Ok(promise) => {
                close(scope, record);
                let thrown = promise.result(scope);
                if is_syntax_error(scope, turn.syntax_error_prototype, Some(thrown)) {
                    *syntax_error = true;
                }
                turn.failures.extend(reason::thrown_value(
                    scope, turn.room, turn.run, THREW, thrown,
                ));
                return Some(Err(EngineError::JsException));
            }
        };

        let write = v8::Local::new(scope, &self.output);
        let receiver = v8::undefined(scope).into();
        v8::tc_scope!(let try_catch, scope);
        // `output` closes the record.
        let Some(output) = write.call(try_catch, receiver, &[record.into(), response]) else {
            let caught = caught!(try_catch);
            turn.failures.extend(reason::thrown(
                try_catch, turn.room, turn.run, THREW, caught,
            ));
            return Some(Err(EngineError::JsException));
        };
        if output.is_false() {
            return None;
        }
        if output.is_null() {
            turn.failures.extend(reason::fixed(
                turn.run,
                FAILED,
                "it did not return a Response",
            ));
            return Some(Err(EngineError::InvalidJson));
        }
        let deadline = turn.run.deadline();
        let reflect_own_keys = v8::Local::new(try_catch, turn.reflect_own_keys);
        let written =
            crate::json::serialize_output(try_catch, output, reflect_own_keys, deadline).map_err(
                |unsent| {
                    let why = match unsent {
                        Unsent::Failed(EngineError::TooLarge) => {
                            Some("the response is larger than 1 MiB")
                        }
                        Unsent::Failed(EngineError::OutOfMemory) => {
                            Some("the Host could not get memory for its result")
                        }
                        _ => None,
                    };
                    turn.failures
                        .extend(why.and_then(|why| reason::fixed(turn.run, FAILED, why)));
                    unsent.into_error()
                },
            );
        Some(written)
    }
}

/// Whether it is a Promise that has not settled.
fn pending(returned: v8::Local<'_, v8::Value>) -> bool {
    v8::Local::<v8::Promise>::try_from(returned)
        .is_ok_and(|promise| promise.state() == v8::PromiseState::Pending)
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
    let done: v8::Local<v8::Value> = v8::Boolean::new(scope, true).into();
    for (name, value) in [("timers", null), ("fetches", null), ("queue", null), ("done", done)] {
        if let Some(name) = v8::String::new(scope, name) {
            let _ = record.set(scope, name.into(), value);
        }
    }
}

/// Marks, or unmarks, a call's record as one whose code used `import()`. This too is a data
/// property of its own.
pub(crate) fn set_imported<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    record: v8::Local<'s, v8::Object>,
    imported: bool,
) {
    let value: v8::Local<v8::Value> = v8::Boolean::new(scope, imported).into();
    if let Some(name) = v8::String::new(scope, "imported") {
        let _ = record.set(scope, name.into(), value);
    }
}

fn used_import<'s>(scope: &mut v8::PinScope<'s, '_>, record: v8::Local<'s, v8::Object>) -> bool {
    v8::String::new(scope, "imported")
        .and_then(|name| record.get(scope, name.into()))
        .is_some_and(|value| value.is_true())
}

/// When the record's earliest timer is due.
fn next_timer<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    record: v8::Local<'s, v8::Object>,
) -> Option<Instant> {
    number_of(scope, record, "next").and_then(clock_instant)
}

/// A number the record holds as its own.
fn number_of<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    record: v8::Local<'s, v8::Object>,
    name: &str,
) -> Option<f64> {
    let name = v8::String::new(scope, name)?;
    record.get(scope, name.into())?.number_value(scope)
}
