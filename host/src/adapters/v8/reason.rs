//! The line a failed call leaves in the task's log, saying why it failed.
//!
//! It is written without running any of the task's code: what a thrown value says of itself is
//! read from data properties only, never through a getter or a proxy. It is also written without
//! copying more of a string than the line holds. V8's `Message::get` gives the text of a throw,
//! but first joins all of it into one piece, as long as the task made it.

use std::cell::Cell;
use std::ffi::c_void;

use crate::adapters::logs::diag_log::Emitter;
use crate::adapters::v8::module::{self, LoadFailure};
use crate::adapters::v8::worker::{MAX_CONSOLE_RECORD_BYTES, push_bounded};
use crate::driver::deadline::DeadlineToken;

pub(crate) const THREW: &str = "handle threw";
pub(crate) const FAILED: &str = "handle failed";
pub(crate) const NOT_JSON: &str = "handle returned a value that cannot be sent as JSON";
const NOT_LOADED: &str = "the module failed to load";

/// How far up a thrown object's prototypes its name and message are looked for.
const MAX_PROTOTYPES: usize = 16;
const CUT: &str = "\u{2026}";

/// A thrown value, and what V8 noted of the throw.
pub(crate) type Caught<'s> = (v8::Local<'s, v8::Value>, Option<v8::Local<'s, v8::Message>>);

struct DomExceptionKey(v8::Global<v8::Private>);

/// Only the built-in Web API kit can pass a newly made Error and its private fields here.
pub(crate) fn remember_dom_exception<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    _result: v8::ReturnValue,
) {
    let Ok(error) = v8::Local::<v8::Object>::try_from(args.get(0)) else {
        return;
    };
    let key = match scope.get_slot::<DomExceptionKey>() {
        Some(key) => v8::Local::new(scope, &key.0),
        None => {
            let key = v8::Private::new(scope, None);
            let global = v8::Global::new(scope, key);
            scope.set_slot(DomExceptionKey(global));
            key
        }
    };
    let _ = error.set_private(scope, key, args.get(1));
}

/// How far past the isolate's heap limit V8 may go while a line is written. A module of 1 MiB of
/// line breaks takes about 8 MiB of line table, the largest there can be; the most measured for
/// writing a line, under the conditions tried, was 8.4 MiB. The rest is margin.
const ROOM: usize = 16 << 20;

/// What writing a line needs of its isolate.
#[derive(Clone, Copy)]
pub(crate) struct Room<'a> {
    /// Zero until writing has raised the heap limit, then the limit the isolate started with.
    pub(crate) first_heap_limit: &'a Cell<usize>,
    /// Told each time V8 asks and there is no more room to give.
    pub(crate) diagnostics: Option<&'a Emitter>,
}

/// The Host's line, also for a failure found between runs, where there is no run to be stopped.
pub(crate) fn started(headline: &str, why: &str) -> String {
    format!("[runv8] {headline}: {why}")
}

/// The line for a failure that the Host has its own words for. None once the run has been
/// stopped.
pub(crate) fn fixed(run: &DeadlineToken, headline: &str, why: &str) -> Option<String> {
    (!run.is_stopped()).then(|| started(headline, why))
}

/// The line for what was thrown, no longer than one console record. None without something
/// thrown, or once the run has been stopped.
pub(crate) fn thrown<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    room: Room<'_>,
    run: &DeadlineToken,
    headline: &str,
    caught: Option<Caught<'s>>,
) -> Option<String> {
    let (value, message) = caught?;
    if run.is_stopped() {
        return None;
    }
    Some(with_room(scope, room, |scope| {
        written(scope, headline, value, message, "")
    }))
}

/// The line for a value that reaches the Host without a `TryCatch`'s message: what a Promise was
/// rejected with, or what was caught in JavaScript and handed over. V8 makes the message here,
/// within the room, as it turns the frames an error kept into objects, and takes the place from
/// the value: the line says that it is the exception's. None once the run has been stopped.
pub(crate) fn thrown_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    room: Room<'_>,
    run: &DeadlineToken,
    headline: &str,
    value: v8::Local<'s, v8::Value>,
) -> Option<String> {
    if run.is_stopped() {
        return None;
    }
    Some(with_room(scope, room, |scope| {
        written_from_value(scope, headline, value)
    }))
}

/// The line for `value` with the place V8 kept in it, for an error usually where it was made,
/// which need not be where it was thrown.
fn written_from_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    headline: &str,
    value: v8::Local<'s, v8::Value>,
) -> String {
    let message = v8::Exception::create_message(scope, value);
    let source = " [location from exception]";
    written(scope, headline, value, Some(message), source)
}

/// `source` goes before the place, and only with one.
fn written<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    headline: &str,
    value: v8::Local<'s, v8::Value>,
    message: Option<v8::Local<'s, v8::Message>>,
    source: &str,
) -> String {
    let place = message
        .and_then(|message| place(scope, message))
        .map_or_else(String::new, |(line, column)| {
            format!("{source} (line {line}, column {column})")
        });
    let mut line = started(headline, "");
    let limit = MAX_CONSOLE_RECORD_BYTES - place.len();
    describe(scope, value, &mut line, limit);
    line.push_str(&place);
    line
}

/// Runs `write`, which only reads what was thrown, with `ROOM` more heap if V8 asks for it.
///
/// To say where in the module something was thrown V8 works out the source positions of the
/// function and builds a table of the module's line ends, eight bytes a line;
/// `create_message` turns the frames an error kept into objects. The task did not ask for any
/// of that, and V8 ends the process when the heap cannot take it. Positions and line ends are
/// only worked out for the module's own text (`place`), which bounds what they take. The limit
/// is put back afterwards, or as near as what the task holds allows, and `put_limit_back` tries
/// again as each later call starts.
fn with_room<'s, 'i, T>(
    scope: &mut v8::PinScope<'s, 'i>,
    room: Room<'_>,
    write: impl FnOnce(&mut v8::PinScope<'s, 'i>) -> T,
) -> T {
    allow_room(scope, &room);
    let written = write(scope);
    end_room(scope, &room);
    written
}

/// Lowers a heap limit that `with_room` raised and could not put back, as far as what the task
/// holds now allows. An isolate whose limit was never raised is not touched.
pub(crate) fn put_limit_back(isolate: &mut v8::Isolate, room: Room<'_>) {
    if room.first_heap_limit.get() != 0 {
        allow_room(isolate, &room);
        end_room(isolate, &room);
    }
}

/// `room` has to stay where it is until `end_room`.
fn allow_room(isolate: &mut v8::Isolate, room: &Room<'_>) {
    isolate.add_near_heap_limit_callback(more_room, std::ptr::from_ref(room).cast_mut().cast());
}

/// V8 takes a callback's limit off only as it removes the callback: to the first limit, or a
/// quarter above what is held if that is more, and never up. Zero leaves the limit as it is.
fn end_room(isolate: &mut v8::Isolate, room: &Room<'_>) {
    isolate.remove_near_heap_limit_callback(more_room, room.first_heap_limit.get());
}

/// Counted from the isolate's first limit, not the current one: however often it is called for,
/// the limit goes no further.
unsafe extern "C" fn more_room(
    data: *mut c_void,
    current_heap_limit: usize,
    initial_heap_limit: usize,
) -> usize {
    // SAFETY: the callback is added and removed while the `Room` that `allow_room` was given is
    // borrowed. V8 calls it on the thread that holds the isolate, from within what that thread
    // is asking of V8, so nothing else uses the cell meanwhile.
    let room = unsafe { &*data.cast::<Room<'_>>() };
    room.first_heap_limit.set(initial_heap_limit);
    let limit = initial_heap_limit.saturating_add(ROOM);
    if current_heap_limit < limit {
        return limit;
    }
    // Nothing more to give. V8 may still free enough and go on, and so record this again; nor
    // does it always ask once more before it ends the process.
    if let Some(diagnostics) = room.diagnostics {
        diagnostics.heap_limit_reached();
    }
    current_heap_limit
}

/// The line for a module that did not load. `caught` is what the caller's `TryCatch` holds. None
/// once the run has been stopped.
pub(crate) fn not_loaded<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    room: Room<'_>,
    run: &DeadlineToken,
    failure: LoadFailure<'s>,
    caught: Option<Caught<'s>>,
) -> Option<String> {
    if run.is_stopped() {
        return None;
    }
    let caught = match failure {
        LoadFailure::Thrown => caught,
        // The evaluation caught this itself, so no `TryCatch` has a message of it.
        LoadFailure::Rejected(value) => {
            return Some(with_room(scope, room, |scope| {
                written_from_value(scope, NOT_LOADED, value)
            }));
        }
        LoadFailure::Unsupported(why) => return Some(started(NOT_LOADED, why)),
        LoadFailure::Internal => return None,
    };
    thrown(scope, room, run, NOT_LOADED, caught)
}

/// The place in the module that `message` holds, counted from 1: for what a `TryCatch` caught,
/// where it was thrown; for a value that reached the Host without one, the place the exception
/// carries. Nothing is
/// said of a place elsewhere: in text given to `eval` or `JSON.parse`, or in no script at all.
/// No text given to `eval` passes for the module (`module::RESOURCE_NAME`). The name is
/// compared before the line is asked for: asking is what makes V8 work out positions and line
/// ends.
fn place<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    message: v8::Local<'s, v8::Message>,
) -> Option<(usize, usize)> {
    let resource = message.get_script_resource_name(scope)?;
    let resource = v8::Local::<v8::String>::try_from(resource).ok()?;
    if resource.length() != module::RESOURCE_NAME.len()
        || resource.to_rust_string_lossy(scope) != module::RESOURCE_NAME
    {
        return None;
    }
    let line = message.get_line_number(scope).filter(|line| *line > 0)?;
    Some((line, message.get_start_column().checked_add(1)?))
}

/// Adds what the thrown value says of itself to `line`, up to `limit` bytes of it in all.
fn describe<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    line: &mut String,
    limit: usize,
) {
    let whole = if value.is_function() {
        push_whole(line, "[function]", limit)
    } else if value.is_symbol() {
        push_whole(line, "[symbol]", limit)
    } else if value.is_big_int() {
        push_whole(line, "[bigint]", limit)
    } else if let Ok(string) = v8::Local::<v8::String>::try_from(value) {
        push_string(scope, line, string, limit)
    } else if let Ok(object) = v8::Local::<v8::Object>::try_from(value) {
        let (name, message) = match dom_exception_fields(scope, object) {
            Some((name, message)) => (Some(name), Some(message)),
            None => (
                data_string(scope, object, "name"),
                data_string(scope, object, "message"),
            ),
        };
        // The name and message of an error, as `Error.prototype.toString` joins them.
        let name = name.filter(|name| name.length() > 0);
        let message = message.filter(|text| text.length() > 0);
        match (name, message) {
            (Some(name), Some(message)) => {
                push_string(scope, line, name, limit)
                    && push_whole(line, ": ", limit)
                    && push_string(scope, line, message, limit)
            }
            (Some(text), None) | (None, Some(text)) => push_string(scope, line, text, limit),
            (None, None) => push_whole(line, "[object]", limit),
        }
    } else {
        // A number, a boolean, null or undefined: writing one runs nothing.
        match value.to_string(scope) {
            Some(string) => push_string(scope, line, string, limit),
            None => push_whole(line, "[value]", limit),
        }
    };
    if !whole {
        while line.len() > limit - CUT.len() {
            line.pop();
        }
        line.push_str(CUT);
    }
}

fn dom_exception_fields<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    error: v8::Local<'s, v8::Object>,
) -> Option<(v8::Local<'s, v8::String>, v8::Local<'s, v8::String>)> {
    let key = scope.get_slot::<DomExceptionKey>()?;
    if error.is_proxy() || !error.is_native_error() {
        return None;
    }
    let key = v8::Local::new(scope, &key.0);
    if !error.has_private(scope, key)? {
        return None;
    }
    // The kit stores a private, null-prototype record with both fields as own data properties.
    let fields = v8::Local::<v8::Object>::try_from(error.get_private(scope, key)?).ok()?;
    let name = v8::String::new(scope, "name")?;
    let message = v8::String::new(scope, "message")?;
    Some((
        fields.get(scope, name.into())?.try_into().ok()?,
        fields.get(scope, message.into())?.try_into().ok()?,
    ))
}

/// Adds what of `text` fits; false if that is not all of it.
fn push_whole(line: &mut String, text: &str, limit: usize) -> bool {
    let before = line.len();
    push_bounded(line, text, limit);
    line.len() - before == text.len()
}

/// Adds what of `string` fits, copying no more of it than a record could hold: it may be a
/// rope of many millions of characters, which `to_rust_string_lossy` would first join.
fn push_string(
    scope: &v8::PinScope<'_, '_>,
    line: &mut String,
    string: v8::Local<v8::String>,
    limit: usize,
) -> bool {
    let length = string.length();
    let mut units = vec![0; length.min(MAX_CONSOLE_RECORD_BYTES)];
    string.write_v2(scope, 0, &mut units, v8::WriteFlags::empty());
    push_whole(line, &String::from_utf16_lossy(&units), limit) && units.len() == length
}

/// The string `object` or one of its prototypes holds as a data property `name`. A getter is
/// not called and a proxy is not asked: at either the search ends with nothing. So it does at a
/// function: V8 puts the name of a bound one together, from as many parts as it was bound times.
fn data_string<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    mut object: v8::Local<'s, v8::Object>,
    name: &str,
) -> Option<v8::Local<'s, v8::String>> {
    let name = v8::String::new(scope, name)?;
    let value_key = v8::String::new(scope, "value")?;
    for _ in 0..MAX_PROTOTYPES {
        if object.is_proxy() || object.is_function() {
            return None;
        }
        let descriptor = object.get_own_property_descriptor(scope, name.into())?;
        if let Ok(descriptor) = v8::Local::<v8::Object>::try_from(descriptor) {
            // An accessor's descriptor has no `value` of its own, and one it inherits may be
            // a getter of the task's.
            if descriptor.has_own_property(scope, value_key.into()) != Some(true) {
                return None;
            }
            return descriptor.get(scope, value_key.into())?.try_into().ok();
        }
        object = object.get_prototype(scope)?.try_into().ok()?;
    }
    None
}
