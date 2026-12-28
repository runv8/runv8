//! The line a failed call leaves in the task's log, saying why it failed.
//!
//! It is written without running any of the task's code: what a thrown value says of itself is
//! read from data properties only, never through a getter or a proxy. It is also written without
//! copying more of a string than the line holds. V8's `Message::get` gives the text of a throw,
//! but first joins all of it into one piece, as long as the task made it.

use std::time::Instant;

use crate::module::{self, LoadFailure};
use crate::worker::{MAX_CONSOLE_RECORD_BYTES, push_bounded};

pub(crate) const THREW: &str = "handle threw";
pub(crate) const FAILED: &str = "handle failed";
pub(crate) const NOT_JSON: &str = "handle returned a value that cannot be sent as JSON";
const NOT_LOADED: &str = "the module failed to load";

/// How far up a thrown object's prototypes its name and message are looked for.
const MAX_PROTOTYPES: usize = 16;
const CUT: &str = "\u{2026}";

/// A thrown value, and what V8 noted of the throw.
pub(crate) type Caught<'s> = (v8::Local<'s, v8::Value>, Option<v8::Local<'s, v8::Message>>);

/// The line for a failure that the Host has its own words for.
pub(crate) fn fixed(headline: &str, why: &str) -> String {
    format!("[runv8] {headline}: {why}")
}

/// The line for what was thrown, no longer than one console record. None without something
/// thrown, or past the call's deadline.
pub(crate) fn thrown<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    deadline: Instant,
    headline: &str,
    caught: Option<Caught<'s>>,
) -> Option<String> {
    let (value, message) = caught?;
    if Instant::now() >= deadline {
        return None;
    }
    let place = message
        .and_then(|message| place(scope, message))
        .map_or_else(String::new, |(line, column)| {
            format!(" (line {line}, column {column})")
        });
    let mut line = fixed(headline, "");
    let limit = MAX_CONSOLE_RECORD_BYTES - place.len();
    describe(scope, value, &mut line, limit);
    line.push_str(&place);
    Some(line)
}

/// The line for a module that did not load. `caught` is what the caller's `TryCatch` holds.
pub(crate) fn not_loaded<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    deadline: Instant,
    failure: LoadFailure<'s>,
    caught: Option<Caught<'s>>,
) -> Option<String> {
    let caught = match failure {
        LoadFailure::Thrown => caught,
        // The evaluation caught this itself, so no `TryCatch` has a message of it: V8 makes
        // one from where the value, if it is an error, was made.
        LoadFailure::Rejected(value) => {
            Some((value, Some(v8::Exception::create_message(scope, value))))
        }
        LoadFailure::Unsupported(why) => return Some(fixed(NOT_LOADED, why)),
        LoadFailure::Internal => return None,
    };
    thrown(scope, deadline, NOT_LOADED, caught)
}

/// Where in the module V8 says the value was thrown, or an error thrown while the module loaded
/// was made, counted from 1. Nothing is said of a place elsewhere: in text given to `eval` or
/// `JSON.parse`, or in no script at all. Text for `eval` that names itself as the module is named
/// is not told apart from it.
///
/// V8 makes a table of the script's line ends for this, and `create_message` reads all the frames
/// the error kept. That is memory the Host asks for, without a bound of ours, on a throw whose
/// `stack` the task may never have read: a heap that is all but full can run out here. It is
/// accepted because reading a `stack` can take as much, and because the text of a module is short.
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
        // The name and message of an error, as `Error.prototype.toString` joins them.
        let name = data_string(scope, object, "name").filter(|name| name.length() > 0);
        let message = data_string(scope, object, "message").filter(|text| text.length() > 0);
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
