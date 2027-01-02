//! The `console` of a task: which functions it has and what each of them writes. The records
//! themselves are numbered, bounded and kept by `worker`.

use crate::EngineError;
use crate::adapters::v8::worker::{
    MAX_CONSOLE_RECORD_BYTES, keep_record, number_record, push_bounded,
};

const MAX_CONSOLE_ARGUMENTS: i32 = 32;

/// Those of `console` that are there to be called, and write nothing.
const SILENT: [&str; 10] = [
    "groupEnd",
    "clear",
    "count",
    "countReset",
    "time",
    "timeEnd",
    "timeLog",
    "timeStamp",
    "profile",
    "profileEnd",
];

/// Puts `console` on `global`, before any of the task's code runs.
pub(crate) fn install(
    scope: &mut v8::PinScope<'_, '_>,
    global: v8::Local<v8::Object>,
) -> Result<(), EngineError> {
    let console = v8::Object::new(scope);
    for name in [
        "log",
        "info",
        "debug",
        "dir",
        "dirxml",
        "table",
        "group",
        "groupCollapsed",
    ] {
        let function = v8::Function::new(scope, stdout_callback).ok_or(EngineError::JsException)?;
        define(scope, console, name, function.into())?;
    }
    for name in ["error", "warn"] {
        let function = v8::Function::new(scope, stderr_callback).ok_or(EngineError::JsException)?;
        define(scope, console, name, function.into())?;
    }
    let trace = v8::Function::new(scope, trace_callback).ok_or(EngineError::JsException)?;
    define(scope, console, "trace", trace.into())?;
    let assert = v8::Function::new(scope, assert_callback).ok_or(EngineError::JsException)?;
    define(scope, console, "assert", assert.into())?;
    for name in SILENT {
        let function = v8::Function::new(scope, silent_callback).ok_or(EngineError::JsException)?;
        define(scope, console, name, function.into())?;
    }
    define(scope, global, "console", console.into())
}

fn define(
    scope: &mut v8::PinScope<'_, '_>,
    object: v8::Local<v8::Object>,
    name: &str,
    value: v8::Local<v8::Value>,
) -> Result<(), EngineError> {
    let name = v8::String::new(scope, name).ok_or(EngineError::JsException)?;
    match object.set(scope, name.into(), value) {
        Some(true) => Ok(()),
        _ => Err(EngineError::JsException),
    }
}

fn stdout_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    _return_value: v8::ReturnValue,
) {
    record(scope, args, "stdout", "", 0);
}

fn stderr_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    _return_value: v8::ReturnValue,
) {
    record(scope, args, "stderr", "", 0);
}

fn trace_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    _return_value: v8::ReturnValue,
) {
    record(scope, args, "stderr", "Trace", 0);
}

fn assert_callback(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    _return_value: v8::ReturnValue,
) {
    // Whether a value is true is asked of the value itself: no code of the task's runs.
    if !args.get(0).boolean_value(scope) {
        record(scope, args, "stderr", "Assertion failed", 1);
    }
}

fn silent_callback(
    _scope: &mut v8::PinScope<'_, '_>,
    _args: v8::FunctionCallbackArguments,
    _return_value: v8::ReturnValue,
) {
}

/// Writes one record: `heading`, and then the arguments from number `first` on.
fn record(
    scope: &mut v8::PinScope<'_, '_>,
    args: v8::FunctionCallbackArguments,
    level: &'static str,
    heading: &str,
    first: i32,
) {
    // One that cannot be kept is not formatted either: the gap in the
    // numbers is the whole of its report.
    let Some(seq) = number_record() else {
        return;
    };

    let mut message = heading.to_owned();
    let count = args.length().saturating_sub(first).max(0);
    if !heading.is_empty() && count > 0 {
        message.push_str(": ");
    }
    for index in 0..count.min(MAX_CONSOLE_ARGUMENTS) {
        if index > 0 {
            push_bounded(&mut message, " ", MAX_CONSOLE_RECORD_BYTES);
        }
        let value = args.get(first + index);
        let formatted = console_value(scope, value);
        push_bounded(&mut message, &formatted, MAX_CONSOLE_RECORD_BYTES);
    }
    if count > MAX_CONSOLE_ARGUMENTS {
        push_bounded(&mut message, " …", MAX_CONSOLE_RECORD_BYTES);
    }

    keep_record(level, seq, message);
}

fn console_value(scope: &v8::PinScope<'_, '_>, value: v8::Local<v8::Value>) -> String {
    if value.is_function() {
        return "[function]".to_owned();
    }
    if value.is_symbol() {
        return "[symbol]".to_owned();
    }
    if value.is_big_int() {
        return "[bigint]".to_owned();
    }
    if value.is_object() && !value.is_string() {
        return "[object]".to_owned();
    }
    let Some(string) = value.to_string(scope) else {
        return "[value]".to_owned();
    };
    // Each UTF-16 code unit takes at least one byte of UTF-8, so a longer
    // string is over the bound without being measured. Measuring one makes V8
    // flatten it: a copy of the whole string, however long.
    if string.length() > MAX_CONSOLE_RECORD_BYTES
        || string.utf8_length(scope) > MAX_CONSOLE_RECORD_BYTES
    {
        return "[large string]".to_owned();
    }
    string.to_rust_string_lossy(scope)
}
