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

#[cfg(test)]
mod tests {
    use crate::EngineError;
    use crate::test_v8::{FAR, Task, on_v8_thread};

    const HEAP: u64 = 256 << 20;
    /// The longest record a call may write.
    const LIMIT: usize = 1024;

    type Records = Vec<(&'static str, u64, String)>;

    fn records(task: &mut Task) -> Records {
        task.worker
            .take_console_logs()
            .expect("the worker's thread")
    }

    /// The error of a task's first Invoke and the records it left.
    fn invoked(source: String) -> (Result<Vec<u8>, EngineError>, Records) {
        on_v8_thread(move || {
            let mut task = Task::initialize(source);
            let result = task.call(FAR);
            (result, records(&mut task))
        })
    }

    /// The error of a task's Initialize and the records it left.
    fn loaded(source: String) -> (Result<(), EngineError>, Records) {
        on_v8_thread(move || {
            let (mut task, result) = Task::load(source, HEAP);
            (result, records(&mut task))
        })
    }

    fn error_name<T: std::fmt::Debug>(result: &Result<T, EngineError>) -> String {
        match result {
            Ok(value) => format!("Ok({value:?})"),
            Err(error) => format!("{error:?}"),
        }
    }

    /// The one record on stderr a failure is expected to leave, or what was left instead.
    fn check(source: &str, error: &str, line: &str, got: (String, Records)) -> Option<String> {
        let want = (error.to_owned(), vec![("stderr", 1, line.to_owned())]);
        (got != want).then(|| format!("{source}\n  want {want:?}\n  got  {got:?}"))
    }

    #[test]
    fn a_thrown_value_is_reported() {
        // What the body of `handle`, on the module's second line, throws; and what is said of it.
        let cases = [
            (
                r#"throw new Error("boom")"#,
                "Error: boom (line 2, column 1)",
            ),
            (
                r#"  throw new TypeError("bad")"#,
                "TypeError: bad (line 2, column 3)",
            ),
            (
                r#"class Oops extends Error {} Oops.prototype.name = "Oops"; throw new Oops("x")"#,
                "Oops: x (line 2, column 59)",
            ),
            (r#"throw new Error()"#, "Error (line 2, column 1)"),
            (
                r#"throw new Error("two\nlines")"#,
                "Error: two\nlines (line 2, column 1)",
            ),
            (r#"throw "text""#, "text (line 2, column 1)"),
            ("throw 42", "42 (line 2, column 1)"),
            ("throw null", "null (line 2, column 1)"),
            ("throw undefined", "undefined (line 2, column 1)"),
            ("throw false", "false (line 2, column 1)"),
            ("throw 1n", "[bigint] (line 2, column 1)"),
            (r#"throw Symbol("s")"#, "[symbol] (line 2, column 1)"),
            ("throw () => 1", "[function] (line 2, column 1)"),
            ("throw {}", "[object] (line 2, column 1)"),
            ("throw [1]", "[object] (line 2, column 1)"),
            (r#"throw {message: "m"}"#, "m (line 2, column 1)"),
            (
                r#"throw {name: "N", message: "m"}"#,
                "N: m (line 2, column 1)",
            ),
            (r#"throw {name: "N", message: 1}"#, "N (line 2, column 1)"),
            (
                "throw Object.create((() => 1).bind(null))",
                "[object] (line 2, column 1)",
            ),
            (
                "null.x",
                "TypeError: Cannot read properties of null (reading 'x') (line 2, column 6)",
            ),
            // The place is in the module's own text, or it is not given.
            (
                r#"JSON.parse("{")"#,
                "SyntaxError: Expected property name or '}' in JSON at position 1 (line 1 column 2)",
            ),
            (r#"eval("throw 1")"#, "1"),
        ];
        let failures: Vec<String> = cases
            .iter()
            .filter_map(|&(body, said)| {
                let source = format!("export function handle() {{\n{body}\n}}");
                let (result, records) = invoked(source);
                check(
                    body,
                    "JsException",
                    &format!("[runv8] handle threw: {said}"),
                    (error_name(&result), records),
                )
            })
            .collect();
        assert!(failures.is_empty(), "{}", failures.join("\n"));

        // Where V8 runs out of stack, and so the column, depends on how it runs the code.
        let (_, records) =
            invoked("export function handle() { const f = () => f(); f() }".to_owned());
        let said = "[runv8] handle threw: RangeError: Maximum call stack size exceeded (line 1, ";
        assert!(
            records.len() == 1 && records[0].2.starts_with(said),
            "{records:?}"
        );
    }

    #[test]
    fn a_module_that_fails_to_load_is_reported() {
        let cases = [
            (
                "export function handle( {",
                "InvalidModule",
                "SyntaxError: Unexpected end of input (line 1, column 26)",
            ),
            (
                "const a = 1;\nconst a = 2;\nexport function handle() {}",
                "InvalidModule",
                "SyntaxError: Identifier 'a' has already been declared (line 2, column 7)",
            ),
            (
                "export function handle() {}\nthrow new Error(\"early\");",
                "JsException",
                "Error: early (line 2, column 7)",
            ),
            (
                "export function handle() {}\nthrow 'text';",
                "JsException",
                "text",
            ),
            (
                "export function other() {}",
                "InvalidModule",
                "the module does not export a function named handle",
            ),
            (
                "export const handle = 1;",
                "InvalidModule",
                "the module does not export a function named handle",
            ),
            (
                "import x from 'y';\nexport function handle() {}",
                "UnsupportedImport",
                "import is not supported",
            ),
            (
                "import('y');\nexport function handle() {}",
                "UnsupportedImport",
                "import() is not supported",
            ),
            (
                "await 1;\nexport function handle() {}",
                "UnsupportedAsync",
                "top-level await is not supported",
            ),
        ];
        let failures: Vec<String> = cases
            .iter()
            .filter_map(|&(source, error, said)| {
                let (result, records) = loaded(source.to_owned());
                check(
                    source,
                    error,
                    &format!("[runv8] the module failed to load: {said}"),
                    (error_name(&result), records),
                )
            })
            .collect();
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[test]
    fn a_result_that_cannot_be_sent_is_reported() {
        const NOTHING: &str = "undefined, a function or a symbol, itself or from its toJSON";
        const PROMISE: &str = "a Promise (handle must return synchronously)";
        const ELEMENT: &str = "an array with a hole, or with undefined, a function or a symbol, itself or from its toJSON";
        const EXTRA: &str = "an array with extra properties";
        let cases = [
            ("", "InvalidJson", NOTHING),
            ("return () => 1", "InvalidJson", NOTHING),
            ("return Symbol()", "InvalidJson", NOTHING),
            ("return {toJSON() {}}", "InvalidJson", NOTHING),
            ("return Promise.resolve(1)", "UnsupportedAsync", PROMISE),
            ("return {a: Promise.resolve(1)}", "InvalidJson", PROMISE),
            ("return {a: 1n}", "InvalidJson", "a BigInt"),
            ("return [Object(1n)]", "InvalidJson", "a BigInt"),
            ("return Object(Symbol())", "InvalidJson", "a Symbol object"),
            ("return {a: NaN}", "InvalidJson", "NaN or Infinity"),
            ("return [-Infinity]", "InvalidJson", "NaN or Infinity"),
            (
                "const o = {}; o.o = o; return o",
                "InvalidJson",
                "a circular reference",
            ),
            (
                "let v = []; for (let i = 0; i < 513; i++) v = [v]; return v",
                "InvalidJson",
                "nested deeper than 512",
            ),
            (
                "return 'x'.repeat(1 << 20)",
                "TooLarge",
                "larger than 1 MiB",
            ),
            (
                "return new Array((1 << 20) + 1)",
                "TooLarge",
                "larger than 1 MiB",
            ),
            ("return [undefined]", "InvalidJson", ELEMENT),
            ("return [1, , 2]", "InvalidJson", ELEMENT),
            ("return [{toJSON() {}}]", "InvalidJson", ELEMENT),
            ("return new Proxy([() => 1], {})", "InvalidJson", ELEMENT),
            ("return Object.assign([1], {x: 1})", "InvalidJson", EXTRA),
            (
                "return Object.assign([1], {[Symbol()]: 1})",
                "InvalidJson",
                EXTRA,
            ),
            (
                "return new Proxy(Object.assign([1], {[Symbol()]: 1}), {})",
                "InvalidJson",
                EXTRA,
            ),
        ];
        let failures: Vec<String> = cases
            .iter()
            .filter_map(|&(body, error, said)| {
                let (result, records) = invoked(format!("export function handle() {{ {body} }}"));
                check(
                    body,
                    error,
                    &format!("[runv8] handle returned a value that cannot be sent as JSON: {said}"),
                    (error_name(&result), records),
                )
            })
            .collect();
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[test]
    fn a_throw_while_the_result_is_written_and_an_import_in_handle_are_reported() {
        let cases = [
            (
                "return {get a() { throw new Error('g') }}",
                "JsException",
                "handle threw: Error: g (line 1, column 46)",
            ),
            (
                "return [{toJSON() { throw 'j' }}]",
                "JsException",
                "handle threw: j (line 1, column 48)",
            ),
            (
                "import('y'); return 1",
                "UnsupportedImport",
                "handle failed: import() is not supported",
            ),
            (
                "return {get a() { import('y'); return 1 }}",
                "UnsupportedImport",
                "handle failed: import() is not supported",
            ),
        ];
        let failures: Vec<String> = cases
            .iter()
            .filter_map(|&(body, error, said)| {
                let (result, records) = invoked(format!("export function handle() {{ {body} }}"));
                check(
                    body,
                    error,
                    &format!("[runv8] {said}"),
                    (error_name(&result), records),
                )
            })
            .collect();
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// Every getter, trap and hook here writes a record when it runs, so the one record left is
    /// the Host's only if the Host ran none of them.
    #[test]
    fn saying_why_runs_none_of_the_tasks_code() {
        const RAN: &str = "const ran = () => { console.log('ran'); return 'ran' };
            const traps = new Proxy({}, {get: (_, name) => () => { ran(); throw 0 }});";
        const ACCESSORS: &str = "{get message() { return ran() }, get name() { return ran() },
            get stack() { return ran() }, toString: ran, valueOf: ran,
            get [Symbol.toStringTag]() { return ran() }}";
        let cases = [
            (format!("throw {ACCESSORS}"), "[object]"),
            (
                "const e = new Error('m');
                 Object.defineProperty(e, 'message', {get: ran});
                 Object.defineProperty(e, 'name', {get: ran});
                 Object.defineProperty(e, 'stack', {get: ran});
                 e.toString = ran;
                 throw e"
                    .to_owned(),
                "[object]",
            ),
            (
                "class E extends Error { get name() { return ran() } get message() { return ran() } }
                 throw new E()"
                    .to_owned(),
                "[object]",
            ),
            (
                "Error.prepareStackTrace = ran; throw new Error('m')".to_owned(),
                "Error: m",
            ),
            (
                "Error.prepareStackTrace = ran; Error.captureStackTrace(globalThis);
                 throw new Error('m')"
                    .to_owned(),
                "Error: m",
            ),
            ("throw new Proxy({message: 'm'}, traps)".to_owned(), "[object]"),
            (
                "throw new Proxy(new Error('m'), traps)".to_owned(),
                "[object]",
            ),
            (
                "const e = new Error('m'); Object.setPrototypeOf(e, new Proxy({}, traps)); throw e"
                    .to_owned(),
                "m",
            ),
            (
                "Object.defineProperty(Object.prototype, 'message', {get: ran, configurable: true});
                 Object.defineProperty(Object.prototype, 'value', {get: ran, configurable: true});
                 throw {}"
                    .to_owned(),
                "[object]",
            ),
            (
                "const e = new Error('m'); e.message = e; e.name = {toString: ran}; throw e"
                    .to_owned(),
                "[object]",
            ),
        ];
        let mut failures = Vec::new();
        for (body, said) in &cases {
            // Both ways a thrown value reaches the Host: out of `handle`, and out of the load.
            let call = format!("{RAN}\nexport function handle() {{ {body} }}");
            let load = format!("{RAN}\nexport function handle() {{}}\n{body}");
            let (call_result, call_records) = invoked(call);
            let (load_result, load_records) = loaded(load);
            for (headline, result, records) in [
                ("handle threw", error_name(&call_result), call_records),
                (
                    "the module failed to load",
                    error_name(&load_result),
                    load_records,
                ),
            ] {
                let prefix = format!("[runv8] {headline}: {said}");
                let ok = result == "JsException"
                    && records.len() == 1
                    && records[0].2.split(" (line ").next() == Some(prefix.as_str());
                if !ok {
                    failures.push(format!(
                        "{body}\n  want {prefix:?}\n  got {result} {records:?}"
                    ));
                }
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// The text is cut to one record, and only what the record holds is copied: joining any of
    /// these strings into one piece would take more than the whole heap of the task.
    #[test]
    fn a_long_text_is_cut_without_being_copied() {
        const LONG: &str = "'\\u0100'.repeat(100 << 20)";
        let cases = [
            (format!("throw new Error({LONG})"), "Error: \u{100}"),
            (format!("throw {LONG}"), "\u{100}"),
            (
                format!("throw {{name: {LONG}, message: {LONG}}}"),
                "\u{100}",
            ),
            (
                "throw new Error('x'.repeat(1 << 20))".to_owned(),
                "Error: xxx",
            ),
            // A surrogate pair cut in half is not taken for two characters.
            (
                "throw '\\ud83d\\ude00'.repeat(1 << 20)".to_owned(),
                "\u{1f600}",
            ),
        ];
        for (body, start) in cases {
            let source = format!("export function handle() {{ {body} }}");
            let (result, records, heap_used) = on_v8_thread(move || {
                let (mut task, initialized) = Task::load(source, 64 << 20);
                initialized.expect("initialized");
                let result = task.call(FAR);
                let stats = task.worker.stats(&task.key).expect("stats");
                (result, records(&mut task), stats.heap_used_bytes)
            });
            assert!(
                matches!(result, Err(EngineError::JsException)),
                "{body}: {result:?}"
            );
            // V8 lets one such allocation through, past the heap's limit.
            assert!(heap_used < 16 << 20, "{body}: {heap_used} bytes of heap");
            let [(_, _, line)] = records.as_slice() else {
                panic!("{body}: {records:?}");
            };
            assert!(
                line.starts_with(&format!("[runv8] handle threw: {start}")),
                "{body}: {line}"
            );
            assert!(line.contains("\u{2026} (line 1, column "), "{body}: {line}");
            assert!(!line.contains('\u{fffd}'), "{body}: {line}");
            assert!(
                line.len() > LIMIT - 8 && line.len() <= LIMIT,
                "{body}: {}",
                line.len()
            );
        }
    }

    #[test]
    fn nothing_is_said_of_a_call_that_is_stopped_or_of_its_input() {
        on_v8_thread(|| {
            for body in [
                "for (;;);",
                "try { for (;;); } finally { throw new Error('late') }",
                "return {toJSON() { for (;;); }}",
            ] {
                let mut task = Task::initialize(format!("export function handle() {{ {body} }}"));
                let result = task.call(std::time::Duration::from_millis(200));
                assert!(
                    matches!(result, Err(EngineError::DeadlineExceeded)),
                    "{body}: {result:?}"
                );
                assert_eq!(records(&mut task), [], "{body}");
                let acks = task.worker.take_destroy_acks().expect("acks");
                assert_eq!(acks[0].log_seq, 0, "{body}");
            }
            let (mut task, result) =
                Task::load("export function handle() {}; for (;;);".to_owned(), HEAP);
            assert!(
                matches!(result, Err(EngineError::DeadlineExceeded)),
                "{result:?}"
            );
            assert_eq!(records(&mut task), []);

            let mut task = Task::initialize("export function handle() { return 1 }".to_owned());
            for input in [&b"{"[..], b"1e999"] {
                let result = task.call_with(input, FAR);
                assert!(
                    matches!(result, Err(EngineError::InvalidJson)),
                    "{result:?}"
                );
            }
            assert_eq!(records(&mut task), []);
        });
    }

    /// The reason is a record like any other: it takes a number, and it is kept only within what
    /// the call and the task may still log.
    #[test]
    fn a_reason_beyond_the_bounds_is_dropped_and_keeps_its_number() {
        for spend in [
            "for (let i = 0; i < 64; i++) console.log('');",
            "for (let i = 0; i < 8; i++) console.log('x'.repeat(1024));",
            // What the task may log over time, in lines.
            "console.log('\\n'.repeat(1000));",
        ] {
            let source = format!("export function handle() {{ {spend} throw new Error('boom') }}");
            on_v8_thread(move || {
                let mut task = Task::initialize(source);
                let result = task.call(FAR);
                assert!(matches!(result, Err(EngineError::JsException)));
                let kept = records(&mut task);
                assert!(
                    kept.iter().all(|record| record.0 == "stdout"),
                    "{spend}: {kept:?}"
                );
                let written = kept.len() as u64;
                task.worker.destroy_idle(&task.key).expect("destroyed");
                let ack = task.worker.idle_receipt(
                    &task.key,
                    crate::DestroyCause::Term,
                    crate::DestroyExecutionKind::Idle,
                );
                assert_eq!(ack.log_seq, written + 1, "{spend}");
            });
        }
    }
}
