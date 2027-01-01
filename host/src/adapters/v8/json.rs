use std::time::Instant;

use crate::driver::host_runtime::room::{Hold, OutputReserve, reserve_output};
use crate::{EngineError, wire};

const MAX_DEPTH: usize = 512;

/// Why a value may not be sent as JSON: what the task is told of an `InvalidJson` output.
#[derive(Clone, Copy)]
pub(crate) enum NotJson {
    /// The whole result has no JSON text.
    Nothing,
    /// An array holds what has no JSON text, or has a hole.
    ArrayElement,
    ArrayProperty,
    Promise,
    BigInt,
    SymbolObject,
    NotFinite,
    Cycle,
    TooDeep,
    /// V8 did not give what it says the value is.
    Unreadable,
}

impl NotJson {
    pub(crate) fn why(self) -> &'static str {
        match self {
            Self::Nothing => "undefined, a function or a symbol, itself or from its toJSON",
            Self::ArrayElement => {
                "an array with a hole, or with undefined, a function or a symbol, itself or from its toJSON"
            }
            Self::ArrayProperty => "an array with extra properties",
            Self::Promise => "a Promise (handle must return synchronously)",
            Self::BigInt => "a BigInt",
            Self::SymbolObject => "a Symbol object",
            Self::NotFinite => "NaN or Infinity",
            Self::Cycle => "a circular reference",
            // `MAX_DEPTH`.
            Self::TooDeep => "nested deeper than 512",
            Self::Unreadable => "a value that cannot be read",
        }
    }
}

/// Why an output was not written.
pub(crate) enum Unsent {
    /// `InvalidJson`.
    NotJson(NotJson),
    /// Anything else: the task's code threw, the text is too large or there is no memory for it,
    /// or the deadline passed.
    Failed(EngineError),
}

impl Unsent {
    pub(crate) fn into_error(self) -> EngineError {
        match self {
            Self::NotJson(_) => EngineError::InvalidJson,
            Self::Failed(error) => error,
        }
    }
}

impl From<NotJson> for Unsent {
    fn from(why: NotJson) -> Self {
        Self::NotJson(why)
    }
}

impl From<EngineError> for Unsent {
    fn from(error: EngineError) -> Self {
        Self::Failed(error)
    }
}

pub(crate) fn parse_input<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    input: &[u8],
    reflect_own_keys: v8::Local<'s, v8::Function>,
    deadline: Instant,
) -> Result<v8::Local<'s, v8::Value>, EngineError> {
    if input.len() > wire::MAX_JSON_BYTES {
        return Err(EngineError::TooLarge);
    }
    std::str::from_utf8(input).map_err(|_| EngineError::InvalidJson)?;
    check_deadline(deadline)?;
    let input = v8::String::new_from_utf8(scope, input, v8::NewStringType::Normal)
        .ok_or(EngineError::InvalidJson)?;
    let value = v8::json::parse(scope, input).ok_or(EngineError::InvalidJson)?;
    validate_parsed(scope, value, reflect_own_keys, deadline, 0)?;
    Ok(value)
}

pub(crate) fn serialize_output<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    deadline: Instant,
) -> Result<Vec<u8>, Unsent> {
    serialize_unheld(scope, value, reflect_own_keys, deadline, false)
}

/// Serializes a private Worker packet, interpreting its string body as a USVString.
pub(crate) fn serialize_worker_response<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    deadline: Instant,
) -> Result<Vec<u8>, Unsent> {
    serialize_unheld(scope, value, reflect_own_keys, deadline, true)
}

fn serialize_unheld<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    deadline: Instant,
    normalize_body: bool,
) -> Result<Vec<u8>, Unsent> {
    let mut writer = Writer {
        // Empty: every byte of it is asked for where the request may be refused.
        bytes: Vec::new(),
        deadline,
        held: None,
        no_room: false,
        normalize_body,
    };
    serialize(scope, value, reflect_own_keys, &mut writer)?;
    Ok(writer.bytes)
}

pub(crate) enum HeldWriteError {
    Unsent(Unsent),
    NoRoom,
}

/// Writes metadata for a collected HTTP body using the body's existing hold.
pub(crate) fn serialize_held<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    deadline: Instant,
    held: &Hold,
) -> Result<Vec<u8>, HeldWriteError> {
    let mut writer = Writer {
        bytes: Vec::new(),
        deadline,
        held: Some(held),
        no_room: false,
        normalize_body: false,
    };
    match serialize(scope, value, reflect_own_keys, &mut writer) {
        Ok(()) => Ok(writer.bytes),
        Err(_) if writer.no_room => Err(HeldWriteError::NoRoom),
        Err(error) => Err(HeldWriteError::Unsent(error)),
    }
}

fn serialize<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    writer: &mut Writer<'_>,
) -> Result<(), Unsent> {
    let root_key: v8::Local<'s, v8::Value> = v8::String::empty(scope).into();
    let root = resolve(scope, value, root_key, writer.deadline, 0, false)?;
    write_json(scope, root, reflect_own_keys, writer, None, 0)
}

/// Adds a text body if it fits the old output representation. Both buffers stay charged.
pub(crate) fn try_write_response_text(
    metadata: &mut Vec<u8>,
    body: &[u8],
    held: &Hold,
    deadline: Instant,
) -> Result<bool, HeldWriteError> {
    const FIELD: &[u8] = b",\"body\":\"";
    const END: &[u8] = b"\"}";
    if std::str::from_utf8(body).is_err() {
        return Ok(false);
    }
    let failure = |error| HeldWriteError::Unsent(Unsent::Failed(error));
    let Some(prefix) = metadata.len().checked_sub(1) else {
        return Err(failure(EngineError::InvalidJson));
    };
    let mut length = prefix + FIELD.len() + body.len() + END.len();
    let runs = || body.split_inclusive(|&byte| escapes_json_byte(byte));
    for run in runs() {
        check_deadline(deadline).map_err(failure)?;
        if let Some(&last) = run.last().filter(|&&byte| escapes_json_byte(byte)) {
            length += escaped_char(char::from(last), &mut [0; 6]).len() - 1;
        }
        if length > wire::MAX_JSON_BYTES {
            return Ok(false);
        }
    }
    match reserve_output(metadata, held, length) {
        Ok(()) => {}
        Err(OutputReserve::TooLarge) => return Ok(false),
        Err(OutputReserve::NoRoom) => return Err(HeldWriteError::NoRoom),
        Err(OutputReserve::Allocation) => return Err(failure(EngineError::OutOfMemory)),
    }
    metadata.truncate(prefix);
    metadata.extend_from_slice(FIELD);
    for run in runs() {
        check_deadline(deadline).map_err(failure)?;
        if let Some((&last, prefix)) = run
            .split_last()
            .filter(|(last, _)| escapes_json_byte(**last))
        {
            metadata.extend_from_slice(prefix);
            metadata.extend_from_slice(escaped_char(char::from(last), &mut [0; 6]));
        } else {
            metadata.extend_from_slice(run);
        }
    }
    metadata.extend_from_slice(END);
    Ok(true)
}

fn validate_parsed<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    deadline: Instant,
    depth: usize,
) -> Result<(), EngineError> {
    check_deadline(deadline)?;
    if depth > MAX_DEPTH {
        return Err(EngineError::InvalidJson);
    }
    if value.is_number() {
        return if value.number_value(scope).is_some_and(f64::is_finite) {
            Ok(())
        } else {
            Err(EngineError::InvalidJson)
        };
    }
    if value.is_array() {
        let array =
            v8::Local::<v8::Array>::try_from(value).map_err(|_| EngineError::InvalidJson)?;
        if array.length() as usize > wire::MAX_JSON_BYTES {
            return Err(EngineError::TooLarge);
        }
        for index in 0..array.length() {
            check_deadline(deadline)?;
            let item = array
                .get_index(scope, index)
                .ok_or(EngineError::InvalidJson)?;
            validate_parsed(scope, item, reflect_own_keys, deadline, depth + 1)?;
        }
        return Ok(());
    }
    if value.is_object() {
        let object = value.to_object(scope).ok_or(EngineError::InvalidJson)?;
        let keys = own_keys(scope, reflect_own_keys, value, deadline)?;
        visit_key_indices(
            keys.length(),
            || check_deadline(deadline),
            |index| {
                let key = keys
                    .get_index(scope, index)
                    .ok_or(EngineError::JsException)?;
                if key.is_symbol() {
                    return Err(EngineError::InvalidJson);
                }
                let key =
                    v8::Local::<v8::String>::try_from(key).map_err(|_| EngineError::InvalidJson)?;
                let descriptor = object
                    .get_own_property_descriptor(scope, key.into())
                    .ok_or(EngineError::InvalidJson)?;
                let enumerable = descriptor
                    .to_object(scope)
                    .and_then(|descriptor| {
                        let name = v8::String::new(scope, "enumerable")?;
                        descriptor.get(scope, name.into())
                    })
                    .is_some_and(|flag| flag.is_true());
                if !enumerable {
                    return Ok(());
                }
                let child = object
                    .get(scope, key.into())
                    .ok_or(EngineError::InvalidJson)?;
                validate_parsed(scope, child, reflect_own_keys, deadline, depth + 1)?;
                Ok(())
            },
        )?;
    }
    Ok(())
}

fn own_keys<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    value: v8::Local<'s, v8::Value>,
    deadline: Instant,
) -> Result<v8::Local<'s, v8::Array>, EngineError> {
    check_deadline(deadline)?;
    let receiver = v8::undefined(scope).into();
    let keys = reflect_own_keys
        .call(scope, receiver, &[value])
        .ok_or(EngineError::JsException)?;
    let keys = v8::Local::<v8::Array>::try_from(keys).map_err(|_| EngineError::JsException)?;
    check_deadline(deadline)?;
    Ok(keys)
}

fn visit_key_indices<E: From<EngineError>>(
    length: u32,
    mut check: impl FnMut() -> Result<(), EngineError>,
    mut visit: impl FnMut(u32) -> Result<(), E>,
) -> Result<(), E> {
    for index in 0..length {
        check()?;
        visit(index)?;
    }
    Ok(())
}

fn parse_array_index(units: &[u16], array_length: u32) -> Option<u32> {
    if units.is_empty() || units.len() > 10 || (units.len() > 1 && units[0] == b'0' as u16) {
        return None;
    }
    let mut index = 0u32;
    for unit in units {
        if !(b'0' as u16..=b'9' as u16).contains(unit) {
            return None;
        }
        index = index
            .checked_mul(10)?
            .checked_add(u32::from(*unit - b'0' as u16))?;
    }
    (index < array_length).then_some(index)
}

fn is_array_index_key(
    scope: &v8::PinScope<'_, '_>,
    key: v8::Local<v8::String>,
    array_length: u32,
) -> bool {
    let length = key.length();
    if length == 0 || length > 10 {
        return false;
    }
    let mut units = [0u16; 10];
    key.write_v2(scope, 0, &mut units[..length], v8::WriteFlags::empty());
    parse_array_index(&units[..length], array_length).is_some()
}

fn is_length_key(scope: &v8::PinScope<'_, '_>, key: v8::Local<v8::String>) -> bool {
    if key.length() != 6 {
        return false;
    }
    let mut units = [0u16; 6];
    key.write_v2(scope, 0, &mut units, v8::WriteFlags::empty());
    units
        == [
            b'l' as u16,
            b'e' as u16,
            b'n' as u16,
            b'g' as u16,
            b't' as u16,
            b'h' as u16,
        ]
}

struct Writer<'a> {
    bytes: Vec<u8>,
    deadline: Instant,
    held: Option<&'a Hold>,
    no_room: bool,
    normalize_body: bool,
}

impl Writer<'_> {
    fn append(&mut self, value: &[u8]) -> Result<(), EngineError> {
        check_deadline(self.deadline)?;
        let new_len = self
            .bytes
            .len()
            .checked_add(value.len())
            .ok_or(EngineError::TooLarge)?;
        if new_len > wire::MAX_JSON_BYTES {
            return Err(EngineError::TooLarge);
        }
        if let Some(held) = self.held {
            match reserve_output(&mut self.bytes, held, new_len) {
                Ok(()) => {}
                Err(OutputReserve::TooLarge) => return Err(EngineError::TooLarge),
                Err(OutputReserve::NoRoom) => {
                    self.no_room = true;
                    return Err(EngineError::TooLarge);
                }
                Err(OutputReserve::Allocation) => return Err(EngineError::OutOfMemory),
            }
        } else {
            self.bytes
                .try_reserve(value.len())
                .map_err(|_| EngineError::OutOfMemory)?;
        }
        self.bytes.extend_from_slice(value);
        Ok(())
    }

    fn string<'s>(
        &mut self,
        scope: &v8::PinScope<'s, '_>,
        value: v8::Local<'s, v8::String>,
        normalize: bool,
    ) -> Result<(), EngineError> {
        check_deadline(self.deadline)?;
        let length = value.length();
        // Every UTF-16 code unit needs at least one JSON byte, plus quotes.
        // Refuse a known overflow before walking the string under its deadline.
        let minimum = self
            .bytes
            .len()
            .checked_add(length)
            .and_then(|length| length.checked_add(2))
            .ok_or(EngineError::TooLarge)?;
        if minimum > wire::MAX_JSON_BYTES {
            return Err(EngineError::TooLarge);
        }
        self.append(b"\"")?;
        let mut offset = 0usize;
        let mut chunk = [0u16; 256];
        let mut pending_high_surrogate = None;
        while offset < length {
            check_deadline(self.deadline)?;
            let chunk_len = (length - offset).min(chunk.len());
            value.write_v2(
                scope,
                u32::try_from(offset).map_err(|_| EngineError::TooLarge)?,
                &mut chunk[..chunk_len],
                v8::WriteFlags::empty(),
            );
            // A plain ASCII chunk needs no escaping or surrogate handling.
            // The bounded copy is checked against the original deadline and
            // size limit once, rather than once for every individual byte.
            if pending_high_surrogate.is_none()
                && chunk[..chunk_len].iter().all(|&unit| {
                    (0x20..=0x7f).contains(&unit) && unit != b'"' as u16 && unit != b'\\' as u16
                })
            {
                let mut ascii = [0u8; 256];
                for (byte, &unit) in ascii.iter_mut().zip(&chunk[..chunk_len]) {
                    *byte = unit as u8;
                }
                self.append(&ascii[..chunk_len])?;
                offset += chunk_len;
                continue;
            }
            for &unit in &chunk[..chunk_len] {
                check_deadline(self.deadline)?;
                if let Some(high) = pending_high_surrogate.take() {
                    if (0xdc00..=0xdfff).contains(&unit) {
                        let scalar = 0x1_0000
                            + (((u32::from(high) - 0xd800) << 10) | (u32::from(unit) - 0xdc00));
                        let ch = char::from_u32(scalar).ok_or(EngineError::InvalidJson)?;
                        self.append_char(ch)?;
                        continue;
                    }
                    self.append_lone_surrogate(high, normalize)?;
                }
                match unit {
                    0xd800..=0xdbff => pending_high_surrogate = Some(unit),
                    0xdc00..=0xdfff => self.append_lone_surrogate(unit, normalize)?,
                    _ => {
                        let ch = char::from_u32(u32::from(unit)).ok_or(EngineError::InvalidJson)?;
                        self.append_char(ch)?;
                    }
                }
            }
            offset += chunk_len;
        }
        if let Some(high) = pending_high_surrogate {
            self.append_lone_surrogate(high, normalize)?;
        }
        self.append(b"\"")
    }

    fn append_lone_surrogate(&mut self, unit: u16, normalize: bool) -> Result<(), EngineError> {
        if normalize {
            return self.append_char(char::REPLACEMENT_CHARACTER);
        }
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let value = u32::from(unit);
        let escaped = [
            b'\\',
            b'u',
            HEX[((value >> 12) & 0xf) as usize],
            HEX[((value >> 8) & 0xf) as usize],
            HEX[((value >> 4) & 0xf) as usize],
            HEX[(value & 0xf) as usize],
        ];
        self.append(&escaped)
    }

    fn append_char(&mut self, ch: char) -> Result<(), EngineError> {
        self.append(escaped_char(ch, &mut [0; 6]))
    }
}

fn escapes_json_byte(byte: u8) -> bool {
    byte < b' ' || byte == b'"' || byte == b'\\'
}

fn escaped_char(ch: char, buffer: &mut [u8; 6]) -> &[u8] {
    match ch {
        '"' => b"\\\"",
        '\\' => b"\\\\",
        '\u{0008}' => b"\\b",
        '\u{000c}' => b"\\f",
        '\n' => b"\\n",
        '\r' => b"\\r",
        '\t' => b"\\t",
        ch if ch <= '\u{001f}' => {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let value = ch as usize;
            *buffer = [b'\\', b'u', b'0', b'0', HEX[value >> 4], HEX[value & 0xf]];
            buffer
        }
        ch => ch.encode_utf8(buffer).as_bytes(),
    }
}

/// A value after `toJSON`, sorted by how it is written. Deciding it may run the task's code.
enum Json<'s> {
    /// `undefined`, a function or a symbol: it has no JSON text of its own.
    Absent,
    Null,
    Bool(bool),
    Number(v8::Local<'s, v8::Value>),
    String(v8::Local<'s, v8::String>),
    Array(v8::Local<'s, v8::Array>),
    Object(v8::Local<'s, v8::Object>),
}

/// Decides what `value`, held under `key`, is written as. The limit on depth is on what is
/// written: a property that is left out is nowhere in the text.
fn resolve<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    key: v8::Local<'s, v8::Value>,
    deadline: Instant,
    depth: usize,
    is_property: bool,
) -> Result<Json<'s>, Unsent> {
    check_deadline(deadline)?;
    // Only an object's property can be left out, so only there does `toJSON` have a say in
    // whether something too deep is written at all.
    if depth > MAX_DEPTH && !is_property {
        return Err(NotJson::TooDeep.into());
    }
    let json = after_to_json(scope, value, key, deadline, is_property)?;
    if depth > MAX_DEPTH && !matches!(json, Json::Absent) {
        return Err(NotJson::TooDeep.into());
    }
    Ok(json)
}

/// Calls the `toJSON` of `value` and sorts the result. A function is asked for `toJSON` only as
/// the value of an object's property.
fn after_to_json<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    key: v8::Local<'s, v8::Value>,
    deadline: Instant,
    is_property: bool,
) -> Result<Json<'s>, Unsent> {
    if !value.is_object()
        || (value.is_function() && !is_property)
        || value.is_promise()
        || value.is_big_int_object()
        || value.is_symbol_object()
    {
        return classify(scope, value);
    }
    let object = value.to_object(scope).ok_or(EngineError::JsException)?;
    let to_json_key = v8::String::new(scope, "toJSON").ok_or(EngineError::JsException)?;
    let to_json = object
        .get(scope, to_json_key.into())
        .ok_or(EngineError::JsException)?;
    if !to_json.is_function() {
        return classify(scope, value);
    }
    let function =
        v8::Local::<v8::Function>::try_from(to_json).map_err(|_| EngineError::JsException)?;
    // `toJSON` may itself be a getter that ran past the deadline.
    check_deadline(deadline)?;
    let value = function
        .call(scope, value, &[key])
        .ok_or(EngineError::JsException)?;
    check_deadline(deadline)?;
    classify(scope, value)
}

/// Sorts a value that needs no further `toJSON`. A value that has no JSON form and may not be
/// left out (a BigInt, a Promise, a number that is not finite) is an error.
fn classify<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
) -> Result<Json<'s>, Unsent> {
    if value.is_undefined() || value.is_function() || value.is_symbol() {
        return Ok(Json::Absent);
    }
    if value.is_null() {
        return Ok(Json::Null);
    }
    if value.is_boolean() {
        return Ok(Json::Bool(value.is_true()));
    }
    if value.is_number() {
        let number = value.number_value(scope).ok_or(NotJson::Unreadable)?;
        return if number.is_finite() {
            Ok(Json::Number(value))
        } else {
            Err(NotJson::NotFinite.into())
        };
    }
    if value.is_string() {
        return v8::Local::<v8::String>::try_from(value)
            .map(Json::String)
            .map_err(|_| NotJson::Unreadable.into());
    }
    if value.is_big_int() || value.is_big_int_object() {
        return Err(NotJson::BigInt.into());
    }
    if value.is_promise() {
        return Err(NotJson::Promise.into());
    }
    if value.is_symbol_object() {
        return Err(NotJson::SymbolObject.into());
    }
    if value.is_array() {
        return v8::Local::<v8::Array>::try_from(value)
            .map(Json::Array)
            .map_err(|_| NotJson::Unreadable.into());
    }
    value
        .to_object(scope)
        .map(Json::Object)
        .ok_or_else(|| EngineError::JsException.into())
}

/// The objects being written, innermost first, kept to find a cycle. Each is held by the handle
/// scope of the property or element it was reached through.
struct Ancestor<'a, 's> {
    object: v8::Local<'s, v8::Object>,
    outer: Option<&'a Ancestor<'a, 's>>,
}

/// Writes a value `resolve` decided on. An absent one is an error here: an object leaves such a
/// property out before it gets this far, and nothing else can, an array proxy's properties
/// included.
fn write_json<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    json: Json<'s>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    writer: &mut Writer,
    ancestors: Option<&Ancestor<'_, 's>>,
    depth: usize,
) -> Result<(), Unsent> {
    let (object, array): (v8::Local<v8::Object>, _) = match json {
        // Below the root, only an array's element, or a property behind an array proxy, comes
        // here with nothing.
        Json::Absent if depth == 0 => return Err(NotJson::Nothing.into()),
        Json::Absent => return Err(NotJson::ArrayElement.into()),
        Json::Null => return Ok(writer.append(b"null")?),
        Json::Bool(true) => return Ok(writer.append(b"true")?),
        Json::Bool(false) => return Ok(writer.append(b"false")?),
        Json::Number(value) => {
            let text = value.to_string(scope).ok_or(EngineError::JsException)?;
            let text = bounded_string(scope, text, writer.deadline)?;
            return Ok(writer.append(text.as_bytes())?);
        }
        Json::String(string) => return Ok(writer.string(scope, string, false)?),
        Json::Array(array) => (array.into(), Some(array)),
        Json::Object(object) => (object, None),
    };
    if std::iter::successors(ancestors, |ancestor| ancestor.outer)
        .any(|ancestor| ancestor.object.strict_equals(object.into()))
    {
        return Err(NotJson::Cycle.into());
    }
    let ancestors = Ancestor {
        object,
        outer: ancestors,
    };
    match array {
        Some(array) => write_array(scope, array, reflect_own_keys, writer, &ancestors, depth),
        None => write_object(scope, object, reflect_own_keys, writer, &ancestors, depth),
    }
}

fn write_array<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    array: v8::Local<'s, v8::Array>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    writer: &mut Writer,
    ancestors: &Ancestor<'_, 's>,
    depth: usize,
) -> Result<(), Unsent> {
    if array.length() as usize > wire::MAX_JSON_BYTES {
        return Err(EngineError::TooLarge.into());
    }
    let object: v8::Local<v8::Object> = array.into();
    let deadline = writer.deadline;
    let keys = own_keys(scope, reflect_own_keys, array.into(), deadline)?;
    visit_key_indices(
        keys.length(),
        || check_deadline(deadline),
        |index| {
            v8::scope!(let scope, scope);
            let key = keys
                .get_index(scope, index)
                .ok_or(EngineError::JsException)?;
            if key.is_symbol() {
                return Err(Unsent::from(NotJson::ArrayProperty));
            }
            let key = v8::Local::<v8::String>::try_from(key).map_err(|_| NotJson::Unreadable)?;
            if is_array_index_key(scope, key, array.length()) || is_length_key(scope, key) {
                return Ok(());
            }
            let descriptor = object
                .get_own_property_descriptor(scope, key.into())
                .ok_or(EngineError::JsException)?;
            let enumerable = descriptor
                .to_object(scope)
                .and_then(|descriptor| {
                    descriptor.get(scope, v8::String::new(scope, "enumerable")?.into())
                })
                .is_some_and(|flag| flag.is_true());
            if enumerable {
                return Err(NotJson::ArrayProperty.into());
            }
            Ok(())
        },
    )?;
    writer.append(b"[")?;
    for index in 0..array.length() {
        // What one element makes on the V8 heap is garbage once it is written.
        v8::scope!(let scope, scope);
        check_deadline(writer.deadline)?;
        if index > 0 {
            writer.append(b",")?;
        }
        let property =
            v8::String::new(scope, &index.to_string()).ok_or(EngineError::JsException)?;
        if !object
            .has_own_property(scope, property.into())
            .ok_or(EngineError::JsException)?
        {
            return Err(NotJson::ArrayElement.into());
        }
        let item = object
            .get_index(scope, index)
            .ok_or(EngineError::JsException)?;
        let key = v8::String::new(scope, &index.to_string())
            .ok_or(EngineError::JsException)?
            .into();
        let item = resolve(scope, item, key, deadline, depth + 1, false)?;
        write_json(
            scope,
            item,
            reflect_own_keys,
            writer,
            Some(ancestors),
            depth + 1,
        )?;
    }
    Ok(writer.append(b"]")?)
}

/// Whether `object` is a proxy, or a chain of them, around an array. V8 does not count it as an
/// array, so it is written as an object, yet it may hold only what an array may.
fn is_array_proxy<'s>(scope: &v8::PinScope<'s, '_>, object: v8::Local<'s, v8::Object>) -> bool {
    let mut value: v8::Local<v8::Value> = object.into();
    while let Ok(proxy) = v8::Local::<v8::Proxy>::try_from(value) {
        value = proxy.get_target(scope);
    }
    object.is_proxy() && value.is_array()
}

fn write_object<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    object: v8::Local<'s, v8::Object>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    writer: &mut Writer,
    ancestors: &Ancestor<'_, 's>,
    depth: usize,
) -> Result<(), Unsent> {
    let deadline = writer.deadline;
    let array_proxy = is_array_proxy(scope, object);
    let keys = own_keys(scope, reflect_own_keys, object.into(), deadline)?;
    let body_key = if depth == 0 && writer.normalize_body {
        Some(v8::String::new(scope, "body").ok_or(EngineError::JsException)?)
    } else {
        None
    };
    let mut emitted = 0usize;
    writer.append(b"{")?;
    visit_key_indices(
        keys.length(),
        || check_deadline(deadline),
        |index| {
            // What one property makes on the V8 heap, written or left out, is garbage after it.
            v8::scope!(let scope, scope);
            let key = keys
                .get_index(scope, index)
                .ok_or(EngineError::JsException)?;
            // Symbol keys are not written. A plain object's are passed over unasked; an array
            // proxy may not have one, as an array may not.
            if key.is_symbol() && !array_proxy {
                return Ok(());
            }
            let key = v8::Local::<v8::Name>::try_from(key).map_err(|_| NotJson::Unreadable)?;
            let descriptor = object
                .get_own_property_descriptor(scope, key)
                .ok_or(EngineError::JsException)?;
            // An `ownKeys` trap may list a key that the object does not have.
            if descriptor.is_undefined() {
                return Ok(());
            }
            let Ok(key) = v8::Local::<v8::String>::try_from(key) else {
                return Err(NotJson::ArrayProperty.into());
            };
            let enumerable = descriptor
                .to_object(scope)
                .and_then(|descriptor| {
                    let name = v8::String::new(scope, "enumerable")?;
                    descriptor.get(scope, name.into())
                })
                .is_some_and(|flag| flag.is_true());
            if !enumerable {
                return Ok(());
            }
            let child_key: v8::Local<v8::Value> = key.into();
            // A proxy's descriptor trap may have run past the deadline.
            check_deadline(deadline)?;
            let child = object
                .get(scope, child_key)
                .ok_or(EngineError::JsException)?;
            // Decided before anything is written: a property that is left out writes nothing.
            // Behind an array proxy none is left out: no function is asked for `toJSON`, as in
            // an array, and what has no JSON text is refused when it is written.
            let child = resolve(scope, child, child_key, deadline, depth + 1, !array_proxy)?;
            if matches!(child, Json::Absent) && !array_proxy {
                return Ok(());
            }
            if emitted > 0 {
                writer.append(b",")?;
            }
            emitted += 1;
            writer.string(scope, key, false)?;
            writer.append(b":")?;
            if body_key.is_some_and(|body_key| key.string_equals(body_key))
                && let Json::String(text) = child
            {
                return Ok(writer.string(scope, text, true)?);
            }
            write_json(
                scope,
                child,
                reflect_own_keys,
                writer,
                Some(ancestors),
                depth + 1,
            )
        },
    )?;
    Ok(writer.append(b"}")?)
}

fn bounded_string<'s>(
    scope: &v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::String>,
    deadline: Instant,
) -> Result<String, EngineError> {
    check_deadline(deadline)?;
    if value.utf8_length(scope) > wire::MAX_JSON_BYTES {
        return Err(EngineError::TooLarge);
    }
    let result = value.to_rust_string_lossy(scope);
    check_deadline(deadline)?;
    Ok(result)
}

fn check_deadline(deadline: Instant) -> Result<(), EngineError> {
    if Instant::now() >= deadline {
        Err(EngineError::DeadlineExceeded)
    } else {
        Ok(())
    }
}
