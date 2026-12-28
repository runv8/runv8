use std::time::Instant;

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
    /// Anything else: the task's code threw, the text is too large, or the deadline passed.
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
    let mut writer = Writer {
        bytes: Vec::with_capacity(wire::MAX_JSON_BYTES.min(4096)),
        deadline,
    };
    let root_key: v8::Local<'s, v8::Value> = v8::String::empty(scope).into();
    let root = resolve(scope, value, root_key, deadline, 0, false)?;
    write_json(scope, root, reflect_own_keys, &mut writer, None, 0)?;
    Ok(writer.bytes)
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

struct Writer {
    bytes: Vec<u8>,
    deadline: Instant,
}

impl Writer {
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
        self.bytes
            .try_reserve(value.len())
            .map_err(|_| EngineError::TooLarge)?;
        self.bytes.extend_from_slice(value);
        Ok(())
    }

    fn string<'s>(
        &mut self,
        scope: &v8::PinScope<'s, '_>,
        value: v8::Local<'s, v8::String>,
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
                    self.append_surrogate_escape(high)?;
                }
                match unit {
                    0xd800..=0xdbff => pending_high_surrogate = Some(unit),
                    0xdc00..=0xdfff => self.append_surrogate_escape(unit)?,
                    _ => {
                        let ch = char::from_u32(u32::from(unit)).ok_or(EngineError::InvalidJson)?;
                        self.append_char(ch)?;
                    }
                }
            }
            offset += chunk_len;
        }
        if let Some(high) = pending_high_surrogate {
            self.append_surrogate_escape(high)?;
        }
        self.append(b"\"")
    }

    fn append_surrogate_escape(&mut self, unit: u16) -> Result<(), EngineError> {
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
        match ch {
            '"' => self.append(b"\\\"")?,
            '\\' => self.append(b"\\\\")?,
            '\u{0008}' => self.append(b"\\b")?,
            '\u{000c}' => self.append(b"\\f")?,
            '\n' => self.append(b"\\n")?,
            '\r' => self.append(b"\\r")?,
            '\t' => self.append(b"\\t")?,
            ch if ch <= '\u{001f}' => {
                const HEX: &[u8; 16] = b"0123456789abcdef";
                let value = ch as u32;
                let escaped = [
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[((value >> 4) & 0xf) as usize],
                    HEX[(value & 0xf) as usize],
                ];
                self.append(&escaped)?;
            }
            ch => {
                let mut encoded = [0; 4];
                self.append(ch.encode_utf8(&mut encoded).as_bytes())?;
            }
        }
        Ok(())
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

/// Decides what `value`, held under `key`, is written as: calls its `toJSON` and sorts the
/// result. A function is asked for `toJSON` only as the value of an object's property.
fn resolve<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    key: v8::Local<'s, v8::Value>,
    deadline: Instant,
    depth: usize,
    is_property: bool,
) -> Result<Json<'s>, Unsent> {
    check_deadline(deadline)?;
    if depth > MAX_DEPTH {
        return Err(NotJson::TooDeep.into());
    }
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
/// property out before it gets this far, and nothing else can.
fn write_json<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    json: Json<'s>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    writer: &mut Writer,
    ancestors: Option<&Ancestor<'_, 's>>,
    depth: usize,
) -> Result<(), Unsent> {
    let (object, array): (v8::Local<v8::Object>, _) = match json {
        // Below the root, only an array and a proxy of one come here with nothing.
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
        Json::String(string) => return Ok(writer.string(scope, string)?),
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
            if key.is_symbol() {
                return if array_proxy {
                    Err(NotJson::ArrayProperty.into())
                } else {
                    Ok(())
                };
            }
            let key = v8::Local::<v8::String>::try_from(key).map_err(|_| NotJson::Unreadable)?;
            let descriptor = object
                .get_own_property_descriptor(scope, key.into())
                .ok_or(EngineError::JsException)?;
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
            writer.string(scope, key)?;
            writer.append(b":")?;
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

#[cfg(test)]
mod tests {
    use std::ffi::c_void;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use super::serialize_output;
    use crate::test_v8::{FAR, Task, on_v8_thread};
    use crate::{EngineError, wire};

    // Each case is a script whose completion value is serialized. `trace` is an array for the
    // getters, `toJSON`s and traps to record in.

    /// The Host writes the text `JSON.stringify` writes, from the same calls.
    const AS_STRINGIFY: &[&str] = &[
        r#"({status: 200, body: {name: "taro", nickname: undefined}, f() {}, g: () => 1,
            h: class {}, p: new Proxy(() => 1, {}), s: Symbol("s"), z: 1})"#,
        "[{a: undefined, b: Symbol()}, {[Symbol.iterator]: 1}]",
        "({a: {toJSON() {}}, b: {toJSON: () => () => 1}, c: {toJSON: () => Symbol()},
            d: Object.assign(() => 1, {toJSON() {}}), e: 1})",
        "({f: Object.assign(() => 1, {toJSON() { return 5 }})})",
        r#"Object.defineProperties({[Symbol("k")]: 1, a: 2}, {h: {value: 2}, [Symbol()]: {value: 1}})"#,
        r#""s""#,
        "[null, true, false, -0, {z: -0}, 1e21, 1e20, 1e-7, 1e-6, 1.7976931348623157e308,
            5e-324, 9007199254740993, 0.1 + 0.2, -1e300, 100, -12.5]",
        r#"Object.defineProperty([1], "x", {value: 2})"#,
        "[[], {}]",
        "Object.assign(new Number(1), {toJSON() { return 2 }})",
        "new Proxy({a: 1, b: undefined}, {})",
        r#"new Proxy({}, {ownKeys: () => ["y", "x"],
            getOwnPropertyDescriptor: () => ({value: 0, enumerable: true, configurable: true}),
            get: (_, key) => key === "toJSON" ? undefined : key + "!"})"#,
        "const c = {x: 1}; [c, c, {c}]",
        r#"const t = n => ({toJSON(key) { trace.push(n + ":" + typeof key + ":" + key); return n }});
            ({a: t(1), b: [t(2), t(3)], 7: {d: t(4)}})"#,
        "({toJSON(key) { trace.push(typeof key + key.length); return 1 }})",
        r#"const v = n => ({get x() { trace.push("get x" + n); return 1 },
                toJSON(key) { trace.push("toJSON " + key); return {v: this.x} }});
            ({get a() { trace.push("get a"); return v(1) }, get u() { trace.push("get u") },
              get b() { trace.push("get b"); return [v(2)] }})"#,
        "({a: {get toJSON() { trace.push('asked'); return () => 1 }}})",
        "({toJSON: 1, a: {toJSON: null}})",
        "Number.prototype.toJSON = String.prototype.toJSON = () => 'no'; [1, 'a']",
        "Array.prototype.toJSON = function () { return this.length }; [[1, 2]]",
        "[new Date(0), {d: new Date(Date.UTC(2000, 1, 29, 1, 2, 3, 4))}, new Date(NaN)]",
        r#"["\ud800", "\udc00x", "\ud83d\ude00", "a\ud800", "\ud800\ud800\udc00",
            "x".repeat(255) + "\ud83d\ude00", "x".repeat(255) + "\ud800" + "y"]"#,
        r#"[Array.from({length: 128}, (_, i) => String.fromCharCode(i)).join(""), "\u2028\u2029é漢"]"#,
        r#"({"\"\\\n\u0001\ud800": 1, "": 2, " ": 3, "é": 4})"#,
        r#"[JSON.parse('{"__proto__": 1, "a": 2}'), {["__proto__"]: {x: 1}},
            {__proto__: {inherited: 1}, own: 2},
            Object.assign(Object.create(null), {a: 1, b: undefined})]"#,
        r#"({b: 1, 10: 2, 2: 3, a: 4, "01": 5, "4294967295": 6, "-1": 7, 4294967294: 8})"#,
        r#"class P { x = 1; #y = 2; m() {} get g() { return 1 } }
            [new P(), new Map([[1, 2]]), new Set([1]), new WeakMap(), new Uint8Array([1, 2]),
             new Float64Array([0.5]), new ArrayBuffer(2), new DataView(new ArrayBuffer(1)), /a/g,
             new Error("m"), new TypeError("n"), (function () { return arguments })(1, 2),
             (function* () {})(), new WeakRef({})]"#,
        r#"({__proto__: null, rawJSON: "1"})"#,
        "({get a() { this.c = 3; return 1 }, b: 2})",
        "const a = [0]; Object.defineProperty(a, 0, {get() { a.push(1); return 5 }}); a",
        r#"let v = {id: 1, tags: ["a", "b"], meta: {at: new Date(0), none: null}};
            for (let i = 0; i < 100; i++)
                v = {level: i, ok: i % 2 == 0, skip: undefined, children: [v]};
            v"#,
        "let v = []; for (let i = 0; i < 512; i++) v = [v]; v",
        "let v = {[Symbol()]: 1}; for (let i = 0; i < 512; i++) v = {v}; v",
    ];

    /// The Host writes other text than `JSON.stringify`, on purpose.
    const OTHERWISE: &[(&str, &str)] = &[
        // Objects are written by their own properties instead of what they wrap.
        (
            "[new Number(3), {n: new Number(-0)}, new Boolean(false),
              Object.assign(new Number(1), {valueOf() { return 7 }})]",
            r#"[{},{"n":{}},{},{}]"#,
        ),
        (
            r#"[new String("ab"), Object.assign(new String("a"), {toString() { return "z" }})]"#,
            r#"[{"0":"a","1":"b"},{"0":"a"}]"#,
        ),
        (
            r#"({a: {toJSON: () => new Number(3)}, b: {toJSON: () => new String("s")},
              c: {toJSON: () => new Boolean(false)}})"#,
            r#"{"a":{},"b":{"0":"s"},"c":{}}"#,
        ),
        (
            "[new Proxy([1, [2]], {}), new Proxy(new Proxy([1], {}), {})]",
            r#"[{"0":1,"1":[2]},{"0":1}]"#,
        ),
        (
            r#"new Proxy([1, 2], {get: (t, k) => k === "length" ? 1 : t[k]})"#,
            r#"{"0":1,"1":2}"#,
        ),
        (
            r#"({a: JSON.rawJSON("1.0e3")})"#,
            r#"{"a":{"rawJSON":"1.0e3"}}"#,
        ),
        (r#"JSON.rawJSON("true")"#, r#"{"rawJSON":"true"}"#),
        // Whether a property is enumerable is asked when it is reached, not before the first.
        (
            r#"({get a() { Object.defineProperty(this, "b", {enumerable: false}); return 1 }, b: 2})"#,
            r#"{"a":1}"#,
        ),
        (
            r#"Object.prototype.b = "inherited"; ({get a() { delete this.b; return 1 }, b: 2})"#,
            r#"{"a":1}"#,
        ),
        (
            r#"Object.defineProperty(
              {get a() { Object.defineProperty(this, "h", {enumerable: true}); return 1 }},
              "h", {value: 2, configurable: true})"#,
            r#"{"a":1,"h":2}"#,
        ),
    ];

    /// The Host refuses these as `InvalidJson`.
    const INVALID: &[&str] = &[
        // A request must have an answer, and a forgotten `await` must not be answered with `{}`.
        "undefined",
        "(() => 1)",
        "Symbol()",
        "({toJSON() {}})",
        "Object.assign(() => 1, {toJSON() { return 5 }})",
        "Promise.resolve(1)",
        "({a: Promise.resolve(1)})",
        "({a: {toJSON: () => Promise.resolve(1)}})",
        // Numbers that are not finite.
        "({a: NaN})",
        "[NaN]",
        "[Infinity]",
        "({a: -Infinity})",
        // What an array cannot hold, and what it may not have besides its elements.
        "[1, undefined, 2]",
        "[() => 1]",
        "({a: [Symbol()]})",
        "[1, , 2]",
        r#"Array.prototype[0] = "inherited"; [, 1]"#,
        "Object.assign([1], {x: 2})",
        "Object.assign([1], {[Symbol()]: 2})",
        "[Object.assign(() => 1, {toJSON() { return 5 }})]",
        "const a = [0, 1]; Object.defineProperty(a, 0, {get() { a.length = 1; return 5 }}); a",
        // The same behind a proxy.
        "({body: new Proxy([undefined], {})})",
        "new Proxy([() => 1], {})",
        "new Proxy([Object.assign(() => 1, {toJSON() { return 5 }})], {})",
        "new Proxy([{toJSON() {}}], {})",
        "new Proxy(new Proxy([Symbol()], {}), {})",
        "new Proxy(Object.assign([1], {[Symbol()]: 2}), {})",
        // A BigInt is refused before `toJSON` could make something of it.
        "({a: 1n})",
        "Object(1n)",
        "BigInt.prototype.toJSON = function () { return this.toString() }; ({a: 10n})",
        "BigInt.prototype.toJSON = function () { return 'b' }; [Object(5n)]",
        r#"Object.defineProperty(BigInt.prototype, "toJSON",
            {get() { "use strict"; const seen = typeof this; return () => seen }}); [1n]"#,
        r#"Object(Symbol("s"))"#,
        // Deeper than the Host's limit, which holds for what is left out too.
        "let v = []; for (let i = 0; i < 513; i++) v = [v]; v",
        "let v = {u: undefined}; for (let i = 0; i < 512; i++) v = {v}; v",
        // Cycles.
        "const o = {}; o.self = o; o",
        "const a = []; a.push({a}); a",
        "const o = {b: {toJSON: () => o}}; o",
    ];

    /// The Host answers `JsException`: the task's code threw, or a proxy was revoked.
    const THROWN: &[&str] = &[
        "const r = Proxy.revocable([], {}); r.revoke(); [r.proxy]",
        "({get a() { throw new Error() }})",
        "[{toJSON() { throw 1 }}]",
        "({get a() { throw 1 }, b: undefined})",
    ];

    /// What one side made of a value.
    #[derive(Debug, Clone, PartialEq)]
    enum Made {
        Text(String),
        /// `JSON.stringify` returned undefined.
        Nothing,
        /// `JSON.stringify` threw.
        Threw,
        /// The Host refused the value with this error.
        Refused(String),
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Side {
        Stringify,
        Host,
    }

    fn eval<'s>(scope: &mut v8::PinScope<'s, '_>, source: &str) -> v8::Local<'s, v8::Value> {
        let code = v8::String::new(scope, source).expect("source string");
        v8::Script::compile(scope, code, None)
            .and_then(|script| script.run(scope))
            .unwrap_or_else(|| panic!("the script fails: {source}"))
    }

    fn intrinsic<'s>(scope: &mut v8::PinScope<'s, '_>, name: &str) -> v8::Local<'s, v8::Function> {
        v8::Local::<v8::Function>::try_from(eval(scope, name)).expect("a function")
    }

    /// Runs `source` in a new context and serializes its value by one side; also returns what
    /// the script recorded in `trace`.
    fn run(
        isolate: &mut v8::Isolate,
        source: &str,
        side: Side,
        budget: Duration,
    ) -> (Made, String) {
        v8::scope!(let scope, isolate);
        let context = v8::Context::new(scope, Default::default());
        let scope = &mut v8::ContextScope::new(scope, context);
        let own_keys = intrinsic(scope, "Reflect.ownKeys");
        let stringify = intrinsic(scope, "JSON.stringify");
        eval(scope, "var trace = [];");
        let value = eval(scope, source);
        v8::tc_scope!(let scope, scope);
        let made = match side {
            Side::Host => match serialize_output(scope, value, own_keys, Instant::now() + budget) {
                Ok(bytes) => Made::Text(String::from_utf8(bytes).expect("UTF-8 output")),
                Err(unsent) => Made::Refused(format!("{:?}", unsent.into_error())),
            },
            Side::Stringify => {
                let receiver = v8::undefined(scope).into();
                match stringify.call(scope, receiver, &[value]) {
                    Some(text) if text.is_undefined() => Made::Nothing,
                    Some(text) => Made::Text(text.to_rust_string_lossy(scope)),
                    None => Made::Threw,
                }
            }
        };
        scope.reset();
        let trace = eval(scope, "trace.join()").to_rust_string_lossy(scope);
        (made, trace)
    }

    #[test]
    fn output_is_json_stringify_s_except_where_listed() {
        let failures = on_v8_thread(|| {
            let isolate = &mut v8::Isolate::new(Default::default());
            let text = |text: &str| Some(Made::Text(text.to_owned()));
            let refused = |error: &str| Some(Made::Refused(error.to_owned()));
            let cases = AS_STRINGIFY
                .iter()
                .map(|&source| (source, None))
                .chain(OTHERWISE.iter().map(|&(source, made)| (source, text(made))))
                .chain(
                    INVALID
                        .iter()
                        .map(|&source| (source, refused("InvalidJson"))),
                )
                .chain(
                    THROWN
                        .iter()
                        .map(|&source| (source, refused("JsException"))),
                );
            let mut failures = Vec::new();
            for (source, listed) in cases {
                let native = run(isolate, source, Side::Stringify, FAR);
                let host = run(isolate, source, Side::Host, FAR);
                let same_text = matches!(native.0, Made::Text(_)) && native == host;
                let ok = match &listed {
                    None => same_text,
                    Some(made) => !same_text && host.0 == *made,
                };
                if !ok {
                    failures.push(format!(
                        "{source}: JSON.stringify {native:?}, Host {host:?}"
                    ));
                }
            }
            failures
        });
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// One Invoke of `source`'s `handle` as the Host runs it, watchdog and all; also the number
    /// of console records the task wrote, if the call ended it.
    fn invoke(source: String) -> (Result<Vec<u8>, EngineError>, Option<u64>) {
        on_v8_thread(move || {
            let mut task = Task::initialize(source);
            let result = task.call(Duration::from_millis(500));
            let acks = task
                .worker
                .take_destroy_acks()
                .expect("the worker's thread");
            (result, acks.first().map(|ack| ack.log_seq))
        })
    }

    #[test]
    fn a_call_ends_at_its_deadline_in_what_the_output_leaves_out() {
        // The watchdog stops the loop, so the record after it is never written. Without the
        // watchdog the loop ends by itself and writes it.
        const SPIN: &str = "const spin = () => { console.log('in'); const end = Date.now() + 10000;
            while (Date.now() < end); console.log('out') };";
        for value in [
            "{a: 1, get b() { spin() }}",
            "{a: 1, b: {toJSON() { spin() }}}",
        ] {
            let source = format!("{SPIN} export function handle() {{ return {value} }}");
            let (result, records) = invoke(source);
            assert!(
                matches!(result, Err(EngineError::DeadlineExceeded)),
                "{value}: {result:?}"
            );
            assert_eq!(records, Some(1), "{value}");
        }
        // 100 million properties to leave out and none of the task's code to interrupt.
        let (result, _) = invoke(
            "const o = {}; for (let i = 0; i < 10000; i++) o['k' + i] = undefined;
             export function handle() { return new Array(10000).fill(o) }"
                .to_owned(),
        );
        assert!(
            matches!(result, Err(EngineError::DeadlineExceeded)),
            "{result:?}"
        );
    }

    /// The watchdog aside, the serializer looks at the deadline after the task's code has run,
    /// before it runs any more of it.
    #[test]
    fn past_the_deadline_the_serializer_runs_no_more_of_the_task() {
        const BUSY: &str =
            "var busy = () => { const end = Date.now() + 700; while (Date.now() < end); };";
        // Each value, and what of it ran.
        let cases = [
            (
                "({get a() { trace.push('a'); busy() }, get b() { trace.push('b') }})",
                "a",
            ),
            (
                "({a: {toJSON() { trace.push('a'); busy() }}, get b() { trace.push('b') }})",
                "a",
            ),
            (
                "new Proxy({a: 1}, {get(t, k) { if (k !== 'toJSON') trace.push('get'); return t[k] },
                getOwnPropertyDescriptor(t, k) { trace.push('descriptor'); busy();
                    return Reflect.getOwnPropertyDescriptor(t, k) }})",
                "descriptor",
            ),
            (
                "({get toJSON() { trace.push('asked'); busy(); return () => trace.push('called') }})",
                "asked",
            ),
        ];
        on_v8_thread(move || {
            let isolate = &mut v8::Isolate::new(Default::default());
            let late = Made::Refused("DeadlineExceeded".to_owned());
            for (value, ran) in cases {
                let source = format!("{BUSY} {value}");
                let (made, trace) = run(isolate, &source, Side::Host, Duration::from_millis(500));
                assert_eq!(made, late, "{value}");
                assert_eq!(trace, ran, "{value}");
            }
        });
    }

    /// Records that the heap reached its limit, and raises it, so that the test
    /// fails rather than the process.
    unsafe extern "C" fn limit_reached(data: *mut c_void, current: usize, _: usize) -> usize {
        // SAFETY: `data` is the test's `AtomicBool`, which outlives the isolate.
        unsafe { &*data.cast::<AtomicBool>() }.store(true, Ordering::Relaxed);
        current.saturating_add(1 << 30)
    }

    /// What one property or element made is garbage once it is written or left
    /// out, not held until the end of the call: 200 values of 1 MiB each pass
    /// through the 64 MiB heap of a Pod.
    #[test]
    fn what_each_property_or_element_makes_is_not_held() {
        for (container, to_json) in [("{}", "undefined"), ("[]", "1")] {
            let source = format!(
                "const o = {container}; for (let i = 0; i < 200; i++)
                     Object.defineProperty(o, i, {{enumerable: true, get: () =>
                         ({{data: new Array(131072).fill(0.5), toJSON: () => {to_json}}})}});
                 o"
            );
            let (made, reached) = on_v8_thread(move || {
                let reached = AtomicBool::new(false);
                let params = v8::CreateParams::default().heap_limits(0, 64 << 20);
                let isolate = &mut v8::Isolate::new(params);
                isolate.add_near_heap_limit_callback(
                    limit_reached,
                    std::ptr::from_ref(&reached).cast_mut().cast(),
                );
                let made = run(isolate, &source, Side::Host, FAR).0;
                (made, reached.load(Ordering::Relaxed))
            });
            assert!(matches!(made, Made::Text(_)), "{container}: {made:?}");
            assert!(!reached, "{container}: the heap reached its limit");
        }
    }

    /// The length of the output, or the error.
    fn output_length(source: String) -> Result<usize, String> {
        on_v8_thread(move || {
            let isolate = &mut v8::Isolate::new(Default::default());
            match run(isolate, &source, Side::Host, FAR).0 {
                Made::Text(text) => Ok(text.len()),
                Made::Refused(error) => Err(error),
                made => unreachable!("{made:?}"),
            }
        })
    }

    #[test]
    fn output_is_bounded_by_the_json_limit() {
        let max = wire::MAX_JSON_BYTES;
        for length in [512 << 10, max, max + 1] {
            let expected = if length <= max {
                Ok(length)
            } else {
                Err("TooLarge".to_owned())
            };
            // What is left out takes no room.
            for source in [
                format!("'x'.repeat({})", length - 2),
                format!("({{u: undefined, a: 'x'.repeat({})}})", length - 8),
            ] {
                assert_eq!(output_length(source.clone()), expected, "{source}");
            }
        }
    }

    #[test]
    fn a_long_sparse_array_is_refused() {
        let max = wire::MAX_JSON_BYTES;
        for (length, error) in [(max, "InvalidJson"), (max + 1, "TooLarge")] {
            let source = format!("new Array({length})");
            assert_eq!(output_length(source), Err(error.to_owned()), "{length}");
        }
    }
}
