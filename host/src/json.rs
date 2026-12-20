use std::time::Instant;

use crate::{EngineError, wire};

const MAX_DEPTH: usize = 512;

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
) -> Result<Vec<u8>, EngineError> {
    let mut writer = Writer {
        bytes: Vec::with_capacity(wire::MAX_JSON_BYTES.min(4096)),
        deadline,
    };
    let mut ancestors = Vec::new();
    let root_key: v8::Local<'s, v8::Value> = v8::String::empty(scope).into();
    write_value(
        scope,
        value,
        root_key,
        reflect_own_keys,
        &mut writer,
        &mut ancestors,
        0,
    )?;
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

fn visit_key_indices(
    length: u32,
    mut check: impl FnMut() -> Result<(), EngineError>,
    mut visit: impl FnMut(u32) -> Result<(), EngineError>,
) -> Result<(), EngineError> {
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

fn write_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    key: v8::Local<'s, v8::Value>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    writer: &mut Writer,
    ancestors: &mut Vec<v8::Local<'s, v8::Object>>,
    depth: usize,
) -> Result<(), EngineError> {
    check_deadline(writer.deadline)?;
    if depth > MAX_DEPTH {
        return Err(EngineError::InvalidJson);
    }
    if value.is_undefined() || value.is_function() || value.is_symbol() || value.is_big_int() {
        return Err(EngineError::InvalidJson);
    }
    if value.is_null() {
        return writer.append(b"null");
    }
    if value.is_boolean() {
        return if value.is_true() {
            writer.append(b"true")
        } else {
            writer.append(b"false")
        };
    }
    if value.is_number() {
        let number = value.number_value(scope).ok_or(EngineError::InvalidJson)?;
        if !number.is_finite() {
            return Err(EngineError::InvalidJson);
        }
        let text = value.to_string(scope).ok_or(EngineError::JsException)?;
        let text = bounded_string(scope, text, writer.deadline)?;
        return writer.append(text.as_bytes());
    }
    if value.is_string() {
        let string =
            v8::Local::<v8::String>::try_from(value).map_err(|_| EngineError::InvalidJson)?;
        return writer.string(scope, string);
    }
    if value.is_promise() {
        return Err(EngineError::InvalidJson);
    }

    let object = value.to_object(scope).ok_or(EngineError::JsException)?;
    if object.is_big_int_object() || object.is_symbol_object() {
        return Err(EngineError::InvalidJson);
    }

    let to_json_key = v8::String::new(scope, "toJSON").ok_or(EngineError::JsException)?;
    let to_json = object
        .get(scope, to_json_key.into())
        .ok_or(EngineError::JsException)?;
    let value = if to_json.is_function() {
        let function =
            v8::Local::<v8::Function>::try_from(to_json).map_err(|_| EngineError::JsException)?;
        function
            .call(scope, value, &[key])
            .ok_or(EngineError::JsException)?
    } else {
        value
    };

    if value.is_undefined() || value.is_function() || value.is_symbol() || value.is_big_int() {
        return Err(EngineError::InvalidJson);
    }
    if value.is_null() {
        return writer.append(b"null");
    }
    if value.is_boolean() {
        return if value.is_true() {
            writer.append(b"true")
        } else {
            writer.append(b"false")
        };
    }
    if value.is_number() {
        let number = value.number_value(scope).ok_or(EngineError::InvalidJson)?;
        if !number.is_finite() {
            return Err(EngineError::InvalidJson);
        }
        let text = value.to_string(scope).ok_or(EngineError::JsException)?;
        let text = bounded_string(scope, text, writer.deadline)?;
        return writer.append(text.as_bytes());
    }
    if value.is_string() {
        let string =
            v8::Local::<v8::String>::try_from(value).map_err(|_| EngineError::InvalidJson)?;
        return writer.string(scope, string);
    }
    if value.is_promise() {
        return Err(EngineError::InvalidJson);
    }
    let object = value.to_object(scope).ok_or(EngineError::JsException)?;
    if object.is_big_int_object() || object.is_symbol_object() {
        return Err(EngineError::InvalidJson);
    }
    if ancestors
        .iter()
        .any(|ancestor| ancestor.strict_equals(object.into()))
    {
        return Err(EngineError::InvalidJson);
    }
    ancestors.push(object);
    let result = if value.is_array() {
        write_array(
            scope,
            value,
            object,
            reflect_own_keys,
            writer,
            ancestors,
            depth,
        )
    } else {
        write_object(
            scope,
            value,
            object,
            reflect_own_keys,
            writer,
            ancestors,
            depth,
        )
    };
    ancestors.pop();
    result
}

fn write_array<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    object: v8::Local<'s, v8::Object>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    writer: &mut Writer,
    ancestors: &mut Vec<v8::Local<'s, v8::Object>>,
    depth: usize,
) -> Result<(), EngineError> {
    let array = v8::Local::<v8::Array>::try_from(value).map_err(|_| EngineError::InvalidJson)?;
    if array.length() as usize > wire::MAX_JSON_BYTES {
        return Err(EngineError::TooLarge);
    }
    let deadline = writer.deadline;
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
                return Err(EngineError::InvalidJson);
            }
            Ok(())
        },
    )?;
    writer.append(b"[")?;
    for index in 0..array.length() {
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
            return Err(EngineError::InvalidJson);
        }
        let item = object
            .get_index(scope, index)
            .ok_or(EngineError::JsException)?;
        let key = v8::String::new(scope, &index.to_string())
            .ok_or(EngineError::JsException)?
            .into();
        write_value(
            scope,
            item,
            key,
            reflect_own_keys,
            writer,
            ancestors,
            depth + 1,
        )?;
    }
    writer.append(b"]")
}

fn write_object<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    object: v8::Local<'s, v8::Object>,
    reflect_own_keys: v8::Local<'s, v8::Function>,
    writer: &mut Writer,
    ancestors: &mut Vec<v8::Local<'s, v8::Object>>,
    depth: usize,
) -> Result<(), EngineError> {
    let deadline = writer.deadline;
    let keys = own_keys(scope, reflect_own_keys, value, deadline)?;
    let mut emitted = 0usize;
    writer.append(b"{")?;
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
            if emitted > 0 {
                writer.append(b",")?;
            }
            emitted += 1;
            writer.string(scope, key)?;
            writer.append(b":")?;
            let child_key: v8::Local<v8::Value> = key.into();
            let child = object
                .get(scope, child_key)
                .ok_or(EngineError::JsException)?;
            write_value(
                scope,
                child,
                child_key,
                reflect_own_keys,
                writer,
                ancestors,
                depth + 1,
            )
        },
    )?;
    writer.append(b"}")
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
