//! A request body that is not UTF-8. A JSON string cannot carry its bytes, so in the input the
//! Host or the Manager writes, `body` is then empty and `bodyBase64` holds them. Where the input
//! would be too large with that, it has no `body` but `lost`, its text with each byte that is not
//! UTF-8 as U+FFFD.

/// Appends `bytes` in standard Base64 with padding, as Go writes a `[]byte`.
pub(crate) fn put_base64(out: &mut String, bytes: &[u8]) {
    for group in base64_groups(bytes) {
        out.extend(group.map(char::from));
    }
}

pub(crate) fn base64_groups(bytes: &[u8]) -> impl Iterator<Item = [u8; 4]> + '_ {
    // RFC 4648: encode up to three octets into four padded digits.
    const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    bytes.chunks(3).map(|chunk| {
        let mut group = [0; 4];
        group[1..=chunk.len()].copy_from_slice(chunk);
        let bits = u32::from_be_bytes(group);
        std::array::from_fn(|at| {
            if at <= chunk.len() {
                DIGITS[(bits >> (18 - 6 * at)) as usize & 63]
            } else {
                b'='
            }
        })
    })
}

/// The bytes of what `put_base64`, or Go, wrote.
pub(crate) fn from_base64(text: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(text.len() / 4 * 3);
    let (mut bits, mut held) = (0u32, 0);
    for digit in text.bytes() {
        let value = match digit {
            b'A'..=b'Z' => digit - b'A',
            b'a'..=b'z' => digit - b'a' + 26,
            b'0'..=b'9' => digit - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            // Padding: nothing follows.
            _ => break,
        };
        bits = bits << 6 | u32::from(value);
        held += 6;
        if held >= 8 {
            held -= 8;
            bytes.push((bits >> held) as u8);
        }
    }
    bytes
}

/// Makes of `input` what `handle` is given: `body` a string, each byte that is not UTF-8 as
/// U+FFFD, and neither `bodyBase64` nor `lost`. The properties of `input` are its own, as
/// `JSON.parse` made them, so none of the module's code runs here. None: V8 did not do it.
pub(crate) fn for_handle<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    input: v8::Local<'s, v8::Value>,
) -> Option<()> {
    let Ok(input) = v8::Local::<v8::Object>::try_from(input) else {
        return Some(());
    };
    let base64 = v8::String::new(scope, "bodyBase64")?;
    let lost = v8::String::new(scope, "lost")?;
    let (from, text) = if input.has_own_property(scope, base64.into())? {
        let bytes = input.get(scope, base64.into())?;
        let bytes = from_base64(&bytes.to_rust_string_lossy(scope));
        let mut text = String::with_capacity(bytes.len());
        for chunk in bytes.utf8_chunks() {
            text.push_str(chunk.valid());
            // One for each byte, as in the headers and the URL.
            text.extend(chunk.invalid().iter().map(|_| char::REPLACEMENT_CHARACTER));
        }
        (base64, v8::String::new(scope, &text)?.into())
    } else if input.has_own_property(scope, lost.into())? {
        // Already the string `handle` is to have.
        (lost, input.get(scope, lost.into())?)
    } else {
        return Some(());
    };
    // Taken out first, so that a `body` made anew stands where `lost` did: last.
    input.delete(scope, from.into())?;
    let name = v8::String::new(scope, "body")?;
    input.create_data_property(scope, name.into(), text)?;
    Some(())
}
