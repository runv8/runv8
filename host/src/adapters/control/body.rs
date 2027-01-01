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
