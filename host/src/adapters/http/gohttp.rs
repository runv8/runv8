//! What the Manager's Front does to a request and a response, done the same way here: the input
//! `handle` is given, and what is written for what it returns. The Front is `net/http`, so parts
//! of this follow the Go standard library (the request URI, the header rules, the content type
//! sniffing and the status texts, from `src/net/url/url.go` and `src/net/http/{server,transfer,
//! sniff,status}.go`):
//!
//! Copyright 2009 The Go Authors. All rights reserved.
//! Use of this source code is governed by a BSD-style license that can be found in the Go
//! distribution's LICENSE file.
//!
//! Changed from the original: written in Rust, and only the parts a request of the Front meets.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;

use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;

use super::front::{MAX_HEAD, MAX_HEADERS};
use crate::adapters::control::body::put_base64;
use crate::driver::net::is_token;

// ---- the input ----

/// Writes a string as Go's `encoding/json` does: `<`, `>`, `&`, U+2028 and U+2029 escaped, and a
/// byte that is not UTF-8 as U+FFFD, so that the input is the same, its length included.
fn put_string(out: &mut String, bytes: &[u8]) {
    out.push('"');
    for chunk in bytes.utf8_chunks() {
        let valid = chunk.valid();
        let mut copied = 0;
        for (at, c) in valid.char_indices() {
            let escaped: &str = match c {
                '"' => "\\\"",
                '\\' => "\\\\",
                '\u{8}' => "\\b",
                '\u{c}' => "\\f",
                '\n' => "\\n",
                '\r' => "\\r",
                '\t' => "\\t",
                '<' => "\\u003c",
                '>' => "\\u003e",
                '&' => "\\u0026",
                '\u{2028}' => "\\u2028",
                '\u{2029}' => "\\u2029",
                '\0'..='\u{1f}' => "",
                _ => continue,
            };
            out.push_str(&valid[copied..at]);
            if escaped.is_empty() {
                out.push_str(&format!("\\u{:04x}", u32::from(c)));
            } else {
                out.push_str(escaped);
            }
            copied = at + c.len_utf8();
        }
        out.push_str(&valid[copied..]);
        // The character itself, not its escape, as Go writes it: 3 bytes each.
        for _ in chunk.invalid() {
            out.push('\u{fffd}');
        }
    }
    out.push('"');
}

pub(super) struct Input<'a> {
    pub(super) method: &'a str,
    pub(super) url: &'a [u8],
    /// Names in lower case, each with its values in the order they came.
    pub(super) headers: &'a BTreeMap<&'a str, Vec<&'a [u8]>>,
    pub(super) body: &'a [u8],
}

/// The input of one request. `values` says whether headers that came more than once are also
/// listed value by value. A body that is not UTF-8 cannot be a string without loss: it goes as
/// Base64, or where `lost` says so as text all the same, under the name "lost", which is as long
/// as "body".
pub(super) fn input_json(input: &Input<'_>, values: bool, lost: bool) -> String {
    let text = std::str::from_utf8(input.body).is_ok();
    let base64 = !text && !lost;
    let mut out = String::with_capacity(256 + if base64 { 0 } else { input.body.len() });
    out.push_str("{\"method\":");
    put_string(&mut out, input.method.as_bytes());
    out.push_str(",\"url\":");
    put_string(&mut out, input.url);
    out.push_str(",\"headers\":{");
    for (index, (name, list)) in input.headers.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        put_string(&mut out, name.as_bytes());
        out.push(':');
        let separator: &[u8] = if *name == "cookie" { b"; " } else { b", " };
        if let [one] = list.as_slice() {
            put_string(&mut out, one);
        } else {
            put_string(&mut out, &list.join(separator));
        }
    }
    out.push('}');
    if values && input.headers.values().any(|list| list.len() > 1) {
        out.push_str(",\"headerValues\":{");
        let repeated = input.headers.iter().filter(|(_, list)| list.len() > 1);
        for (index, (name, list)) in repeated.enumerate() {
            if index > 0 {
                out.push(',');
            }
            put_string(&mut out, name.as_bytes());
            out.push_str(":[");
            for (index, value) in list.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                put_string(&mut out, value);
            }
            out.push(']');
        }
        out.push('}');
    }
    if !base64 {
        out.push_str(if text { ",\"body\":" } else { ",\"lost\":" });
        put_string(&mut out, input.body);
    } else {
        out.push_str(",\"body\":\"\",\"bodyBase64\":\"");
        // Its length is known, and the call's room is taken for what the text holds.
        out.reserve_exact(input.body.len().div_ceil(3) * 4 + 2);
        put_base64(&mut out, input.body);
        out.push('"');
    }
    out.push('}');
    out
}

/// The path of `URL.RequestURI()`: as it came when it is a valid encoding, else decoded and
/// encoded again. None: `net/http` answers 400.
pub(super) fn request_path(path: &str) -> Option<String> {
    let bytes = path.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut valid = true;
    let mut at = 0;
    while at < bytes.len() {
        let byte = bytes[at];
        if byte == b'%' {
            let digit = |b: Option<&u8>| b.and_then(|b| char::from(*b).to_digit(16));
            let high = digit(bytes.get(at + 1))?;
            let low = digit(bytes.get(at + 2))?;
            decoded.push((high * 16 + low) as u8);
            at += 3;
            continue;
        }
        if byte < 0x20 || byte == 0x7f {
            return None;
        }
        valid &= byte.is_ascii_alphanumeric() || b"-_.~!$&'()*+,;=:@[]/".contains(&byte);
        decoded.push(byte);
        at += 1;
    }
    if valid {
        return Some(path.to_owned());
    }
    if decoded == b"*" {
        return Some("*".to_owned());
    }
    let mut out = String::with_capacity(decoded.len());
    for byte in decoded {
        if byte.is_ascii_alphanumeric() || b"-_.~$&+,/:;=@".contains(&byte) {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    Some(out)
}

// ---- the output ----

/// What `handle` returned, read as the Front's `json.Unmarshal` reads it: field names whatever
/// their case, a later field over an earlier one.
#[derive(Default)]
struct Output {
    status: i64,
    headers: Option<BTreeMap<String, Box<RawValue>>>,
    body: Option<Box<RawValue>>,
}

/// A JSON string as Go reads it: a surrogate without its pair is U+FFFD.
struct GoString(String);

impl<'de> Deserialize<'de> for GoString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Bytes;
        impl Visitor<'_> for Bytes {
            type Value = GoString;
            fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
                out.write_str("a string")
            }
            fn visit_bytes<E>(self, bytes: &[u8]) -> Result<GoString, E> {
                Ok(GoString(replace_surrogates(bytes)))
            }
            fn visit_str<E>(self, text: &str) -> Result<GoString, E> {
                Ok(GoString(text.to_owned()))
            }
        }
        // Takes strings with lone surrogates, which `deserialize_str` refuses.
        deserializer.deserialize_bytes(Bytes)
    }
}

fn replace_surrogates(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        out.push_str(chunk.valid());
        // A surrogate is ED A0..BF xx: three invalid chunks of one byte, one character in Go.
        if matches!(chunk.invalid(), [0xed]) {
            out.push('\u{fffd}');
        }
    }
    out
}

/// The text of a JSON value that is a string; None for any other value.
fn string_of(raw: &RawValue) -> Option<String> {
    if !raw.get().starts_with('"') {
        return None;
    }
    serde_json::from_str::<GoString>(raw.get())
        .ok()
        .map(|text| text.0)
}

struct Fields(Vec<(String, Box<RawValue>)>);

impl<'de> Deserialize<'de> for Fields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Object;
        impl<'de> Visitor<'de> for Object {
            type Value = Fields;
            fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
                out.write_str("an object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Fields, A::Error> {
                let mut fields = Vec::new();
                while let Some(name) = map.next_key::<GoString>()? {
                    fields.push((name.0, map.next_value()?));
                }
                Ok(Fields(fields))
            }
        }
        deserializer.deserialize_map(Object)
    }
}

/// Whether Go takes `name` for the field `field`, given in lower case.
fn is_field(name: &str, field: &str) -> bool {
    name.chars()
        .map(|c| match c {
            // The two other characters that fold to ASCII letters.
            '\u{17f}' => 's',
            '\u{212a}' => 'k',
            c => c.to_ascii_lowercase(),
        })
        .eq(field.chars())
}

fn read_output(json: &str) -> Option<Output> {
    let mut output = Output::default();
    if json.trim_ascii() == "null" {
        return Some(output);
    }
    for (name, value) in serde_json::from_str::<Fields>(json).ok()?.0 {
        if is_field(&name, "status") {
            if value.get() != "null" {
                output.status = value.get().parse().ok()?;
            }
        } else if is_field(&name, "headers") {
            if value.get() == "null" {
                output.headers = None;
            } else {
                let headers = output.headers.get_or_insert_default();
                headers.extend(serde_json::from_str::<Fields>(value.get()).ok()?.0);
            }
        } else if is_field(&name, "body") {
            output.body = Some(value);
        }
    }
    Some(output)
}

/// A response as the Front hands it to `net/http`: headers in their canonical spelling, sorted.
pub(super) struct Returned {
    pub(super) status: u16,
    pub(super) headers: BTreeMap<String, Vec<String>>,
    pub(super) body: Vec<u8>,
}

/// `Foo-Bar` of `foo-bar`, for a name that is a token.
fn canonical(name: &str) -> String {
    let mut upper = true;
    name.chars()
        .map(|c| {
            let out = if upper {
                c.to_ascii_uppercase()
            } else {
                c.to_ascii_lowercase()
            };
            upper = c == '-';
            out
        })
        .collect()
}

/// Interprets output as an HTTP response. An internal Worker byte body moves to the
/// response as it is. Err: the text of the 502 answered.
pub(super) fn returned(json: &str, bytes: Option<Vec<u8>>) -> Result<Returned, &'static str> {
    const SHAPE: &str = "runv8: handle must return {status, headers, body}";
    const HEADERS: &str = "runv8: handle returned invalid headers";
    const TOO_LARGE: &str = "runv8: handle returned too many or too large headers";
    let output = read_output(json).ok_or(SHAPE)?;
    let status = match output.status {
        0 => 200,
        status @ 200..=599 => status as u16,
        _ => return Err("runv8: handle returned an invalid status"),
    };
    let mut headers = BTreeMap::<String, Vec<String>>::new();
    // As sent, each value is a line of its own with its name: `name: value\r\n`.
    let (mut lines, mut size) = (0, 0);
    for (name, value) in output.headers.iter().flatten() {
        if name.is_empty() || !name.bytes().all(is_token) || value.get() == "null" {
            return Err(HEADERS);
        }
        let list;
        let items = if value.get().starts_with('"') {
            std::slice::from_ref(value)
        } else {
            list = serde_json::from_str::<Vec<Box<RawValue>>>(value.get()).map_err(|_| HEADERS)?;
            &list
        };
        for item in items {
            let value = string_of(item).ok_or(HEADERS)?;
            if value.bytes().any(|b| b == 0x7f || (b < 0x20 && b != b'\t')) {
                return Err(HEADERS);
            }
            lines += 1;
            size += name.len() + value.len() + 4;
            if lines > MAX_HEADERS || size > MAX_HEAD {
                return Err(TOO_LARGE);
            }
            headers.entry(canonical(name)).or_default().push(value);
        }
    }
    if headers
        .get("Content-Type")
        .is_some_and(|list| list.len() > 1)
    {
        return Err(HEADERS);
    }
    let body = match (bytes, output.body.as_deref()) {
        (Some(body), None) => body,
        (Some(_), Some(_)) => return Err(SHAPE),
        (None, None) => Vec::new(),
        (None, Some(raw)) if raw.get() == "null" => Vec::new(),
        (None, Some(raw)) => match string_of(raw) {
            Some(text) => text.into_bytes(),
            None => {
                headers
                    .entry("Content-Type".to_owned())
                    .or_insert_with(|| vec!["application/json".to_owned()]);
                raw.get().as_bytes().to_vec()
            }
        },
    };
    Ok(Returned {
        status,
        headers,
        body,
    })
}

// ---- what net/http adds ----

/// `http.DetectContentType`.
pub(super) fn content_type(data: &[u8]) -> &'static str {
    let data = &data[..data.len().min(512)];
    let white = |b: &u8| matches!(b, b'\t' | b'\n' | 0x0c | b'\r' | b' ');
    let first = data.iter().position(|b| !white(b)).unwrap_or(data.len());
    let text = &data[first..];
    const HTML: [&str; 17] = [
        "<!DOCTYPE HTML",
        "<HTML",
        "<HEAD",
        "<SCRIPT",
        "<IFRAME",
        "<H1",
        "<DIV",
        "<FONT",
        "<TABLE",
        "<A",
        "<STYLE",
        "<TITLE",
        "<B",
        "<BODY",
        "<BR",
        "<P",
        "<!--",
    ];
    for tag in HTML {
        if text.len() > tag.len()
            && text[..tag.len()].eq_ignore_ascii_case(tag.as_bytes())
            && matches!(text[tag.len()], b' ' | b'>')
        {
            return "text/html; charset=utf-8";
        }
    }
    if text.starts_with(b"<?xml") {
        return "text/xml; charset=utf-8";
    }
    const EXACT: [(&[u8], &str); 2] = [
        (b"%PDF-", "application/pdf"),
        (b"%!PS-Adobe-", "application/postscript"),
    ];
    for (start, kind) in EXACT {
        if data.starts_with(start) {
            return kind;
        }
    }
    if data.len() >= 4 && data.starts_with(b"\xfe\xff") {
        return "text/plain; charset=utf-16be";
    }
    if data.len() >= 4 && data.starts_with(b"\xff\xfe") {
        return "text/plain; charset=utf-16le";
    }
    if data.len() >= 4 && data.starts_with(b"\xef\xbb\xbf") {
        return "text/plain; charset=utf-8";
    }
    const IMAGES: [(&[u8], &str); 5] = [
        (b"\x00\x00\x01\x00", "image/x-icon"),
        (b"\x00\x00\x02\x00", "image/x-icon"),
        (b"BM", "image/bmp"),
        (b"GIF87a", "image/gif"),
        (b"GIF89a", "image/gif"),
    ];
    for (start, kind) in IMAGES {
        if data.starts_with(start) {
            return kind;
        }
    }
    // "XXXX" then four bytes of any value then the form.
    let container = |head: &[u8], form: &[u8]| {
        data.len() >= 8 + form.len() && data.starts_with(head) && data[8..].starts_with(form)
    };
    if container(b"RIFF", b"WEBPVP") {
        return "image/webp";
    }
    const MORE_IMAGES: [(&[u8], &str); 2] = [
        (b"\x89PNG\r\n\x1a\n", "image/png"),
        (b"\xff\xd8\xff", "image/jpeg"),
    ];
    for (start, kind) in MORE_IMAGES {
        if data.starts_with(start) {
            return kind;
        }
    }
    if container(b"FORM", b"AIFF") {
        return "audio/aiff";
    }
    const SOUNDS: [(&[u8], &str); 3] = [
        (b"ID3", "audio/mpeg"),
        (b"OggS\x00", "application/ogg"),
        (b"MThd\x00\x00\x00\x06", "audio/midi"),
    ];
    for (start, kind) in SOUNDS {
        if data.starts_with(start) {
            return kind;
        }
    }
    if container(b"RIFF", b"AVI ") {
        return "video/avi";
    }
    if container(b"RIFF", b"WAVE") {
        return "audio/wave";
    }
    if data.len() >= 12 {
        let size = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
        if size <= data.len()
            && size.is_multiple_of(4)
            && &data[4..8] == b"ftyp"
            && (8..size)
                .step_by(4)
                .any(|at| at != 12 && data.get(at..at + 3) == Some(b"mp4"))
        {
            return "video/mp4";
        }
    }
    if data.starts_with(b"\x1a\x45\xdf\xa3") {
        return "video/webm";
    }
    if data.len() >= 36 && &data[34..36] == b"LP" {
        return "application/vnd.ms-fontobject";
    }
    const REST: [(&[u8], &str); 11] = [
        (b"\x00\x01\x00\x00", "font/ttf"),
        (b"OTTO", "font/otf"),
        (b"ttcf", "font/collection"),
        (b"wOFF", "font/woff"),
        (b"wOF2", "font/woff2"),
        (b"\x1f\x8b\x08", "application/x-gzip"),
        (b"PK\x03\x04", "application/zip"),
        (b"Rar!\x1a\x07\x00", "application/x-rar-compressed"),
        (b"Rar!\x1a\x07\x01\x00", "application/x-rar-compressed"),
        (b"\x00asm", "application/wasm"),
        (b"", ""),
    ];
    for (start, kind) in REST {
        if !kind.is_empty() && data.starts_with(start) {
            return kind;
        }
    }
    let binary = |b: &u8| matches!(b, 0..=0x08 | 0x0b | 0x0e..=0x1a | 0x1c..=0x1f);
    if text.iter().any(binary) {
        "application/octet-stream"
    } else {
        "text/plain; charset=utf-8"
    }
}

/// `http.StatusText`, or what `net/http` writes for a status without one.
pub(super) fn status_text(status: u16) -> Cow<'static, str> {
    Cow::Borrowed(match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        203 => "Non-Authoritative Information",
        204 => "No Content",
        205 => "Reset Content",
        206 => "Partial Content",
        207 => "Multi-Status",
        208 => "Already Reported",
        226 => "IM Used",
        300 => "Multiple Choices",
        301 => "Moved Permanently",
        302 => "Found",
        303 => "See Other",
        304 => "Not Modified",
        305 => "Use Proxy",
        307 => "Temporary Redirect",
        308 => "Permanent Redirect",
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        406 => "Not Acceptable",
        407 => "Proxy Authentication Required",
        408 => "Request Timeout",
        409 => "Conflict",
        410 => "Gone",
        411 => "Length Required",
        412 => "Precondition Failed",
        413 => "Request Entity Too Large",
        414 => "Request URI Too Long",
        415 => "Unsupported Media Type",
        416 => "Requested Range Not Satisfiable",
        417 => "Expectation Failed",
        418 => "I'm a teapot",
        421 => "Misdirected Request",
        422 => "Unprocessable Entity",
        423 => "Locked",
        424 => "Failed Dependency",
        425 => "Too Early",
        426 => "Upgrade Required",
        428 => "Precondition Required",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        451 => "Unavailable For Legal Reasons",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        505 => "HTTP Version Not Supported",
        506 => "Variant Also Negotiates",
        507 => "Insufficient Storage",
        508 => "Loop Detected",
        510 => "Not Extended",
        511 => "Network Authentication Required",
        _ => return Cow::Owned(format!("status code {status}")),
    })
}
