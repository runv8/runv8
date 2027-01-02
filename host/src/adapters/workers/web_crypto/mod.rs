use std::cell::Cell;
use std::ffi::{c_int, c_uint, c_void};
use std::io;
use std::ops::Range;
use std::ptr::NonNull;
use std::sync::LazyLock;

use ring::{digest, hmac};
use subtle::ConstantTimeEq;

use super::array_buffer;
use crate::adapters::v8::worker::{Reporting, call_reporting};

// Web Crypto's getRandomValues quota is in bytes.
const RANDOM_QUOTA: usize = 65_536;
static PAGE_BYTES: LazyLock<Option<usize>> = LazyLock::new(|| {
    // One Linux page bounds the private transfer area for streaming input.
    let bytes = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).ok()?;
    (bytes > 0).then_some(bytes)
});

pub(super) fn digest<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    result: v8::ReturnValue,
) {
    complete(scope, result, |scope, report| {
        let algorithm = hash(scope, args.get(0))?.digest_algorithm();
        let source = BufferSource::new(scope, args.get(1))?;
        let mut context = digest::Context::new(algorithm);
        stream(scope, report, source.bytes()?, |page| context.update(page))?;
        let bytes = context.finish().as_ref().to_vec();
        Some(array_buffer(scope, bytes).into())
    });
}

pub(super) fn key<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    result: v8::ReturnValue,
) {
    complete(scope, result, |scope, report| {
        let algorithm = hash(scope, args.get(0))?.digest_algorithm();
        let source = BufferSource::new(scope, args.get(1))?;
        let bits = v8::Local::<v8::Number>::try_from(args.get(2)).ok()?.value();
        let bytes = key_material(scope, report, algorithm, source.bytes()?, bits)?;
        Some(array_buffer(scope, bytes).into())
    });
}

pub(super) fn sign<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    result: v8::ReturnValue,
) {
    complete(scope, result, |scope, report| {
        let algorithm = hash(scope, args.get(0))?;
        let material = BufferSource::new(scope, args.get(1))?;
        let data = BufferSource::new(scope, args.get(2))?;
        let tag = sign_bytes(scope, report, algorithm, material.bytes()?, data.bytes()?)?;
        Some(array_buffer(scope, tag.as_ref().to_vec()).into())
    });
}

pub(super) fn verify<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    result: v8::ReturnValue,
) {
    complete(scope, result, |scope, report| {
        let algorithm = hash(scope, args.get(0))?;
        let material = BufferSource::new(scope, args.get(1))?;
        let signature = BufferSource::new(scope, args.get(2))?;
        let data = BufferSource::new(scope, args.get(3))?;
        let signature = signature.bytes()?;
        if signature.len() != algorithm.digest_algorithm().output_len() {
            return Some(v8::Boolean::new(scope, false).into());
        }
        let mut expected = [0; digest::MAX_OUTPUT_LEN];
        let expected = expected.get_mut(..signature.len())?;
        copy_bytes(signature, expected);
        let tag = sign_bytes(scope, report, algorithm, material.bytes()?, data.bytes()?)?;
        let matches = bool::from(tag.as_ref().ct_eq(expected));
        Some(v8::Boolean::new(scope, matches).into())
    });
}

pub(super) fn random<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    result: v8::ReturnValue,
) {
    complete(scope, result, |scope, report| {
        let value = args.get(0);
        if !integer_view(value) {
            return None;
        }
        let target = BufferSource::new(scope, value)?;
        let bytes = target.bytes()?;
        if target.buffer.is_immutable() || bytes.len() > RANDOM_QUOTA {
            return None;
        }
        let mut random = scratch(bytes.len())?;
        fill_random(scope, report, &mut random)?;
        // Commit the complete fill together. This copy is bounded by Web Crypto's quota.
        for (target, byte) in bytes.iter().zip(random) {
            target.set(byte);
        }
        Some(v8::Boolean::new(scope, true).into())
    });
}

fn complete<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    mut result: v8::ReturnValue,
    operation: impl FnOnce(
        &mut v8::PinScope<'s, '_>,
        &Option<Reporting>,
    ) -> Option<v8::Local<'s, v8::Value>>,
) {
    let report = call_reporting();
    if running(scope, &report).is_some() {
        let value = operation(scope, &report);
        if running(scope, &report).is_some()
            && let Some(value) = value
        {
            result.set(value);
        }
    }
}

fn running(scope: &v8::PinScope<'_, '_>, report: &Option<Reporting>) -> Option<()> {
    if report.as_ref().is_some_and(|call| call.run.is_stopped()) {
        scope.terminate_execution();
        return None;
    }
    (!scope.is_execution_terminating()).then_some(())
}

fn hash(scope: &v8::PinScope<'_, '_>, value: v8::Local<v8::Value>) -> Option<hmac::Algorithm> {
    let name = v8::Local::<v8::String>::try_from(value).ok()?;
    if name.length() > "SHA-512".len() {
        return None;
    }
    match name.to_rust_string_lossy(scope).as_str() {
        "SHA-1" => Some(hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY),
        "SHA-256" => Some(hmac::HMAC_SHA256),
        "SHA-384" => Some(hmac::HMAC_SHA384),
        "SHA-512" => Some(hmac::HMAC_SHA512),
        _ => None,
    }
}

struct BufferSource<'s> {
    buffer: v8::Local<'s, v8::ArrayBuffer>,
    store: v8::SharedRef<v8::BackingStore>,
    range: Range<usize>,
}

impl<'s> BufferSource<'s> {
    fn new(scope: &v8::PinScope<'s, '_>, value: v8::Local<'s, v8::Value>) -> Option<Self> {
        let view = v8::Local::<v8::ArrayBufferView>::try_from(value).ok();
        let buffer = match view {
            Some(view) => view.buffer(scope)?,
            None => v8::Local::<v8::ArrayBuffer>::try_from(value).ok()?,
        };
        // V8 returns shared view buffers under the ArrayBuffer handle type as well.
        if !v8::Local::<v8::Value>::from(buffer).is_array_buffer()
            || buffer.is_resizable_by_user_javascript()
        {
            return None;
        }
        let range = if buffer.was_detached() {
            0..0
        } else if let Some(view) = view {
            let start = view.byte_offset();
            start..start.checked_add(view.byte_length())?
        } else {
            0..buffer.byte_length()
        };
        let store = buffer.get_backing_store();
        if store.is_shared() || store.is_resizable_by_user_javascript() {
            return None;
        }
        Some(Self {
            buffer,
            store,
            range,
        })
    }

    /// The fixed, unshared storage cannot change while this callback runs without user code.
    fn bytes(&self) -> Option<&[Cell<u8>]> {
        self.store.get(self.range.clone())
    }
}

fn integer_view(value: v8::Local<v8::Value>) -> bool {
    value.is_int8_array()
        || value.is_uint8_array()
        || value.is_uint8_clamped_array()
        || value.is_int16_array()
        || value.is_uint16_array()
        || value.is_int32_array()
        || value.is_uint32_array()
        || value.is_big_int64_array()
        || value.is_big_uint64_array()
}

fn scratch(length: usize) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(length).ok()?;
    bytes.resize(length, 0);
    Some(bytes)
}

fn copy_bytes(source: &[Cell<u8>], target: &mut [u8]) {
    for (source, target) in source.iter().zip(target) {
        *target = source.get();
    }
}

fn stream(
    scope: &v8::PinScope<'_, '_>,
    report: &Option<Reporting>,
    source: &[Cell<u8>],
    mut update: impl FnMut(&[u8]),
) -> Option<()> {
    running(scope, report)?;
    if source.is_empty() {
        return Some(());
    }
    let page_bytes = (*PAGE_BYTES)?.min(source.len());
    let mut page = scratch(page_bytes)?;
    for chunk in source.chunks(page_bytes) {
        running(scope, report)?;
        let page = &mut page[..chunk.len()];
        copy_bytes(chunk, page);
        running(scope, report)?;
        update(page);
    }
    running(scope, report)
}

fn key_material(
    scope: &v8::PinScope<'_, '_>,
    report: &Option<Reporting>,
    algorithm: &'static digest::Algorithm,
    raw: &[Cell<u8>],
    bits: f64,
) -> Option<Vec<u8>> {
    if bits.fract() != 0.0 || bits <= 0.0 {
        return None;
    }
    let bits_per_byte = u8::BITS as usize;
    let full_bits = raw.len().checked_mul(bits_per_byte)?;
    let unused_bits = full_bits.checked_sub(bits as usize)?;
    if unused_bits >= bits_per_byte {
        return None;
    }
    let (last, prefix) = raw.split_last()?;
    let last = last.get();
    if raw.len() <= algorithm.block_len() {
        let mut material = scratch(raw.len())?;
        copy_bytes(prefix, &mut material);
        material[prefix.len()] = last & (u8::MAX << unused_bits);
        return Some(material);
    }
    // RFC 2104 reduces keys longer than one block with the selected digest. Stream that
    // digest so ring's HMAC key constructor only needs to process at most one block.
    if unused_bits != 0 {
        let output_len = algorithm.output_len();
        let mut context = PartialDigest::new(output_len)?;
        stream(scope, report, prefix, |page| context.update(page))?;
        let material = context.finish(last, u8::BITS - unused_bits as u32, output_len)?;
        running(scope, report)?;
        return Some(material);
    }
    let mut context = digest::Context::new(algorithm);
    stream(scope, report, prefix, |page| context.update(page))?;
    context.update(&[last]);
    Some(context.finish().as_ref().to_vec())
}

unsafe extern "C" {
    fn runv8_sph_digest_new(output_len: usize) -> *mut c_void;
    fn runv8_sph_digest_update(state: *mut c_void, data: *const u8, len: usize);
    fn runv8_sph_digest_finish(
        state: *mut c_void,
        last: c_uint,
        bits: c_uint,
        output: *mut u8,
        output_len: usize,
    ) -> c_int;
    fn runv8_sph_digest_free(state: *mut c_void);
}

struct PartialDigest(NonNull<c_void>);

impl PartialDigest {
    fn new(output_len: usize) -> Option<Self> {
        // The C wrapper allocates and initializes the context with its native layout.
        NonNull::new(unsafe { runv8_sph_digest_new(output_len) }).map(Self)
    }

    fn update(&mut self, page: &[u8]) {
        // The context is exclusively owned. The wrapper reads the page during this call.
        unsafe { runv8_sph_digest_update(self.0.as_ptr(), page.as_ptr(), page.len()) };
    }

    fn finish(self, last: u8, bits: c_uint, output_len: usize) -> Option<Vec<u8>> {
        let mut output = scratch(output_len)?;
        // The wrapper checks the bit count and output length before writing to this slice.
        let closed = unsafe {
            runv8_sph_digest_finish(
                self.0.as_ptr(),
                last.into(),
                bits,
                output.as_mut_ptr(),
                output.len(),
            )
        };
        (closed == 1).then_some(output)
    }
}

impl Drop for PartialDigest {
    fn drop(&mut self) {
        // Only this guard owns and releases the wrapper's allocation.
        unsafe { runv8_sph_digest_free(self.0.as_ptr()) };
    }
}

fn sign_bytes(
    scope: &v8::PinScope<'_, '_>,
    report: &Option<Reporting>,
    algorithm: hmac::Algorithm,
    material: &[Cell<u8>],
    data: &[Cell<u8>],
) -> Option<hmac::Tag> {
    let mut key = [0; digest::MAX_BLOCK_LEN];
    if material.is_empty() || material.len() > algorithm.digest_algorithm().block_len() {
        return None;
    }
    let key = key.get_mut(..material.len())?;
    copy_bytes(material, key);
    let key = hmac::Key::new(algorithm, key);
    let mut context = hmac::Context::with_key(&key);
    stream(scope, report, data, |page| context.update(page))?;
    Some(context.sign())
}

fn fill_random(
    scope: &v8::PinScope<'_, '_>,
    report: &Option<Reporting>,
    mut bytes: &mut [u8],
) -> Option<()> {
    while !bytes.is_empty() {
        running(scope, report)?;
        let length = bytes.len().min((*PAGE_BYTES)?);
        // The initialized work area has length bytes available. With GRND_NONBLOCK,
        // Linux reports an unready entropy source instead of blocking the isolate.
        let read =
            unsafe { libc::getrandom(bytes.as_mut_ptr().cast(), length, libc::GRND_NONBLOCK) };
        if read < 0 && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
            continue;
        }
        let count = usize::try_from(read).ok()?;
        if count == 0 || count > length {
            return None;
        }
        bytes = bytes.get_mut(count..)?;
    }
    running(scope, report)
}
