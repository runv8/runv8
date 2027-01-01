use std::mem::{size_of, size_of_val};
use std::sync::LazyLock;

use super::throw_type_error;
use crate::adapters::v8::worker::call_reporting;

const UNIT_BYTES: usize = size_of::<u16>();
static CAPACITY: LazyLock<Option<usize>> = LazyLock::new(|| {
    // One Linux page bounds the private UTF-16 work area for each native call.
    let page_bytes = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).ok()?;
    let units = page_bytes / UNIT_BYTES;
    // V8's copy_contents binding takes a signed int byte count.
    (units > 0
        && units <= v8::String::MAX_LENGTH
        && units <= v8::Uint16Array::MAX_LENGTH
        && i32::try_from(page_bytes).is_ok())
    .then_some(units)
});

pub(super) fn capacity<'s>(scope: &mut v8::PinScope<'s, '_>) -> Option<v8::Local<'s, v8::Integer>> {
    let Some(units) = CAPACITY.and_then(|units| u32::try_from(units).ok()) else {
        throw_range_error(scope, "invalid UTF-16 work area capacity");
        return None;
    };
    Some(v8::Integer::new_from_unsigned(scope, units))
}

pub(super) fn read_units<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut result: v8::ReturnValue,
) {
    if stopped(scope) {
        return;
    }
    let (Ok(text), Ok(offset), Ok(length)) = (
        v8::Local::<v8::String>::try_from(args.get(0)),
        v8::Local::<v8::Uint32>::try_from(args.get(1)),
        v8::Local::<v8::Uint32>::try_from(args.get(3)),
    ) else {
        return throw_type_error(scope, "invalid UTF-16 source range");
    };
    let offset = offset.value();
    let length = length.value();
    if (offset as usize)
        .checked_add(length as usize)
        .is_none_or(|end| end > text.length())
    {
        return throw_range_error(scope, "UTF-16 source range exceeds the string");
    }
    let Some((view, buffer)) = private_view(scope, args.get(2), length as usize) else {
        return;
    };
    let Some(mut units) = scratch(scope, length as usize) else {
        return;
    };
    if stopped(scope) {
        return;
    }
    text.write_v2(scope, offset, &mut units, v8::WriteFlags::empty());
    if stopped(scope) {
        return;
    }
    if !units.is_empty() {
        let byte_offset = view.byte_offset();
        let Some(data) = buffer.data() else {
            return throw_type_error(scope, "UTF-16 work buffer has no storage");
        };
        // The private, fixed buffer is only accessible to this isolate. Its validated
        // extent contains the copy, and no V8 call can move or detach it during the copy.
        unsafe {
            std::ptr::copy_nonoverlapping(
                units.as_ptr().cast::<u8>(),
                data.as_ptr().cast::<u8>().add(byte_offset),
                size_of_val(units.as_slice()),
            );
        }
    }
    if !stopped(scope) {
        result.set_uint32(length);
    }
}

pub(super) fn write_units<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    mut result: v8::ReturnValue,
) {
    if stopped(scope) {
        return;
    }
    let Ok(length) = v8::Local::<v8::Uint32>::try_from(args.get(1)) else {
        return throw_type_error(scope, "invalid UTF-16 output length");
    };
    let length = length.value() as usize;
    let Some((view, _)) = private_view(scope, args.get(0), length) else {
        return;
    };
    let Some(mut units) = scratch(scope, length) else {
        return;
    };
    if stopped(scope) {
        return;
    }
    let bytes = size_of_val(units.as_slice());
    // A mutable byte slice of initialized u16 storage accepts all bit patterns.
    let copied = view.copy_contents(unsafe {
        std::slice::from_raw_parts_mut(units.as_mut_ptr().cast::<u8>(), bytes)
    });
    if stopped(scope) {
        return;
    }
    if copied != bytes {
        return throw_range_error(scope, "UTF-16 work buffer range could not be read");
    }
    let Some(text) = v8::String::new_from_two_byte(scope, &units, v8::NewStringType::Normal) else {
        return;
    };
    if !stopped(scope) {
        result.set(text.into());
    }
}

/// Validates a view supplied by the private factory. This path never receives user buffers.
fn private_view<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
    length: usize,
) -> Option<(
    v8::Local<'s, v8::Uint16Array>,
    v8::Local<'s, v8::ArrayBuffer>,
)> {
    let Ok(view) = v8::Local::<v8::Uint16Array>::try_from(value) else {
        throw_type_error(scope, "invalid UTF-16 work view");
        return None;
    };
    let buffer = view.buffer(scope)?;
    // V8's ArrayBufferView::Buffer API also returns shared buffers under this handle type.
    if !v8::Local::<v8::Value>::from(buffer).is_array_buffer()
        || buffer.is_resizable_by_user_javascript()
        || buffer.was_detached()
        || buffer.is_immutable()
    {
        throw_type_error(scope, "invalid UTF-16 work buffer");
        return None;
    }
    if CAPACITY.is_none_or(|capacity| length > capacity)
        || length > view.length()
        || length
            .checked_mul(UNIT_BYTES)
            .and_then(|bytes| view.byte_offset().checked_add(bytes))
            .is_none_or(|end| end > buffer.byte_length())
    {
        throw_range_error(scope, "UTF-16 range exceeds the work area");
        return None;
    }
    Some((view, buffer))
}

fn scratch(scope: &mut v8::PinScope<'_, '_>, length: usize) -> Option<Vec<u16>> {
    let mut units = Vec::new();
    if units.try_reserve_exact(length).is_err() {
        throw_range_error(scope, "could not allocate UTF-16 work area");
        return None;
    }
    units.resize(length, 0);
    Some(units)
}

fn stopped(scope: &v8::PinScope<'_, '_>) -> bool {
    if call_reporting().is_some_and(|call| call.run.is_stopped()) {
        scope.terminate_execution();
        return true;
    }
    false
}

fn throw_range_error(scope: &mut v8::PinScope<'_, '_>, message: &str) {
    if let Some(message) = v8::String::new(scope, message) {
        let error = v8::Exception::range_error(scope, message);
        scope.throw_exception(error);
    }
}
