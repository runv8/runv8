use std::sync::OnceLock;

use crate::adapters::road::FILE_REQUEST_OVERHEAD;

/// The sizes of the Host's four rooms, in bytes, as the Manager gives them.
#[derive(Clone, Copy)]
pub(crate) struct Sizes {
    pub(crate) input: usize,
    pub(crate) answer: usize,
    /// `L`, the connections that wait.
    pub(crate) waiting: usize,
    /// `F`, `fetch()`.
    pub(crate) fetch: usize,
}

impl Sizes {
    /// From `input,answer,waiting,fetch`.
    pub(crate) fn parse(value: &str) -> Option<Self> {
        let sizes: Option<Vec<usize>> = value.split(',').map(|size| size.parse().ok()).collect();
        match sizes?.as_slice() {
            &[input, answer, waiting, fetch] => Some(Self {
                input,
                answer,
                waiting,
                fetch,
            }),
            _ => None,
        }
    }
}

/// The fetch and timer limits the Manager passes to each Host.
#[derive(Clone, Copy)]
pub(crate) struct FetchLimits {
    /// The most bytes a response's body may have.
    pub(crate) response_body: usize,
    /// The most requests a call may make.
    pub(crate) requests_per_call: u32,
    /// The most requests that may await headers or a file together.
    pub(crate) concurrent_requests_per_call: u32,
    /// The most timers a call may have at once.
    pub(crate) max_timers: u32,
}

impl FetchLimits {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        if !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b',')
        {
            return None;
        }
        let (response_body, rest) = value.split_once(',')?;
        let (requests_per_call, rest) = rest.split_once(',')?;
        let (concurrent_requests_per_call, max_timers) = rest.split_once(',')?;
        Some(Self {
            response_body: response_body.parse().ok().filter(|&bytes| bytes > 0)?,
            requests_per_call: requests_per_call.parse().ok().filter(|&count| count > 0)?,
            concurrent_requests_per_call: concurrent_requests_per_call
                .parse()
                .ok()
                .filter(|&count| count > 0)?,
            max_timers: max_timers.parse().ok().filter(|&count| count > 0)?,
        })
    }
}

static FETCH_LIMITS: OnceLock<FetchLimits> = OnceLock::new();

/// Once, before a worker starts.
pub(crate) fn set_fetch_limits(limits: FetchLimits) {
    let _ = FETCH_LIMITS.set(limits);
}

pub(crate) fn fetch_limits() -> FetchLimits {
    *FETCH_LIMITS.get().expect("set before the workers start")
}

/// Limits for the binding reads of one Host, as agreed with the Manager.
#[derive(Clone, Copy)]
pub(crate) struct BindingLimits {
    pub(crate) file_bytes: usize,
    pub(crate) name_bytes: usize,
    pub(crate) key_bytes: u32,
    pub(crate) concurrent_reads: usize,
    pub(crate) read_overhead: usize,
    pub(crate) road_request_bytes: usize,
}

impl BindingLimits {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        if !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b',')
        {
            return None;
        }
        let (file_bytes, rest) = value.split_once(',')?;
        let (name_bytes, rest) = rest.split_once(',')?;
        let (key_bytes, rest) = rest.split_once(',')?;
        let (concurrent_reads, rest) = rest.split_once(',')?;
        let (read_overhead, road_request_bytes) = rest.split_once(',')?;
        let limits = Self {
            file_bytes: file_bytes.parse().ok()?,
            name_bytes: name_bytes.parse().ok()?,
            key_bytes: key_bytes.parse().ok()?,
            concurrent_reads: usize::try_from(concurrent_reads.parse::<u32>().ok()?).ok()?,
            read_overhead: read_overhead.parse().ok()?,
            road_request_bytes: usize::try_from(road_request_bytes.parse::<u32>().ok()?).ok()?,
        };
        let key_bytes = usize::try_from(limits.key_bytes).ok()?;
        // The key becomes a NUL-terminated path for Linux openat2. The road encodes
        // the byte lengths of both the name and key as u16.
        let max_name = (libc::NAME_MAX as usize).min(usize::from(u16::MAX));
        let max_key = (libc::PATH_MAX as usize - 1).min(usize::from(u16::MAX));
        if !(1..=v8::String::MAX_LENGTH.min(v8::ArrayBuffer::MAX_BYTE_LENGTH))
            .contains(&limits.file_bytes)
            || !(1..=max_name).contains(&limits.name_bytes)
            || !(1..=max_key).contains(&key_bytes)
            || !(1..=::tokio::sync::Semaphore::MAX_PERMITS).contains(&limits.concurrent_reads)
            || limits.read_overhead < FILE_REQUEST_OVERHEAD
            || limits.road_request_bytes < FILE_REQUEST_OVERHEAD + limits.name_bytes + key_bytes
        {
            return None;
        }
        isize::try_from(
            limits
                .read_overhead
                .checked_add(limits.name_bytes + key_bytes + limits.file_bytes)?,
        )
        .ok()?;
        Some(limits)
    }
}

static BINDING_LIMITS: OnceLock<BindingLimits> = OnceLock::new();

/// Once, before a worker starts.
pub(crate) fn set_binding_limits(limits: BindingLimits) {
    let _ = BINDING_LIMITS.set(limits);
}

pub(crate) fn binding_limits() -> BindingLimits {
    *BINDING_LIMITS.get().expect("set before the workers start")
}
