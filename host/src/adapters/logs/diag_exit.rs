//! The Host's fatal exit record. The
//! Host's stderr is the Manager's log destination, so the fatal line follows
//! the log contract of `internal/adapters/logs/diag`: one line of JSON with the schema's
//! keys in their fixed order, a stable reason and never the error's text.
//! The diagnostic writer uses the same header and error classification.

use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

/// The static messages of the Host's fatal errors that have a reason of their
/// own; any other error is written by its `io::ErrorKind`.
const STATIC_REASONS: &[(&str, &str)] = &[
    ("invalid host protocol frame", "protocol_frame"),
    ("host writer stopped", "writer_stopped"),
    ("worker thread panicked", "worker_panic"),
    ("V8 worker failed to initialize", "worker_init_failed"),
    (
        "deadline watchdog failed to initialize",
        "watchdog_init_failed",
    ),
];

fn kind_reason(kind: io::ErrorKind) -> &'static str {
    match kind {
        io::ErrorKind::NotFound => "not_found",
        io::ErrorKind::PermissionDenied => "permission_denied",
        io::ErrorKind::AlreadyExists => "already_exists",
        io::ErrorKind::AddrInUse => "address_in_use",
        io::ErrorKind::InvalidInput => "invalid_input",
        io::ErrorKind::InvalidData => "invalid_data",
        io::ErrorKind::UnexpectedEof => "unexpected_eof",
        io::ErrorKind::BrokenPipe => "broken_pipe",
        io::ErrorKind::ConnectionReset => "connection_reset",
        io::ErrorKind::TimedOut => "timed_out",
        io::ErrorKind::OutOfMemory => "out_of_memory",
        io::ErrorKind::Unsupported => "unsupported",
        _ => "other",
    }
}

/// The reason of a fatal error: a static message's own reason, else its kind.
pub fn exit_reason(error: &io::Error) -> &'static str {
    if error.raw_os_error().is_none() {
        let text = error.to_string();
        for (message, reason) in STATIC_REASONS {
            if text == *message {
                return reason;
            }
        }
    }
    kind_reason(error.kind())
}

pub(crate) fn errno_name(code: i32) -> &'static str {
    match code {
        libc::EPERM => "EPERM",
        libc::ENOENT => "ENOENT",
        libc::EINTR => "EINTR",
        libc::EIO => "EIO",
        libc::EBADF => "EBADF",
        libc::EAGAIN => "EAGAIN",
        libc::ENOMEM => "ENOMEM",
        libc::EACCES => "EACCES",
        libc::EEXIST => "EEXIST",
        libc::ENOTDIR => "ENOTDIR",
        libc::EINVAL => "EINVAL",
        libc::EMFILE => "EMFILE",
        libc::ENFILE => "ENFILE",
        libc::ENOBUFS => "ENOBUFS",
        libc::ENOSPC => "ENOSPC",
        libc::EROFS => "EROFS",
        libc::EPIPE => "EPIPE",
        libc::ENAMETOOLONG => "ENAMETOOLONG",
        libc::EADDRINUSE => "EADDRINUSE",
        libc::ECONNRESET => "ECONNRESET",
        libc::ECONNREFUSED => "ECONNREFUSED",
        _ => "EOTHER",
    }
}

/// RFC 3339 UTC with nanoseconds, from the wall clock.
fn timestamp(now: SystemTime) -> String {
    let since = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = since.as_secs() as i64;
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:09}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        since.subsec_nanos()
    )
}

/// A process incarnation: 16 hex digits from the kernel's random source, or
/// from the PID and the clock when it cannot be read.
pub fn new_proc() -> String {
    use std::io::Read as _;
    let mut bytes = [0u8; 8];
    let random =
        std::fs::File::open("/dev/urandom").and_then(|mut file| file.read_exact(&mut bytes));
    if random.is_err() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        bytes = (now ^ (u64::from(std::process::id()) << 40)).to_le_bytes();
    }
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The build field of every record, in the Go binaries' shape: the product
/// version make passes (RUNV8_HOST_VERSION, "dev" without it), then the source
/// revision's first 12 hex digits and "+dirty" when the tree had changes.
pub(crate) fn build_id() -> String {
    let version = option_env!("RUNV8_HOST_VERSION")
        .filter(|version| !version.is_empty())
        .unwrap_or("dev");
    if version.len() > 40
        || !version
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
    {
        return "unknown".to_owned();
    }
    let revision = option_env!("RUNV8_HOST_SOURCE_REVISION").filter(|revision| {
        matches!(revision.len(), 40 | 64) && revision.bytes().all(|byte| byte.is_ascii_hexdigit())
    });
    match revision {
        Some(revision) if option_env!("RUNV8_HOST_SOURCE_DIRTY") == Some("1") => {
            format!("{version}+{}+dirty", &revision[..12])
        }
        Some(revision) => format!("{version}+{}", &revision[..12]),
        None => version.to_owned(),
    }
}

pub(crate) fn record_prefix(
    now: SystemTime,
    build: &str,
    proc_id: &str,
    pid: u32,
    level: &str,
    event: &str,
) -> String {
    format!(
        r#"{{"schema":"runv8.diag/1","ts":"{}","level":"{level}","component":"host","build":"{build}","proc":{},"pid":{pid},"event":"{event}""#,
        timestamp(now),
        serde_json::to_string(proc_id).unwrap()
    )
}

#[derive(Clone, Copy)]
pub(crate) struct Exit {
    reason: &'static str,
    errno: Option<&'static str>,
}

impl Exit {
    pub(crate) fn from_error(error: &io::Error) -> Self {
        Self {
            reason: exit_reason(error),
            errno: error.raw_os_error().map(errno_name),
        }
    }

    pub(crate) fn append(self, line: &mut String) {
        use std::fmt::Write as _;
        write!(
            line,
            r#","op":"start","result":"failed","reason":"{}","scope":"host","next":"operator""#,
            self.reason
        )
        .unwrap();
        if let Some(errno) = self.errno {
            write!(line, r#","errno":"{errno}""#).unwrap();
        }
    }
}
