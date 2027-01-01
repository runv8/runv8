use std::ffi::OsString;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::fs::FileTypeExt;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use super::limits::{BindingLimits, FetchLimits, Sizes};
use super::times::Times;

const DEFAULT_WORKER_COUNT: usize = 2;
const MAX_WORKER_COUNT: usize = 64;
const MANAGED_READY_PUBLICATION_TIMEOUT: Duration = Duration::from_millis(100);

pub(crate) struct StartupOptions {
    pub(crate) control_path: PathBuf,
    pub(crate) invoke_path: PathBuf,
    pub(crate) worker_count: usize,
    pub(crate) managed_ready_fd: bool,
    pub(crate) invoke_response_bytes: bool,
    pub(crate) managed_listeners: bool,
    // The descriptors of the inherited control and invoke listeners: 6 and 7
    // unless the starter names others (--managed-listeners=CONTROL,INVOKE).
    pub(crate) managed_listener_fds: (libc::c_int, libc::c_int),
    pub(crate) rooms: Sizes,
    pub(crate) fetch: FetchLimits,
    pub(crate) bindings: BindingLimits,
    pub(crate) times: Times,
    pub(crate) debug: bool,
}

const DEFAULT_MANAGED_LISTENER_FDS: (libc::c_int, libc::c_int) = (6, 7);

// A starter that cannot keep 6 and 7 free (a Go runtime holds some low
// descriptors) names the two numbers it did place the listeners at. They must
// differ and stay clear of 0 to 3 (standard streams and the READY descriptor).
fn parse_managed_listener_fds(value: &str) -> io::Result<(libc::c_int, libc::c_int)> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "managed listener descriptors must be two different numbers from 4 up",
        )
    };
    let (control, invoke) = value.split_once(',').ok_or_else(invalid)?;
    let number = |text: &str| -> io::Result<libc::c_int> {
        if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(invalid());
        }
        text.parse::<libc::c_int>()
            .ok()
            .filter(|fd| *fd >= 4)
            .ok_or_else(invalid)
    };
    let (control, invoke) = (number(control)?, number(invoke)?);
    if control == invoke {
        return Err(invalid());
    }
    Ok((control, invoke))
}

const STARTUP_ARGS_EXPECTED: &str = "expected socket paths, room bytes, fetch limits, binding limits, times, optional worker count, log level, managed fd 3, and byte responses";

pub(crate) fn parse_startup_args(
    mut args: impl Iterator<Item = OsString>,
) -> io::Result<StartupOptions> {
    let mut control = None;
    let mut invoke = None;
    let mut worker_count = None;
    let mut managed_ready_fd = false;
    let mut invoke_response_bytes = false;
    let mut managed_listeners = false;
    let mut managed_listener_fds = DEFAULT_MANAGED_LISTENER_FDS;
    let mut rooms = None;
    let mut fetch = None;
    let mut bindings = None;
    let mut times = None;
    let mut debug = None;
    while let Some(flag) = args.next() {
        match flag.to_str() {
            Some("--control-socket") if control.is_none() => {
                control = Some(PathBuf::from(args.next().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "control socket requires a path",
                    )
                })?));
            }
            Some("--invoke-socket") if invoke.is_none() => {
                invoke = Some(PathBuf::from(args.next().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invoke socket requires a path")
                })?));
            }
            Some("--worker-count") if worker_count.is_none() => {
                let value = args.next().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "worker count is required")
                })?;
                let count = value.to_str().and_then(|value| value.parse::<usize>().ok());
                worker_count = Some(match count {
                    Some(count @ 1..=MAX_WORKER_COUNT) => count,
                    _ => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "worker count must be 1 to 64",
                        ));
                    }
                });
            }
            Some("--room-bytes") if rooms.is_none() => {
                let value = args.next();
                rooms = Some(
                    value
                        .as_deref()
                        .and_then(|value| value.to_str())
                        .and_then(Sizes::parse)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "room bytes must be four sizes: input,answer,waiting,fetch",
                            )
                        })?,
                );
            }
            Some("--fetch-limits") if fetch.is_none() => {
                let value = args.next();
                fetch = Some(
                    value
                        .as_deref()
                        .and_then(|value| value.to_str())
                        .and_then(FetchLimits::parse)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "fetch limits must be four positive integers: response_body,requests_per_call,concurrent_requests_per_call,max_timers",
                            )
                        })?,
                );
            }
            Some("--binding-limits") if bindings.is_none() => {
                let value = args.next();
                bindings = Some(
                    value
                        .as_deref()
                        .and_then(|value| value.to_str())
                        .and_then(BindingLimits::parse)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "invalid binding limits: expected file_bytes,name_bytes,key_bytes,concurrent_reads,read_overhead,road_request_bytes",
                            )
                        })?,
                );
            }
            Some("--times") if times.is_none() => {
                let value = args.next();
                times = Some(
                    value
                        .as_deref()
                        .and_then(|value| value.to_str())
                        .and_then(Times::parse)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "times must be eleven positive unsigned 32-bit numbers in milliseconds: entry_deadline,run_time,wait_time,initialize_time,http_answer_time,read_header_timeout,fetch_response_time,fetch_get_time,fetch_idle_time,undated_priority_after,stats_priority_after",
                            )
                        })?,
                );
            }
            Some("--managed-ready-fd=3") if !managed_ready_fd => managed_ready_fd = true,
            Some("--invoke-response-bytes") if !invoke_response_bytes => {
                invoke_response_bytes = true;
            }
            Some("--managed-listeners") if !managed_listeners => managed_listeners = true,
            Some(named) if !managed_listeners && named.starts_with("--managed-listeners=") => {
                managed_listener_fds =
                    parse_managed_listener_fds(&named["--managed-listeners=".len()..])?;
                managed_listeners = true;
            }
            Some("--log-level") if debug.is_none() => {
                debug = match args.next().as_deref().and_then(|value| value.to_str()) {
                    Some("info") => Some(false),
                    Some("debug") => Some(true),
                    _ => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "log level must be info or debug",
                        ));
                    }
                };
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    STARTUP_ARGS_EXPECTED,
                ));
            }
        }
    }
    let control_path = control.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "control socket path is required",
        )
    })?;
    let invoke_path = invoke.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "invoke socket path is required",
        )
    })?;
    if control_path == invoke_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "control and invoke sockets must use separate paths",
        ));
    }
    if managed_listeners && !managed_ready_fd {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "managed listeners require managed readiness fd 3",
        ));
    }
    let rooms = rooms
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "room bytes are required"))?;
    let fetch = fetch
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "fetch limits are required"))?;
    let bindings = bindings.ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "binding limits are required")
    })?;
    let times =
        times.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "times are required"))?;
    Ok(StartupOptions {
        control_path,
        invoke_path,
        worker_count: worker_count.unwrap_or(DEFAULT_WORKER_COUNT),
        managed_ready_fd,
        invoke_response_bytes,
        managed_listeners,
        managed_listener_fds,
        rooms,
        fetch,
        bindings,
        times,
        debug: debug.unwrap_or(false),
    })
}

pub(crate) fn prepare_managed_listeners(
    control: &Path,
    invoke: &Path,
    fds: (libc::c_int, libc::c_int),
) -> io::Result<(UnixListener, UnixListener)> {
    // Claim every live descriptor before validating either one, so rejection closes both.
    let claim = |fd| {
        // SAFETY: F_GETFD only inspects the descriptor; a successful check makes it safe to claim.
        if unsafe { libc::fcntl(fd, libc::F_GETFD) } == -1 {
            None
        } else {
            // SAFETY: the inherited descriptor is live and exclusively owned by this process.
            Some(unsafe { UnixListener::from_raw_fd(fd) })
        }
    };
    let control_listener = claim(fds.0);
    let invoke_listener = claim(fds.1);
    let (control_listener, invoke_listener) = match (control_listener, invoke_listener) {
        (Some(control), Some(invoke)) => (control, invoke),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "managed listener fd is closed",
            ));
        }
    };
    for (listener, path) in [(&control_listener, control), (&invoke_listener, invoke)] {
        let fd = listener.as_raw_fd();
        for (option, expected) in [(libc::SO_TYPE, libc::SOCK_STREAM), (libc::SO_ACCEPTCONN, 1)] {
            let mut value: libc::c_int = 0;
            let mut len = std::mem::size_of_val(&value) as libc::socklen_t;
            // SAFETY: value and len are valid output buffers for getsockopt.
            if unsafe {
                libc::getsockopt(
                    fd,
                    libc::SOL_SOCKET,
                    option,
                    &mut value as *mut _ as *mut libc::c_void,
                    &mut len,
                )
            } == -1
            {
                return Err(io::Error::last_os_error());
            }
            if value != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "managed fd is not a listening stream socket",
                ));
            }
        }
        if listener.local_addr()?.as_pathname() != Some(path) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "managed listener path mismatch",
            ));
        }
        listener.set_nonblocking(false)?;
        // SAFETY: F_GETFD and F_SETFD operate on the owned descriptor.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags == -1 || unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } == -1
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok((control_listener, invoke_listener))
}

pub(crate) fn prepare_managed_ready_fd(enabled: bool) -> io::Result<Option<std::fs::File>> {
    if !enabled {
        return Ok(None);
    }
    // Check the raw descriptor before constructing an owning File: from_raw_fd
    // requires a live descriptor, while fd 3 is optional in standalone mode.
    // SAFETY: F_GETFL only inspects the inherited descriptor.
    let flags = unsafe { libc::fcntl(3, libc::F_GETFL) };
    if flags == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful F_GETFL establishes that fd 3 is open. Claim it
    // immediately so every subsequent validation error closes the owned fd.
    let ready = unsafe { std::fs::File::from_raw_fd(3) };
    if flags & libc::O_ACCMODE == libc::O_RDONLY {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "managed readiness fd 3 is not writable",
        ));
    }
    if !ready.metadata()?.file_type().is_fifo() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "managed readiness fd 3 is not a pipe",
        ));
    }
    let nonblocking = flags | libc::O_NONBLOCK;
    // SAFETY: ready owns fd 3 and F_SETFL updates its open-file status flags.
    if unsafe { libc::fcntl(3, libc::F_SETFL, nonblocking) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // Verify the actual owned open-file description has the required flag.
    // SAFETY: F_GETFL only inspects the descriptor owned by ready.
    let verified_flags = unsafe { libc::fcntl(3, libc::F_GETFL) };
    if verified_flags == -1 {
        return Err(io::Error::last_os_error());
    }
    if verified_flags & libc::O_NONBLOCK == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "managed readiness fd 3 could not be made nonblocking",
        ));
    }
    ensure_managed_ready_writable(3)?;
    Ok(Some(ready))
}

fn ensure_managed_ready_writable(fd: libc::c_int) -> io::Result<()> {
    let mut descriptor = libc::pollfd {
        fd,
        events: libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: descriptor points to one valid pollfd for the duration of poll.
    let ready = unsafe { libc::poll(&mut descriptor, 1, 0) };
    if ready == -1 {
        return Err(io::Error::last_os_error());
    }
    if ready == 0
        || descriptor.revents & libc::POLLOUT == 0
        || descriptor.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0
    {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "managed readiness fd 3 is not writable",
        ));
    }
    Ok(())
}

fn wait_managed_ready_writable(fd: libc::c_int, deadline: Instant) -> io::Result<()> {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "managed readiness publication deadline elapsed",
            ));
        }
        let timeout_ms = remaining.as_millis().clamp(1, i32::MAX as u128) as i32;
        let mut descriptor = libc::pollfd {
            fd,
            events: libc::POLLOUT,
            revents: 0,
        };
        // SAFETY: descriptor points to one valid pollfd for the duration of poll.
        let ready = unsafe { libc::poll(&mut descriptor, 1, timeout_ms) };
        if ready == -1 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        if ready == 0 {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "managed readiness publication deadline elapsed",
            ));
        }
        if descriptor.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0 {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "managed readiness pipe is closed",
            ));
        }
        if descriptor.revents & libc::POLLOUT != 0 {
            return Ok(());
        }
    }
}

fn write_managed_ready_byte(fd: libc::c_int, deadline: Instant) -> io::Result<()> {
    let byte = b'R';
    loop {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "managed readiness publication deadline elapsed",
            ));
        }
        // SAFETY: byte points to one readable byte and fd is the owned,
        // validated, nonblocking readiness pipe writer.
        let written = unsafe { libc::write(fd, (&byte as *const u8).cast(), 1) };
        if written == 1 {
            return Ok(());
        }
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "managed readiness write returned no byte",
            ));
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if error.kind() == io::ErrorKind::WouldBlock {
            wait_managed_ready_writable(fd, deadline)?;
            continue;
        }
        return Err(error);
    }
}

pub(crate) fn signal_managed_ready(ready: Option<std::fs::File>) -> io::Result<()> {
    let Some(ready) = ready else {
        return Ok(());
    };
    let fd = ready.as_raw_fd();
    let deadline = Instant::now() + MANAGED_READY_PUBLICATION_TIMEOUT;
    wait_managed_ready_writable(fd, deadline)?;
    write_managed_ready_byte(fd, deadline)
}
