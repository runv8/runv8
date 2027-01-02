use std::collections::{HashMap, HashSet};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::control::serve_connection;
use super::room::Room;
use super::waiting::WorkerShared;
use super::worker::worker_loop;
use super::{AckWake, Host, Registry, SharedRegistry, SharedTerminalReceipts, command_queue};
use crate::adapters::logs::log_queue::LogQueue;
use crate::adapters::settings::{limits, times};
use crate::adapters::settings::startup::{
    StartupOptions, prepare_managed_listeners, prepare_managed_ready_fd, signal_managed_ready,
};
use crate::adapters::v8::worker::{UsageBoard, initialize_v8};
use crate::driver::net;

// How long a Host that a Manager started waits for the two connections, from
// shortly before its READY. The Manager connects within its startup budget (5 s
// at most) or not at all, and nothing else may know of a Host it left
// unconnected.
const MANAGER_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

fn bind_socket(path: &Path) -> io::Result<UnixListener> {
    use std::os::unix::ffi::OsStrExt;
    if path.as_os_str().as_bytes().len() > 107 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Unix socket path exceeds Linux sun_path limit",
        ));
    }
    if path.exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "refusing to replace an existing socket path",
        ));
    }
    let listener = UnixListener::bind(path)?;
    if let Err(error) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)) {
        let _ = std::fs::remove_file(path);
        return Err(error);
    }
    Ok(listener)
}

// Takes one connection from a blocking listener, so the stream is blocking too.
// With a deadline it fails with TimedOut once that has passed and none is
// waiting; one that is waiting then is still taken.
fn accept_by(listener: &UnixListener, deadline: Option<Instant>) -> io::Result<UnixStream> {
    while let Some(deadline) = deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        // Rounded up, so that the last wait does not spin.
        let millis = i32::try_from(remaining.as_nanos().div_ceil(1_000_000)).unwrap_or(i32::MAX);
        let mut descriptor = libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `descriptor` is one initialized pollfd and poll does not retain it.
        match unsafe { libc::poll(&mut descriptor, 1, millis) } {
            -1 => {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted {
                    return Err(error);
                }
            }
            0 if remaining.is_zero() => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "host connection deadline elapsed",
                ));
            }
            0 => {}
            _ => break,
        }
    }
    Ok(listener.accept()?.0)
}

fn accept_one(
    listener: UnixListener,
    deadline: Option<Instant>,
    control_connection: bool,
    host: Arc<Host>,
) -> io::Result<()> {
    let stream = accept_by(&listener, deadline)?;
    serve_connection(stream, control_connection, host)
}

struct SocketPaths(PathBuf, PathBuf);

impl Drop for SocketPaths {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        let _ = std::fs::remove_file(&self.1);
    }
}

pub(super) fn run_managed(options: StartupOptions, log: &crate::adapters::logs::diag_log::Writer) -> io::Result<()> {
    use crate::adapters::logs::diag_log::Event;
    log.emit(Event::Start);
    net::prepare()?;
    let control_path = options.control_path.clone();
    let invoke_path = options.invoke_path.clone();
    let inherited = if options.managed_listeners {
        Some(prepare_managed_listeners(&control_path, &invoke_path, options.managed_listener_fds)?)
    } else {
        None
    };
    let managed_ready = prepare_managed_ready_fd(options.managed_ready_fd)?;
    let (control_listener, invoke_listener, _socket_paths) =
        if let Some((control, invoke)) = inherited {
            (control, invoke, None)
        } else {
            let control = bind_socket(&control_path)?;
            let invoke = match bind_socket(&invoke_path) {
                Ok(listener) => listener,
                Err(error) => {
                    drop(control);
                    let _ = std::fs::remove_file(&control_path);
                    return Err(error);
                }
            };
            (
                control,
                invoke,
                Some(SocketPaths(control_path, invoke_path)),
            )
        };
    initialize_v8();
    crate::driver::deadline::DeadlineRegistry::initialize()?;
    let logs = Arc::new(LogQueue::new());
    let terminal_receipts: SharedTerminalReceipts = Arc::new(Mutex::new(HashMap::new()));
    log.report_host_summary();
    let registry: SharedRegistry = Arc::new(Mutex::new(Registry {
        tasks: HashMap::new(),
        next_worker: 0,
        next_control_operation_id: 0,
        pending_owner_operations: HashSet::new(),
    }));
    let diagnostics = log.emitter();
    log.install_worker_panic_hook();
    let invoke_queues = Host::new_invoke_queues(options.worker_count, Some(diagnostics.counters()));
    let destroy_lanes = Host::new_destroy_lanes(options.worker_count);
    let ack_wake = Arc::new(AckWake::default());
    let mut workers = Vec::with_capacity(options.worker_count);
    let usage = UsageBoard::default();
    let mut worker_threads: Vec<JoinHandle<()>> = Vec::with_capacity(options.worker_count);
    let (worker_ready_sender, worker_ready_receiver) = mpsc::sync_channel(options.worker_count);
    // Given to the workers once the Host is made.
    let shared_host = Arc::new(OnceLock::new());
    let answer_room = Room::new(options.rooms.answer);
    limits::set_fetch_limits(options.fetch);
    limits::set_binding_limits(options.bindings);
    times::set(options.times);
    for worker_id in 0..options.worker_count {
        let (sender, receiver) = command_queue::channel();
        let shared = WorkerShared {
            worker_id: worker_id as u16,
            registry: Arc::clone(&registry),
            invoke_queue: Arc::clone(&invoke_queues[worker_id]),
            terminal_receipts: Arc::clone(&terminal_receipts),
            destroy_lane: Arc::clone(&destroy_lanes[worker_id]),
            log_sink: Arc::clone(&logs),
            host: Arc::clone(&shared_host),
            answer_room: Arc::clone(&answer_room),
        };
        let worker_ack_wake = Arc::clone(&ack_wake);
        let worker_diagnostics = diagnostics.clone();
        let worker_usage = usage.clone();
        let worker_ready = worker_ready_sender.clone();
        match thread::Builder::new()
            .name(format!("runv8-worker-{worker_id}"))
            .spawn(move || {
                worker_loop(
                    shared,
                    receiver,
                    worker_ack_wake,
                    worker_usage,
                    Some(worker_diagnostics),
                    worker_ready,
                )
            }) {
            Ok(handle) => {
                workers.push(sender);
                worker_threads.push(handle);
            }
            Err(error) => {
                drop(sender);
                drop(workers);
                for worker_thread in worker_threads {
                    let _ = worker_thread.join();
                }
                return Err(error);
            }
        }
    }
    drop(worker_ready_sender);
    for _ in 0..options.worker_count {
        if worker_ready_receiver.recv().is_err() {
            drop(workers);
            for worker_thread in worker_threads {
                let _ = worker_thread.join();
            }
            return Err(io::Error::other("V8 worker failed to initialize"));
        }
    }
    let mut host = Host::new_shared(
        workers,
        usage,
        logs,
        terminal_receipts,
        registry,
        invoke_queues,
        destroy_lanes,
        ack_wake,
        options.rooms,
        options.invoke_response_bytes,
    );
    host.diagnostics = Some(diagnostics);
    let host = Arc::new(host);
    let _ = shared_host.set(Arc::downgrade(&host));

    // Only a Host that a Manager started (it asks for READY) gives up on a
    // connection that does not come; one started by hand waits for it.
    let connect_by = options
        .managed_ready_fd
        .then(|| Instant::now() + MANAGER_CONNECT_TIMEOUT);
    let control_host = Arc::clone(&host);
    let control_thread = thread::Builder::new()
        .name("runv8-control-reader".to_owned())
        .spawn(move || accept_one(control_listener, connect_by, true, control_host))?;
    let invoke_host = Arc::clone(&host);
    let invoke_thread = thread::Builder::new()
        .name("runv8-invoke-reader".to_owned())
        .spawn(move || accept_one(invoke_listener, connect_by, false, invoke_host))?;

    signal_managed_ready(managed_ready)?;
    log.emit(Event::Ready);

    let control_result = control_thread
        .join()
        .map_err(|_| io::Error::other("control connection thread panicked"))
        .and_then(|result| result);
    let invoke_result = invoke_thread
        .join()
        .map_err(|_| io::Error::other("invoke connection thread panicked"))
        .and_then(|result| result);
    drop(host);
    let worker_result = worker_threads.into_iter().try_for_each(|worker_thread| {
        worker_thread
            .join()
            .map_err(|_| io::Error::other("worker thread panicked"))
    });
    control_result?;
    invoke_result?;
    worker_result
}
