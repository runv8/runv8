//! The Host's network: the requests it accepts itself (`adapters/http/front.rs`) and, of Workers modules,
//! the outbound `fetch()` and the `get()` of a binding, which asks the Manager for a file.
//!
//! One thread per Host does all of it, so that neither it nor a worker ever waits for a peer.
//! Workers give it commands; it gives each worker the results in an inbox of its own. It talks to
//! the Manager over one `SOCK_SEQPACKET` socket, the road, that the Manager passes on the invoke
//! connection. The thread is in `driver/net/tokio.rs`.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use ::tokio::sync::mpsc;

use crate::TaskKey;
use crate::adapters::settings::times;
use crate::driver::host_runtime::front::FrontHost;
use crate::driver::host_runtime::room::{Hold, Room};

use crate::adapters::network::{pool, workerd_tls};
use crate::adapters::road::set_nonblocking;
use crate::adapters::settings::limits::{Sizes, binding_limits, fetch_limits};

pub(crate) mod tokio;

/// The header lines a request of `fetch()` and its response may have, beside the one `fetch()`
/// adds: those of the requests the Host accepts, so that one of them can be passed on.
pub(crate) use crate::adapters::http::front::MAX_HEADERS;

/// A `fetch()` under way, without its head and body: 18 KiB of its own, and what its connection has
/// only while it is used, a piece of a body 16 and, with TLS, what is not yet read of it 16.
const FETCH_BYTES: usize = (18 + 16) << 10;
const FETCH_TLS_BYTES: usize = 16 << 10;
/// The most of a request that waits to be sent: in the kernel, and before it in rustls.
const KERNEL_UNSENT: usize = 16 << 10;
pub(crate) const TLS_UNSENT: usize = 64 << 10;
/// A connection to a peer for as long as it is open: an idle one 18 KiB (measured without TLS: 26,
/// 8 of them for reads), what hyper reserves for its reads 32 and, with TLS, a frame's buffer 16.
pub(crate) const CONNECTION_BYTES: usize = (18 + 32) << 10;
pub(crate) const CONNECTION_TLS_BYTES: usize = 16 << 10;

/// Sees to what the network needs, before the Host says it is ready: one that cannot have it does
/// not start. Later, its tasks would go with it.
pub(crate) fn prepare() -> io::Result<()> {
    raise_descriptor_limit().inspect_err(|error| eprintln!("runv8-host: cannot start: {error}"))
}

/// A request as the net thread takes it.
pub(crate) struct Outbound {
    pub(crate) method: String,
    /// Whether the URL is `https:`.
    pub(crate) tls: bool,
    /// The `Host` header: the name in lower case, and the port unless it is the scheme's.
    pub(crate) authority: String,
    /// The path and query, starting with `/`.
    pub(crate) path: String,
    /// Names in lower case, sorted.
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Option<Vec<u8>>,
}

/// What a head takes: its bytes as they are sent, twice, and for each line a row of a map, which
/// can have room for twice as many.
fn head_bytes(sent: usize, lines: usize) -> usize {
    sent * 2 + lines * 256
}

impl Outbound {
    /// What a `fetch()` of it takes of the room as it is made.
    fn bytes(&self) -> usize {
        let fields: usize = self
            .headers
            .iter()
            .map(|(name, value)| name.capacity() + value.capacity() + 4)
            .sum();
        // The request line and `Host` are beside the headers.
        let line = self.method.capacity() + self.path.capacity() + self.authority.capacity() + 20;
        let body = self.body.as_ref().map_or(0, Vec::capacity);
        let sent = line + fields + body;
        let mut used = FETCH_BYTES + sent.min(KERNEL_UNSENT);
        if self.tls {
            used += FETCH_TLS_BYTES + sent.min(TLS_UNSENT);
        }
        // Twice: while it waits for its response it is also kept to be sent again.
        used + 2 * head_bytes(line + fields, self.headers.len() + 2) + body
    }
}

pub(crate) struct Event {
    pub(crate) key: TaskKey,
    /// The task's isolate, its call and the request.
    pub(crate) serial: u64,
    pub(crate) call: u64,
    pub(crate) id: u64,
    pub(crate) at: Instant,
    pub(crate) kind: EventKind,
    /// The original call may end while its result is still in the worker's inbox.
    ended: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    /// What its request holds of the room, held while this is.
    _room: Arc<Hold>,
}

impl Event {
    pub(crate) fn cancelled(&self) -> bool {
        self.ended.load(Ordering::Acquire) || self.cancelled.load(Ordering::Acquire)
    }
}

pub(crate) enum EventKind {
    Head {
        status: u16,
        reason: Vec<u8>,
        headers: Vec<(String, Vec<u8>)>,
    },
    Body(Vec<u8>),
    /// What a `get()` read: None when there is no such file.
    File(Option<Vec<u8>>),
    Failed(&'static str),
}

const FAILED_RESOLVE: &str = "fetch failed: the name could not be resolved";
const FAILED_CONNECT: &str = "fetch failed: the connection could not be made";
const FAILED_NETWORK: &str = "fetch failed: the network of the Pod is not available";
const FAILED_REQUEST: &str = "fetch failed: the connection ended before a response";
const FAILED_HTTP: &str = "fetch failed: the response is not valid HTTP";
const FAILED_CUT: &str = "fetch failed: the response was cut short";
const FAILED_MANAGER: &str = "fetch failed: the Manager is not reachable";
pub(crate) const FAILED_NO_ROOM: &str = "fetch failed: the Host has no room for it";
const FAILED_DESCRIPTOR: &str = "fetch failed: the Host could not receive the connection";

const READ_MANAGER: &str = "get failed: the Manager is not reachable";
const READ_NO_ROOM: &str = "get failed: the Host has no room for it";
const READ_DESCRIPTOR: &str = "get failed: the Host could not receive the file";
const READ_FAILED: &str = "get failed: the file could not be read";

/// Why a `get()` past its time failed, with that time: in seconds where it is whole ones.
fn read_timed_out() -> &'static str {
    static TEXT: OnceLock<String> = OnceLock::new();
    TEXT.get_or_init(|| {
        let time = times::get().fetch_get_time;
        let (count, unit) = if time.subsec_millis() == 0 {
            (u128::from(time.as_secs()), "second")
        } else {
            (time.as_millis(), "millisecond")
        };
        let plural = if count == 1 { "" } else { "s" };
        format!("get failed: no answer within {count} {unit}{plural}")
    })
}

/// Why a response's body past its limit failed.
fn failed_too_large() -> &'static str {
    static TEXT: OnceLock<String> = OnceLock::new();
    TEXT.get_or_init(|| {
        let (count, unit) = byte_amount(fetch_limits().response_body);
        format!("fetch failed: the response body is larger than {count} {unit}")
    })
}

/// Why a received binding file past its size limit failed.
fn read_too_large() -> &'static str {
    static TEXT: OnceLock<String> = OnceLock::new();
    TEXT.get_or_init(|| {
        let (count, unit) = byte_amount(binding_limits().file_bytes);
        format!("get failed: the file is larger than {count} {unit}")
    })
}

fn byte_amount(bytes: usize) -> (usize, &'static str) {
    if bytes.is_multiple_of(1 << 20) {
        (bytes >> 20, "MiB")
    } else if bytes.is_multiple_of(1 << 10) {
        (bytes >> 10, "KiB")
    } else {
        (bytes, "bytes")
    }
}

/// Why the Manager made no connection, by the number it says.
fn failure(kind: u8) -> &'static str {
    match kind {
        1 => FAILED_RESOLVE,
        2 => FAILED_CONNECT,
        3 => FAILED_NETWORK,
        _ => FAILED_REQUEST,
    }
}

/// The file a `get()` asks for. `workers.js` has checked the key.
pub(crate) struct FileRead {
    /// The binding's name.
    pub(crate) binding: String,
    pub(crate) key: String,
}

enum Command {
    Start {
        owner: Owner,
        request: Box<Outbound>,
    },
    Read {
        owner: Owner,
        file: FileRead,
    },
    Cancel {
        serial: u64,
        call: u64,
        id: u64,
    },
    EndCall {
        serial: u64,
        call: u64,
    },
}

/// What the Host asks of the net thread. It goes by a channel that is there from the Host's
/// start, apart from the workers' commands, and a task of its own on the net thread takes it.
pub(crate) enum Ask {
    /// The Manager's Check: whether a call the Host accepted itself is owed its worker's reply
    /// `grace` past its entry deadline. `answer` is told.
    Check {
        grace: Duration,
        answer: Box<dyn FnOnce(bool) + Send>,
    },
    /// The Host is shut: nothing more is accepted on the sockets it was passed.
    Drain,
}

pub(crate) type AskSender = mpsc::UnboundedSender<Ask>;
pub(crate) type AskReceiver = mpsc::UnboundedReceiver<Ask>;

/// The channel of the Host's asks. What is asked before the net thread serves waits for it.
pub(crate) fn asks() -> (AskSender, AskReceiver) {
    mpsc::unbounded_channel()
}

/// Whose a request is.
pub(crate) struct Owner {
    key: TaskKey,
    serial: u64,
    call: u64,
    id: u64,
    worker: u16,
    /// Set by the worker as the call ends, and before the call is answered. Nothing more is told
    /// of the request then. One not begun by then is not begun. One under way, its wait for a
    /// connection and its retries with it, is stopped when the net thread takes the end of the
    /// call or of the task.
    ended: Arc<AtomicBool>,
    /// Set by the worker when this request is cancelled, before telling the net thread.
    cancelled: Arc<AtomicBool>,
    /// What the task holds of the room.
    held: Arc<AtomicUsize>,
    /// What this request holds of it: given back once neither this, its body nor a result of it
    /// is left.
    room: Arc<Hold>,
    /// What it fails with when the road is lost.
    unreachable: &'static str,
}

impl Owner {
    pub(crate) fn stopped(&self) -> bool {
        self.ended.load(Ordering::Acquire) || self.cancelled.load(Ordering::Acquire)
    }

    pub(crate) fn check_fetch(&self) -> Result<(), &'static str> {
        if self.stopped() {
            return Err(FAILED_REQUEST);
        }
        Ok(())
    }

    pub(crate) fn held(&self) -> &Arc<AtomicUsize> {
        &self.held
    }
}

struct Net {
    commands: mpsc::UnboundedSender<Command>,
    inboxes: Vec<Mutex<VecDeque<Event>>>,
    /// The room of `fetch()`, of all tasks.
    room: Arc<Room>,
    /// Their connections between requests.
    idle: Arc<pool::Idle>,
}

static NET: OnceLock<Arc<Net>> = OnceLock::new();

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Net {
    fn send(&self, command: Command) {
        // It fails only once the net thread's runtime is gone, which is with the process.
        let _ = self.commands.send(command);
    }
}

/// Takes the road the Manager passed and starts the net thread. `waker` tells a worker that
/// its inbox has something; `asked` is where the Host's asks come.
pub(crate) fn open(
    road: OwnedFd,
    workers: usize,
    front: FrontHost,
    sizes: Sizes,
    waker: Box<dyn Fn(u16) + Send>,
    asked: AskReceiver,
) {
    let counters = front.counters();
    if NET.get().is_some() {
        return;
    }
    if let Some(log) = front.diagnostics() {
        workerd_tls::log_to(log);
    }
    let start = || -> io::Result<()> {
        let front = (front, sizes.waiting);
        set_nonblocking(road.as_raw_fd())?;
        let (commands, queued) = mpsc::unbounded_channel();
        let room = Room::new(sizes.fetch);
        if let Some(counters) = &counters {
            counters.fetch_room(Arc::clone(&room));
        }
        let idle = Arc::new(pool::Idle::default());
        let closed_for_room = Arc::clone(&idle);
        room.give_back_with(move |task| closed_for_room.close_one(task));
        let net = Arc::new(Net {
            commands,
            inboxes: (0..workers).map(|_| Mutex::default()).collect(),
            room,
            idle,
        });
        let published = tokio::start(Arc::clone(&net), queued, asked, road, waker, front)?;
        // Before the thread says "ready": a request the Host accepts may fetch(), which needs
        // `NET`. And before this thread reads the Manager's next frame, an Invoke among them.
        let _ = NET.set(net);
        let _ = published.send(());
        Ok(())
    };
    if let Err(error) = start() {
        eprintln!("runv8-host: the road to the Manager is not served: {error}");
    }
}

/// The descriptors a Host must be able to hold.
const DESCRIPTORS: libc::rlim_t = 524_288;

/// Every connection is a descriptor: raises the soft limit to the hard one, and fails
/// when that leaves it below `DESCRIPTORS`.
fn raise_descriptor_limit() -> io::Result<()> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is writable for the call.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if limit.rlim_cur < limit.rlim_max {
        let raised = libc::rlimit {
            rlim_cur: limit.rlim_max,
            rlim_max: limit.rlim_max,
        };
        // SAFETY: `raised` is readable for the call.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raised) } == 0 {
            limit = raised;
        }
    }
    if limit.rlim_cur < DESCRIPTORS {
        return Err(io::Error::other(format!(
            "the limit of open descriptors is {}, and a Host needs {DESCRIPTORS}",
            limit.rlim_cur
        )));
    }
    Ok(())
}

pub(crate) struct Arrival {
    pub(crate) key: TaskKey,
    serial: u64,
    pub(crate) call: u64,
    pub(crate) at: Instant,
}

/// The oldest live result and the time at which the worker looked for it.
/// Producers timestamp results under the same lock, so the worker can compare this view
/// of the inbox with the timers that were due at that instant.
pub(crate) fn oldest(worker: u16) -> (Instant, Option<Arrival>) {
    let Some(inbox) = NET
        .get()
        .and_then(|net| net.inboxes.get(usize::from(worker)))
    else {
        return (Instant::now(), None);
    };
    let mut discarded = Vec::new();
    let snapshot = {
        let mut inbox = lock(inbox);
        while inbox.front().is_some_and(Event::cancelled) {
            discarded.extend(inbox.pop_front());
        }
        let arrival = inbox.front().map(|event| Arrival {
            key: event.key.clone(),
            serial: event.serial,
            call: event.call,
            at: event.at,
        });
        (Instant::now(), arrival)
    };
    drop(discarded);
    snapshot
}

/// Takes the selected call's results before its isolate's next abort timeout, in inbox order.
/// Results appended since selection are subject to the same cutoff.
pub(crate) fn take_call(worker: u16, arrival: &Arrival, before: Option<Instant>) -> Vec<Event> {
    let Some(inbox) = NET
        .get()
        .and_then(|net| net.inboxes.get(usize::from(worker)))
    else {
        return Vec::new();
    };
    let mut taken = Vec::new();
    let mut discarded = Vec::new();
    {
        let mut inbox = lock(inbox);
        let mut kept = VecDeque::with_capacity(inbox.len());
        for event in inbox.drain(..) {
            if event.cancelled() {
                discarded.push(event);
            } else if event.serial == arrival.serial
                && event.call == arrival.call
                && before.is_none_or(|cutoff| event.at < cutoff)
            {
                taken.push(event);
            } else {
                kept.push_back(event);
            }
        }
        *inbox = kept;
    }
    drop(discarded);
    taken
}

/// Drops what waits for a worker that has no waiting call.
pub(crate) fn discard(worker: u16) {
    if let Some(inbox) = NET
        .get()
        .and_then(|net| net.inboxes.get(usize::from(worker)))
    {
        let discarded = std::mem::take(&mut *lock(inbox));
        drop(discarded);
    }
}

/// What the requests of one isolate go through. It lives on the isolate's worker.
pub(crate) struct TaskFetches {
    key: TaskKey,
    serial: u64,
    worker: u16,
    /// What the task holds of the room of `fetch()`, its connections with it.
    held: Arc<AtomicUsize>,
    state: RefCell<TaskState>,
}

#[derive(Default)]
struct TaskState {
    last_id: u64,
    /// The calls that made a request and have not ended.
    calls: HashMap<u64, CallRequests>,
}

#[derive(Default)]
struct CallRequests {
    ended: Arc<AtomicBool>,
    /// Includes requests whose last result has yet to be applied by the worker.
    marks: HashMap<u64, Arc<AtomicBool>>,
}

impl TaskFetches {
    pub(crate) fn new(key: TaskKey, worker: u16) -> Self {
        static SERIALS: AtomicU64 = AtomicU64::new(1);
        Self {
            key,
            serial: SERIALS.fetch_add(1, Ordering::Relaxed),
            worker,
            held: Arc::default(),
            state: RefCell::default(),
        }
    }

    /// Gives a request to the net thread; the number its results carry. `in_time` is asked once
    /// there is room for it. If it refuses, this returns `Ok(None)` and sends nothing.
    pub(crate) fn start(
        &self,
        call: u64,
        request: Outbound,
        in_time: impl FnOnce() -> bool,
    ) -> Result<Option<u64>, &'static str> {
        let bytes = request.bytes();
        let errors = (FAILED_MANAGER, FAILED_NO_ROOM);
        self.give(call, bytes, errors, in_time, |owner| Command::Start {
            owner,
            request: Box::new(request),
        })
    }

    /// `start` for a `get()`, whose result carries a number of the same sequence.
    pub(crate) fn read(
        &self,
        call: u64,
        file: FileRead,
        in_time: impl FnOnce() -> bool,
    ) -> Result<Option<u64>, &'static str> {
        let bytes = binding_limits()
            .read_overhead
            .checked_add(file.binding.len() + file.key.len())
            .ok_or(READ_NO_ROOM)?;
        let errors = (READ_MANAGER, READ_NO_ROOM);
        self.give(call, bytes, errors, in_time, |owner| Command::Read {
            owner,
            file,
        })
    }

    /// Takes `bytes` of the room for a request of the call and gives it to the net thread.
    /// `unreachable` and `no_room` are what it fails with for want of the road or of room.
    fn give(
        &self,
        call: u64,
        bytes: usize,
        (unreachable, no_room): (&'static str, &'static str),
        in_time: impl FnOnce() -> bool,
        command: impl FnOnce(Owner) -> Command,
    ) -> Result<Option<u64>, &'static str> {
        let net = NET.get().ok_or(unreachable)?;
        let room = net.room.hold(&self.held, bytes).ok_or(no_room)?;
        if !in_time() {
            return Ok(None);
        }
        let mut state = self.state.borrow_mut();
        state.last_id += 1;
        let id = state.last_id;
        let requests = state.calls.entry(call).or_default();
        let cancelled = Arc::new(AtomicBool::new(false));
        requests.marks.insert(id, Arc::clone(&cancelled));
        net.send(command(Owner {
            key: self.key.clone(),
            serial: self.serial,
            call,
            id,
            worker: self.worker,
            ended: Arc::clone(&requests.ended),
            cancelled,
            held: Arc::clone(&self.held),
            room: Arc::new(room),
            unreachable,
        }));
        Ok(Some(id))
    }

    /// Stops this request and suppresses its results, even if the net thread already sent them.
    pub(crate) fn cancel(&self, call: u64, id: u64) {
        let Some(cancelled) = self.remove_request(call, id) else {
            return;
        };
        cancelled.store(true, Ordering::Release);
        if let Some(net) = NET.get() {
            net.send(Command::Cancel {
                serial: self.serial,
                call,
                id,
            });
        }
    }

    /// No later result needs this mark once the worker has applied the request's last one.
    pub(crate) fn received(&self, event: &Event) {
        if event.serial == self.serial && !matches!(event.kind, EventKind::Head { .. }) {
            let _ = self.remove_request(event.call, event.id);
        }
    }

    fn remove_request(&self, call: u64, id: u64) -> Option<Arc<AtomicBool>> {
        self.state
            .borrow_mut()
            .calls
            .get_mut(&call)?
            .marks
            .remove(&id)
    }

    /// Marks every call of the task ended, for a task whose calls are answered before its
    /// isolate goes. The net thread is told as the isolate goes.
    pub(crate) fn end_all(&self) {
        for call in self.state.borrow().calls.values() {
            call.ended.store(true, Ordering::Release);
        }
    }

    /// The call is over: what is left of its requests is dropped.
    pub(crate) fn end_call(&self, call: u64) {
        let Some(requests) = self.state.borrow_mut().calls.remove(&call) else {
            return;
        };
        requests.ended.store(true, Ordering::Release);
        if let Some(net) = NET.get() {
            net.send(Command::EndCall {
                serial: self.serial,
                call,
            });
        }
    }
}

impl Drop for TaskFetches {
    fn drop(&mut self) {
        let calls: Vec<u64> = self.state.get_mut().calls.keys().copied().collect();
        for call in calls {
            self.end_call(call);
        }
        // After every call is marked ended, so that none of its requests leaves one more.
        if let Some(net) = NET.get() {
            net.idle.close_all(&self.held);
        }
    }
}

pub(crate) fn is_token(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

// ---- what JavaScript gives ----

/// The url, method and headers of a request may hold this much, 4 bytes a header included: room
/// for what Workers take, a URL of 16 KB and 128 KB of headers.
pub(crate) const MAX_REQUEST_HEAD: usize = 144 << 10;
pub(crate) const HEAD_TOO_LARGE: &str =
    "fetch() got a URL and headers that are larger than 144 KiB, or more than 1,024 header lines";
/// The most bytes the name of a request's header may have: what `http::HeaderName` takes.
const MAX_HEADER_NAME: usize = u16::MAX as usize;
const HEADER_NAME_TOO_LONG: &str = "fetch() got a header name longer than 65,535 bytes";
/// The most bytes the path and query of a request, as they are sent, may have: what `http::Uri`
/// takes.
const MAX_TARGET: usize = u16::MAX as usize - 1;
const TARGET_TOO_LONG: &str =
    "fetch() got a URL that is too long: its path and query, percent-encoded, are over 65,534 bytes";
/// The header `fetch()` adds (`workers.js`, which takes the module's own out). It counts toward
/// neither limit of the module's.
pub(crate) const ADDED_HEADER: &str = "accept-encoding";
pub(crate) const MAX_REQUEST_BODY: usize = 512 << 10;

/// Reads an absolute `http://` or `https://` URL: whether it is the latter, the `Host` header
/// and the path.
fn parse_url(url: &str) -> Result<(bool, String, String), &'static str> {
    let url = url.trim_matches(|c: char| c <= ' ');
    let after = |scheme: &str| {
        url.get(..scheme.len())
            .filter(|start| start.eq_ignore_ascii_case(scheme))
            .and_then(|_| url.get(scheme.len()..))
    };
    let (tls, rest) = if let Some(rest) = after("http://") {
        (false, rest)
    } else if let Some(rest) = after("https://") {
        (true, rest)
    } else {
        return Err("fetch() supports only absolute http:// and https:// URLs");
    };
    let default_port = if tls { 443 } else { 80 };
    let rest = rest.split('#').next().unwrap_or_default();
    let end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, path) = rest.split_at(end);
    if authority.contains('@') {
        return Err("fetch() does not take a URL with credentials");
    }
    if authority.starts_with('[') {
        return Err("fetch() does not support IPv6 addresses yet");
    }
    let (host, port) = match authority.split_once(':') {
        Some((host, "")) => (host, default_port),
        Some((host, port)) => (
            host,
            port.parse::<u16>()
                .ok()
                .filter(|_| port.bytes().all(|byte| byte.is_ascii_digit()))
                .ok_or("fetch() got a URL with a port that is not a number up to 65535")?,
        ),
        None => (authority, default_port),
    };
    if host.is_empty()
        || host.len() > 253
        || !host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b".-_".contains(&byte))
    {
        return Err("fetch() does not support this host name");
    }
    let host = host.to_ascii_lowercase();
    let authority = if port == default_port {
        host.clone()
    } else {
        format!("{host}:{port}")
    };
    let mut encoded = String::with_capacity(path.len() + 1);
    if !path.starts_with('/') {
        encoded.push('/');
    }
    for byte in path.bytes() {
        if byte <= 0x20 || byte >= 0x7f || b"\"<>`{}".contains(&byte) {
            encoded.push_str(&format!("%{byte:02X}"));
        } else {
            encoded.push(char::from(byte));
        }
    }
    if encoded.len() > MAX_TARGET {
        return Err(TARGET_TOO_LONG);
    }
    Ok((tls, authority, encoded))
}

/// A request from what `fetch()` was given; the method and the names have been checked.
pub(crate) fn outbound(
    method: String,
    url: &str,
    headers: Vec<(String, String)>,
    body: Option<Vec<u8>>,
) -> Result<Outbound, &'static str> {
    let (tls, authority, path) = checked_outbound(&method, url, &headers)?;
    Ok(Outbound {
        method,
        tls,
        authority,
        path,
        headers,
        body,
    })
}

/// Checks a request before it may have a place in the worker's queue.
pub(crate) fn validate_outbound(
    method: &str,
    url: &str,
    headers: &[(String, String)],
) -> Result<(), &'static str> {
    checked_outbound(method, url, headers).map(|_| ())
}

fn checked_outbound(
    method: &str,
    url: &str,
    headers: &[(String, String)],
) -> Result<(bool, String, String), &'static str> {
    let (lines, size) = headers
        .iter()
        .filter(|(name, _)| name != ADDED_HEADER)
        .fold((0, 0), |(lines, size), (name, value)| {
            (lines + 1, size + name.len() + value.len() + 4)
        });
    if url.len() + method.len() + size > MAX_REQUEST_HEAD || lines > MAX_HEADERS {
        return Err(HEAD_TOO_LARGE);
    }
    if headers.iter().any(|(_, value)| {
        value
            .bytes()
            .any(|byte| (byte < 0x20 && byte != b'\t') || byte == 0x7f)
    }) {
        return Err("fetch() got an invalid header value");
    }
    let target = parse_url(url)?;
    if headers.iter().any(|(name, _)| name.len() > MAX_HEADER_NAME) {
        return Err(HEADER_NAME_TOO_LONG);
    }
    Ok(target)
}
