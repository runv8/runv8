//! The net thread. The Manager connects a TCP socket in the Pod's network namespace and passes
//! it, and `hyper` speaks HTTP/1.1 on it (`host/src/adapters/network/pool.rs`). For a `get()`
//! it passes a memfd that holds the file. The thread runs a `current_thread` runtime; each
//! request is a task on it, aborted when it is cancelled or its call ends. The wait for a file's
//! answer is a second task, which nothing aborts (`ask_file`).

use std::cell::Cell;
use std::collections::BTreeMap;
use std::error::Error as _;
use std::future::Future;
use std::os::unix::fs::FileExt as _;
use std::rc::Rc;

use ::tokio::io::unix::AsyncFd;
use ::tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use ::tokio::task::coop::consume_budget;
use ::tokio::task::{AbortHandle, LocalSet, spawn_local};
use ::tokio::time::{Instant as TimerInstant, timeout, timeout_at};
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Bytes, Incoming};
use hyper::header::{self, HeaderName, HeaderValue};
use hyper::http::uri::PathAndQuery;

use super::*;
use crate::adapters::http::front::{Closed, Front, Said};
use crate::adapters::network::pool::{Connection, Destination, Request};
use crate::adapters::network::workerd::{reason, send};
use crate::adapters::network::workerd_tls::set_roots;
use crate::adapters::road::*;
use crate::driver::host_runtime::room::Hold;

/// A response's head may hold this much, as Workers take 128 KB of response headers.
pub(crate) const MAX_HEAD: usize = 128 << 10;
/// What the kernel takes of a request beyond what it has sent. The rest waits in the process.
const NOTSENT_LOWAT: libc::c_int = 16 << 10;

type Waker = Box<dyn Fn(u16) + Send>;

/// Starts the net thread. What can fail does so here, where the road is still dropped with it.
/// It accepts, for `front`, the requests of the Pods whose sockets the Manager passes; with
/// `front` goes what the connections that wait may weigh.
///
/// The thread serves only once told on what is returned: what it says on the road lets requests
/// in, so the caller first publishes what their `fetch()` goes through.
pub(super) fn start(
    net: Arc<Net>,
    commands: mpsc::UnboundedReceiver<Command>,
    asked: AskReceiver,
    road: OwnedFd,
    waker: Waker,
    front: (FrontHost, usize),
) -> io::Result<std::sync::mpsc::Sender<()>> {
    let file_request_bytes = binding_limits()
        .road_request_bytes
        .min(socket_packet_bytes(road.as_raw_fd())?);
    let runtime = ::tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()?;
    let road = {
        let _inside = runtime.enter();
        AsyncFd::new(road)?
    };
    let (published, publication) = std::sync::mpsc::channel();
    thread::Builder::new()
        .name("runv8-net".to_owned())
        .spawn(move || {
            if publication.recv().is_ok() {
                let served = serve(net, waker, commands, asked, road, file_request_bytes, front);
                LocalSet::new().block_on(&runtime, served);
            }
        })?;
    Ok(published)
}

fn socket_packet_bytes(fd: RawFd) -> io::Result<usize> {
    let mut send_buffer: libc::c_int = 0;
    let mut length = size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: both outputs are writable for the lengths passed; the caller owns the socket.
    let result = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            (&raw mut send_buffer).cast(),
            &mut length,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    // Linux net/unix/af_unix.c uses unix_dgram_sendmsg for UNIX SOCK_SEQPACKET writes,
    // and there rejects payloads longer than sk_sndbuf minus 32 bytes.
    Ok(usize::try_from(send_buffer)
        .unwrap_or_default()
        .saturating_sub(32))
}

// ---- the road ----

type Answer = Result<OwnedFd, Unanswered>;

/// Why an ask brought no descriptor.
#[derive(Clone, Copy)]
enum Unanswered {
    /// The Manager said `N`, with this argument.
    Refused(u8),
    /// The kernel could not give this process the descriptor the Manager sent.
    Lost,
    /// The socket rejected the length of an F packet.
    FilePacketTooLarge,
    /// The road ended.
    Road,
}

impl Unanswered {
    /// What a `fetch()` that asked for a connection fails with.
    fn of_connect(self) -> &'static str {
        match self {
            Self::Refused(kind) => failure(kind),
            Self::Lost => FAILED_DESCRIPTOR,
            Self::FilePacketTooLarge => FAILED_REQUEST,
            Self::Road => FAILED_MANAGER,
        }
    }
}

/// A message of the road.
fn message(kind: u8, argument: u8, number: u64, body: &[u8]) -> Vec<u8> {
    let mut message = road_packet(kind, argument, number, body.len());
    message.extend_from_slice(body);
    message
}

/// The road as the connections use it: what goes out on it and who waits for an answer.
///
/// A write has no time of its own: the writer waits as long as the Manager does not read, until
/// the road ends. What can wait to be written is bounded by what is alive: the asks for a
/// connection by the attempts, those for a file by the read permits, the cancels by the asks written
/// and not answered, "ready" by one, and "listening" and "closed" by one of each for a socket
/// passed.
struct Road {
    file_request_bytes: usize,
    /// Wakes the writer: there is something to write.
    queued: Notify,
    waiting: Mutex<Waiting>,
}

struct Waiting {
    alive: bool,
    last: u64,
    /// By the number of an ask, for a connection or a file: where its answer goes.
    connects: HashMap<u64, oneshot::Sender<Answer>>,
    /// "ready", "listening", "closed" and the cancels, in the order said. They go ahead of the
    /// asks.
    said: VecDeque<Vec<u8>>,
    /// The asks that the socket has not taken, by their number.
    asks: BTreeMap<u64, Vec<u8>>,
}

impl Waiting {
    /// What goes out next.
    fn next(&self) -> Option<&Vec<u8>> {
        self.said.front().or_else(|| self.asks.values().next())
    }

    /// The socket has taken what `next` gave.
    fn written(&mut self) {
        if self.said.pop_front().is_none() {
            self.asks.pop_first();
        }
    }

    /// Lets go of an attempt nothing waits for any more: an ask not written is not made, and
    /// one written is cancelled. Whether there is a cancel to write.
    fn cancel(&mut self, number: u64) -> bool {
        if self.connects.remove(&number).is_none() || self.asks.remove(&number).is_some() {
            return false;
        }
        self.said.push_back(message(ROAD_CANCEL, 0, number, &[]));
        true
    }
}

/// A connection the Manager is asked for. Dropped before the answer, it is let go of.
struct Asked<'a> {
    road: &'a Road,
    number: u64,
}

impl Drop for Asked<'_> {
    fn drop(&mut self) {
        if lock(&self.road.waiting).cancel(self.number) {
            self.road.queued.notify_one();
        }
    }
}

impl Road {
    /// Says "ready", "listening" or "closed": on a road that has ended, to no one.
    fn say(&self, kind: u8, argument: u8, number: u64) {
        let mut waiting = lock(&self.waiting);
        if waiting.alive {
            waiting.said.push_back(message(kind, argument, number, &[]));
            self.queued.notify_one();
        }
    }

    /// Writes what goes out next, if anything does. What the socket does not take stays.
    fn write(&self, fd: RawFd) -> io::Result<()> {
        let mut waiting = lock(&self.waiting);
        let Some(next) = waiting.next() else {
            return Ok(());
        };
        match send_message(fd, next) {
            Ok(_) => waiting.written(),
            Err(error) if next[0] == ROAD_FILE && error.raw_os_error() == Some(libc::EMSGSIZE) => {
                // Only asks can contain F. Drop both entries before waking the reader.
                let sender = waiting
                    .asks
                    .pop_first()
                    .and_then(|(number, _)| waiting.connects.remove(&number));
                drop(waiting);
                if let Some(sender) = sender {
                    let _ = sender.send(Err(Unanswered::FilePacketTooLarge));
                }
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    fn alive(&self) -> bool {
        lock(&self.waiting).alive
    }

    /// Queues an ask: its number and where its answer comes. None on a road that has ended.
    fn ask(&self, mut packet: Vec<u8>) -> Option<(u64, oneshot::Receiver<Answer>)> {
        let (sender, receiver) = oneshot::channel();
        let number = {
            let mut waiting = lock(&self.waiting);
            // Looked at under the lock the sender goes in with: none is left once `lose` has run.
            if !waiting.alive {
                return None;
            }
            waiting.last += 1;
            let number = waiting.last;
            packet[ROAD_HEADER - size_of::<u64>()..ROAD_HEADER]
                .copy_from_slice(&number.to_le_bytes());
            waiting.connects.insert(number, sender);
            waiting.asks.insert(number, packet);
            number
        };
        self.queued.notify_one();
        Some((number, receiver))
    }

    /// A TCP connection the Manager makes in the Pod's network namespace.
    async fn connect(
        &self,
        owner: &Owner,
        host: &str,
        port: u16,
    ) -> Result<::tokio::net::TcpStream, &'static str> {
        let mut body = Vec::with_capacity(128);
        let time = times::get().fetch_response_time;
        // The Manager is told it in milliseconds, of the 32 bits `--times` gave it in.
        let milliseconds = u32::try_from(time.as_millis()).unwrap_or(u32::MAX);
        body.extend(milliseconds.to_le_bytes());
        body.extend(port.to_le_bytes());
        put_short(&mut body, host.as_bytes());
        put_key(&mut body, &owner.key);
        owner.check_fetch()?;
        let (number, receiver) = self
            .ask(message(ROAD_CONNECT, 0, 0, &body))
            .ok_or(FAILED_MANAGER)?;
        let _asked = Asked { road: self, number };
        let fd = match timeout(time, receiver).await {
            Ok(Ok(answer)) => answer.map_err(Unanswered::of_connect)?,
            // The Manager never answered.
            Ok(Err(_)) | Err(_) => return Err(FAILED_CONNECT),
        };
        owner.check_fetch()?;
        let stream = std::net::TcpStream::from(fd);
        stream.set_nonblocking(true).map_err(|_| FAILED_REQUEST)?;
        limit_unsent(&stream).map_err(|_| FAILED_REQUEST)?;
        ::tokio::net::TcpStream::from_std(stream).map_err(|_| FAILED_REQUEST)
    }

    /// An answer nothing waits for is dropped, its socket with it.
    fn answer(&self, number: u64, answer: Answer) {
        let waiter = lock(&self.waiting).connects.remove(&number);
        if let Some(sender) = waiter {
            let _ = sender.send(answer);
        }
    }

    fn lose(&self) {
        let mut waiting = lock(&self.waiting);
        waiting.alive = false;
        waiting.said.clear();
        waiting.asks.clear();
        for (_, sender) in waiting.connects.drain() {
            let _ = sender.send(Err(Unanswered::Road));
        }
    }
}

/// Ordered so that abandonment closes the descriptor before giving back the room and permit.
type FileAnswer = (Answer, Arc<Hold>, OwnedSemaphorePermit);

/// Waits for the one answer to the ask for a file. It is a task of its own, which nothing
/// aborts, so that the room and permit are held until the Manager has answered or the road has
/// ended, even if the request stopped waiting.
async fn ask_file(
    receiver: oneshot::Receiver<Answer>,
    room: Arc<Hold>,
    permit: OwnedSemaphorePermit,
    to: oneshot::Sender<FileAnswer>,
) {
    let answer = receiver.await.unwrap_or(Err(Unanswered::Road));
    let _ = to.send((answer, room, permit));
}

/// The content of the memfd the Manager passed, its room taken first. It is memory, so neither
/// call here waits for a disk.
fn content_of(fd: OwnedFd, room: &Hold) -> Result<Vec<u8>, &'static str> {
    let file = std::fs::File::from(fd);
    // SAFETY: F_GET_SEALS only inspects the descriptor. The Manager seals its memfd before
    // handing it over, so we only read immutable memory with a stable size.
    let seals = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GET_SEALS) };
    let required = libc::F_SEAL_WRITE | libc::F_SEAL_GROW | libc::F_SEAL_SHRINK;
    if seals < 0 || seals & required != required {
        return Err(READ_FAILED);
    }
    let metadata = file.metadata().map_err(|_| READ_FAILED)?;
    if !metadata.is_file() {
        return Err(READ_FAILED);
    }
    let length = usize::try_from(metadata.len())
        .ok()
        .filter(|&length| length <= binding_limits().file_bytes)
        .ok_or_else(read_too_large)?;
    if !room.add(length) {
        return Err(READ_NO_ROOM);
    }
    let mut content = vec![0; length];
    // From the start, wherever the descriptor stands; fewer bytes than its size are an error.
    file.read_exact_at(&mut content, 0)
        .map_err(|_| READ_FAILED)?;
    Ok(content)
}

fn limit_unsent(stream: &std::net::TcpStream) -> io::Result<()> {
    let bytes = NOTSENT_LOWAT;
    // SAFETY: `bytes` is readable for the length said, on a socket we own.
    let set = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_NOTSENT_LOWAT,
            (&raw const bytes).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if set != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Why this Host ended a connection, carried through `hyper`'s error.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct Refused(pub(crate) &'static str);

/// The end of the road, run once, by the writer or the reader, whichever finds it broken first.
fn end_road(shared: &Shared, road: &AsyncFd<OwnedFd>) {
    if !shared.road.alive() {
        return;
    }
    // First, the Host is shut and nothing more is accepted.
    shared.front.lose();
    // The Manager is told: it reads the end of the road and lets go of what it did for it.
    // SAFETY: a shutdown of a socket we own.
    unsafe { libc::shutdown(road.as_raw_fd(), libc::SHUT_RDWR) };
    shared.fail_requests();
    // Neither half waits on: nothing queued is sent, nothing that has come is handled, and
    // the descriptor is closed with the second of them.
    for half in shared.halves.take().into_iter().flatten() {
        half.abort();
    }
}

async fn write_road(shared: Rc<Shared>, fd: Rc<AsyncFd<OwnedFd>>) {
    loop {
        // A readiness alone takes nothing of the task's budget, tries again included.
        consume_budget().await;
        let idle = lock(&shared.road.waiting).next().is_none();
        if idle {
            // One flag, kept until it is waited for.
            shared.road.queued.notified().await;
            continue;
        }
        let Ok(mut ready) = fd.writable().await else {
            break;
        };
        match ready.try_io(|fd| shared.road.write(fd.as_raw_fd())) {
            Ok(Err(error)) if error.kind() != io::ErrorKind::Interrupted => break,
            // Written, interrupted or no room after all.
            _ => {}
        }
    }
    end_road(&shared, &fd);
}

async fn read_road(shared: Rc<Shared>, fd: Rc<AsyncFd<OwnedFd>>) {
    // The Manager's longest message is a piece of the node's certificate authorities.
    let mut message = vec![0_u8; ROAD_HEADER + ROOTS_PIECE];
    // The pieces of them that have come.
    let mut roots = Vec::new();
    loop {
        // As the writer: the task gives way however fast messages come.
        consume_budget().await;
        let Ok(mut ready) = fd.readable().await else {
            break;
        };
        let received = ready.try_io(|fd| {
            receive_message(fd.as_raw_fd(), &mut message, libc::MSG_DONTWAIT)
        });
        let (length, passed) = match received {
            Err(_would_block) => continue,
            Ok(Err(error)) if error.kind() == io::ErrorKind::Interrupted => continue,
            Ok(Err(_)) => break,
            Ok(Ok(received)) => received,
        };
        if length < ROAD_HEADER {
            break;
        }
        let (kind, argument) = (message[0], message[1]);
        let mut number = [0_u8; 8];
        number.copy_from_slice(&message[8..ROAD_HEADER]);
        let number = u64::from_le_bytes(number);
        // A descriptor the kernel could not give this process fails what it was for, and the
        // road goes on. One the Manager did not send, or sent unasked, ends the road.
        match (kind, passed) {
            (ROAD_OPENED, Passed::Descriptor(socket)) => shared.road.answer(number, Ok(socket)),
            (ROAD_OPENED, Passed::Lost) => shared.road.answer(number, Err(Unanswered::Lost)),
            (ROAD_REFUSED, Passed::Nothing) => {
                shared
                    .road
                    .answer(number, Err(Unanswered::Refused(argument)));
            }
            (ROAD_GRANTS, Passed::Descriptor(table)) => shared.front.grants(&table),
            // Without the words, each socket passed is refused.
            (ROAD_GRANTS, Passed::Lost) => {}
            (ROAD_LISTEN, Passed::Descriptor(socket)) => {
                let Some(listen) = get_listen(&message[ROAD_HEADER..length]) else {
                    break;
                };
                // A number is passed once.
                if !shared.front.listen(number, listen, socket) {
                    break;
                }
            }
            // The socket is not taken: the Front goes on accepting.
            (ROAD_LISTEN, Passed::Lost) => {
                shared.road.say(ROAD_CLOSED, Closed::Refused as u8, number);
            }
            (ROAD_UNLISTEN, Passed::Nothing) => shared.front.unlisten(number),
            (ROAD_ROOTS, Passed::Nothing) => {
                let piece = &message[ROAD_HEADER..length];
                if roots.len() + piece.len() > MAX_ROOTS {
                    break;
                }
                roots.extend_from_slice(piece);
                if argument != 0 {
                    set_roots(&std::mem::take(&mut roots));
                }
            }
            _ => break,
        }
    }
    end_road(&shared, &fd);
}

// ---- the requests ----

struct Shared {
    net: Arc<Net>,
    waker: Waker,
    road: Arc<Road>,
    state: RefCell<State>,
    front: Rc<Front>,
    /// The permits of the files asked for, given out first come first served.
    reads: Arc<Semaphore>,
    /// The tasks that write and read the road, while it lasts.
    halves: Cell<Option<[AbortHandle; 2]>>,
}

#[derive(Default)]
struct State {
    last_request: u64,
    requests: HashMap<u64, (Rc<Owner>, AbortHandle)>,
    /// The requests of each call of each isolate, from the worker's ID to the net thread's.
    calls: HashMap<(u64, u64), HashMap<u64, u64>>,
}

impl State {
    fn remove_request(&mut self, number: u64) -> Option<(Rc<Owner>, AbortHandle)> {
        let (owner, task) = self.requests.remove(&number)?;
        let key = (owner.serial, owner.call);
        if let Some(requests) = self.calls.get_mut(&key) {
            requests.remove(&owner.id);
            if requests.is_empty() {
                self.calls.remove(&key);
            }
        }
        Some((owner, task))
    }
}

async fn serve(
    net: Arc<Net>,
    waker: Waker,
    mut commands: mpsc::UnboundedReceiver<Command>,
    asked: AskReceiver,
    road: AsyncFd<OwnedFd>,
    file_request_bytes: usize,
    (host, waiting_most): (FrontHost, usize),
) {
    let out = Arc::new(Road {
        file_request_bytes,
        queued: Notify::new(),
        waiting: Mutex::new(Waiting {
            alive: true,
            last: 0,
            connects: HashMap::new(),
            said: VecDeque::new(),
            asks: BTreeMap::new(),
        }),
    });
    let road_of_front = Arc::clone(&out);
    let shared = Rc::new(Shared {
        net,
        waker,
        road: out,
        state: RefCell::default(),
        front: Front::new(
            host,
            waiting_most,
            Box::new(move |number, said| {
                let (kind, argument) = match said {
                    Said::Listening => (ROAD_LISTENING, 0),
                    Said::Closed(why) => (ROAD_CLOSED, why as u8),
                };
                road_of_front.say(kind, argument, number);
            }),
        ),
        reads: Arc::new(Semaphore::new(binding_limits().concurrent_reads)),
        halves: Cell::new(None),
    });
    // The road is registered with the runtime and about to be read, and `NET` is published.
    shared.road.say(ROAD_READY, 0, 0);
    let road = Rc::new(road);
    // Neither runs before this thread first waits, below.
    let writer = spawn_local(write_road(Rc::clone(&shared), Rc::clone(&road)));
    let reader = spawn_local(read_road(Rc::clone(&shared), road));
    shared
        .halves
        .set(Some([writer.abort_handle(), reader.abort_handle()]));
    // A task of its own, so that how many commands wait has no part in an answer.
    spawn_local(answer_asks(Rc::clone(&shared), asked));
    let idle = Arc::clone(&shared.net.idle);
    spawn_local(async move { idle.expire().await });
    // `recv` takes part in the task's budget, so it gives way however fast commands come.
    while let Some(command) = commands.recv().await {
        match command {
            Command::Start { owner, request } => Shared::start(&shared, owner, *request),
            Command::Read { owner, file } => Shared::read(&shared, owner, file),
            Command::Cancel { serial, call, id } => shared.cancel(serial, call, id),
            Command::EndCall { serial, call } => shared.end_call(serial, call),
        }
    }
}

async fn answer_asks(shared: Rc<Shared>, mut asked: AskReceiver) {
    while let Some(ask) = asked.recv().await {
        match ask {
            Ask::Check { grace, answer } => answer(shared.front.calls.overdue(grace)),
            Ask::Drain => shared.front.drain(),
        }
    }
}

impl Shared {
    fn emit(&self, owner: &Owner, kind: EventKind) {
        if owner.stopped() {
            return;
        }
        let Some(inbox) = self.net.inboxes.get(usize::from(owner.worker)) else {
            return;
        };
        lock(inbox).push_back(Event {
            key: owner.key.clone(),
            serial: owner.serial,
            call: owner.call,
            id: owner.id,
            at: Instant::now(),
            kind,
            ended: Arc::clone(&owner.ended),
            cancelled: Arc::clone(&owner.cancelled),
            _room: Arc::clone(&owner.room),
        });
        (self.waker)(owner.worker);
    }

    /// Makes a connection for a request: the Manager connects it, and the handshakes follow.
    async fn dial(&self, owner: &Owner, to: &Destination) -> Result<Connection, &'static str> {
        owner.check_fetch()?;
        // Before the Manager is asked: the room is the connection's from then on.
        let tls = if to.tls { CONNECTION_TLS_BYTES } else { 0 };
        let room = self
            .net
            .room
            .hold(&owner.held, CONNECTION_BYTES + tls)
            .ok_or(FAILED_NO_ROOM)?;
        let (host, port) = match to.authority.split_once(':') {
            Some((host, port)) => (host, port.parse().map_err(|_| FAILED_REQUEST)?),
            None => (to.authority.as_str(), if to.tls { 443 } else { 80 }),
        };
        let stream = self.road.connect(owner, host, port).await?;
        owner.check_fetch()?;
        Connection::new(stream, to.tls.then_some(host), room)
            .await
            .map_err(|error| refused(&error).unwrap_or(FAILED_CONNECT))
    }

    /// Whether the request is still wanted. On a road that has ended it fails at once.
    fn may_start(&self, owner: &Owner) -> bool {
        if owner.stopped() {
            return false;
        }
        if !self.road.alive() {
            self.emit(owner, EventKind::Failed(owner.unreachable));
            return false;
        }
        true
    }

    fn start(shared: &Rc<Self>, owner: Owner, request: Outbound) {
        if !shared.may_start(&owner) {
            return;
        }
        let Ok((destination, request)) = http_request(request, &owner.room) else {
            shared.emit(&owner, EventKind::Failed(FAILED_REQUEST));
            return;
        };
        Self::enter(shared, owner, |shared, number, owner| {
            run(shared, number, owner, destination, request)
        });
    }

    fn read(shared: &Rc<Self>, owner: Owner, file: FileRead) {
        if !shared.may_start(&owner) {
            return;
        }
        Self::enter(shared, owner, |shared, number, owner| {
            read(shared, number, owner, file)
        });
    }

    /// Spawns a request's task and enters it in the table, where its call's end finds it.
    fn enter<F: Future<Output = ()> + 'static>(
        shared: &Rc<Self>,
        owner: Owner,
        task: impl FnOnce(Rc<Self>, u64, Rc<Owner>) -> F,
    ) {
        let owner = Rc::new(owner);
        let mut state = shared.state.borrow_mut();
        state.last_request += 1;
        let number = state.last_request;
        // The task first runs after this borrow has ended.
        let task = spawn_local(task(Rc::clone(shared), number, Rc::clone(&owner))).abort_handle();
        state
            .calls
            .entry((owner.serial, owner.call))
            .or_default()
            .insert(owner.id, number);
        state.requests.insert(number, (owner, task));
    }

    /// The file a `get()` asks for, or None when there is none. Waits for a permit, queues the
    /// ask and then waits for the Manager's answer; `ask_file` holds the permit and room while
    /// the answer is out. Nothing is asked for once `deadline_ns` has passed.
    async fn file(
        &self,
        owner: &Owner,
        file: FileRead,
        deadline_ns: u64,
    ) -> Result<Option<Vec<u8>>, &'static str> {
        // Never closed.
        let permit = Arc::clone(&self.reads)
            .acquire_owned()
            .await
            .map_err(|_| READ_MANAGER)?;
        let packet = file_ask(&owner.key, &file, deadline_ns, self.road.file_request_bytes);
        drop(file);
        // `timeout_at` can poll this before it checks its timer. The worker also marks a
        // call ended before its end is taken here. Recheck both before asking the Manager.
        read_remaining(deadline_ns)?;
        if owner.stopped() {
            return Err(READ_FAILED);
        }
        let (_, answered) = self
            .road
            .ask(packet.ok_or(READ_FAILED)?)
            .ok_or(READ_MANAGER)?;
        let (sender, receiver) = oneshot::channel();
        spawn_local(ask_file(answered, Arc::clone(&owner.room), permit, sender));
        let answer = receiver.await;
        read_remaining(deadline_ns)?;
        let (answer, room, _permit) = answer.map_err(|_| READ_MANAGER)?;
        let content = match answer {
            // The descriptor is closed as this returns, before the permit goes back.
            Ok(fd) => content_of(fd, &room).map(Some),
            Err(Unanswered::Refused(NO_SUCH_FILE)) => Ok(None),
            Err(Unanswered::Refused(_) | Unanswered::FilePacketTooLarge) => Err(READ_FAILED),
            Err(Unanswered::Lost) => Err(READ_DESCRIPTOR),
            Err(Unanswered::Road) => Err(READ_MANAGER),
        };
        read_remaining(deadline_ns)?;
        content
    }

    /// Aborts just this request, if it still has a task. The worker already marked it.
    fn cancel(&self, serial: u64, call: u64, id: u64) {
        let mut state = self.state.borrow_mut();
        let Some(&number) = state
            .calls
            .get(&(serial, call))
            .and_then(|ids| ids.get(&id))
        else {
            return;
        };
        if let Some((_, task)) = state.remove_request(number) {
            task.abort();
        }
    }

    /// Dropping a request's task drops what it has of the connection, which closes it.
    fn end_call(&self, serial: u64, call: u64) {
        let mut state = self.state.borrow_mut();
        let Some(requests) = state.calls.remove(&(serial, call)) else {
            return;
        };
        for number in requests.into_values() {
            if let Some((_, task)) = state.requests.remove(&number) {
                task.abort();
            }
        }
    }

    /// Ends a request that is still in the table, with its last result.
    fn finish(&self, number: u64, last: EventKind) {
        let request = self.state.borrow_mut().remove_request(number);
        if let Some((owner, _)) = request {
            self.emit(&owner, last);
        }
    }

    /// Fails every `fetch()` and `get()` there is; those made later fail as they start.
    fn fail_requests(&self) {
        self.road.lose();
        let requests = {
            let mut state = self.state.borrow_mut();
            state.calls.clear();
            std::mem::take(&mut state.requests)
        };
        for (owner, task) in requests.into_values() {
            task.abort();
            self.emit(&owner, EventKind::Failed(owner.unreachable));
        }
        // No request is left to take them.
        self.net.idle.clear();
    }
}

/// One request's task.
async fn run(
    shared: Rc<Shared>,
    number: u64,
    owner: Rc<Owner>,
    destination: Destination,
    request: Request,
) {
    // This task may first run after the worker marks it stopped and before the command is taken.
    if owner.stopped() {
        shared.finish(number, EventKind::Failed(FAILED_REQUEST));
        return;
    }
    let answered = Cell::new(false);
    let last = match timeout(
        times::get().fetch_response_time,
        exchange(&shared, &owner, destination, request, &answered),
    )
    .await
    {
        Ok(Ok(body)) => EventKind::Body(body),
        Ok(Err(why)) => EventKind::Failed(why),
        Err(_) => EventKind::Failed(if answered.get() {
            FAILED_CUT
        } else {
            FAILED_REQUEST
        }),
    };
    shared.finish(number, last);
}

/// The task of one `get()`.
async fn read(shared: Rc<Shared>, number: u64, owner: Rc<Owner>, file: FileRead) {
    // As in `run`: nothing is asked for a call that has ended.
    if owner.stopped() {
        shared.finish(number, EventKind::Failed(READ_FAILED));
        return;
    }
    let last = match read_by(&shared, &owner, file).await {
        Ok(content) => EventKind::File(content),
        Err(why) => EventKind::Failed(why),
    };
    shared.finish(number, last);
}

async fn read_by(
    shared: &Shared,
    owner: &Owner,
    file: FileRead,
) -> Result<Option<Vec<u8>>, &'static str> {
    let now = monotonic_ns().ok_or(READ_FAILED)?;
    let time = u64::try_from(times::get().fetch_get_time.as_nanos()).map_err(|_| READ_FAILED)?;
    let deadline_ns = now.checked_add(time).ok_or(READ_FAILED)?;
    let mut read = std::pin::pin!(shared.file(owner, file, deadline_ns));
    loop {
        // Sample Tokio's clock first so a pause between samples cannot extend the timer.
        // If it wakes early, recheck CLOCK_MONOTONIC and keep the same request and deadline.
        let start = TimerInstant::now();
        let remaining = read_remaining(deadline_ns)?;
        let deadline = start.checked_add(remaining).ok_or(READ_FAILED)?;
        if let Ok(result) = timeout_at(deadline, read.as_mut()).await {
            return result;
        }
    }
}

fn read_remaining(deadline_ns: u64) -> Result<Duration, &'static str> {
    let now = monotonic_ns().ok_or(READ_FAILED)?;
    deadline_ns
        .checked_sub(now)
        .filter(|&ns| ns != 0)
        .map(Duration::from_nanos)
        .ok_or_else(read_timed_out)
}

fn monotonic_ns() -> Option<u64> {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `now` is writable for the entire timespec.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) } != 0 {
        return None;
    }
    let seconds = u64::try_from(now.tv_sec).ok()?;
    let nanos = u64::try_from(now.tv_nsec).ok()?;
    let nanos_per_second = u64::try_from(Duration::from_secs(1).as_nanos()).ok()?;
    if nanos >= nanos_per_second {
        return None;
    }
    seconds.checked_mul(nanos_per_second)?.checked_add(nanos)
}

/// Sends a request, tells its head and returns its body. The connection is kept for another only
/// where this ends with the body whole; anywhere else it is dropped, and so closed.
async fn exchange(
    shared: &Shared,
    owner: &Owner,
    destination: Destination,
    request: Request,
    answered: &Cell<bool>,
) -> Result<Vec<u8>, &'static str> {
    owner.check_fetch()?;
    let idle = &shared.net.idle;
    // Looked for once: with none, the request makes its own and takes no other that comes free.
    let kept = idle.take(&owner.held, &destination);
    let (mut connection, response) =
        send(kept, shared.dial(owner, &destination), request, owner).await?;
    owner.check_fetch()?;
    let (parts, mut body) = response.into_parts();
    // Taken before the head is made as the worker takes it.
    if !owner.room.add(response_head_bytes(&parts)) {
        return Err(FAILED_NO_ROOM);
    }
    shared.emit(owner, response_head(&parts)?);
    answered.set(true);
    let body = connection
        .drive(body_of(&mut body, &owner.room))
        .await?;
    // Before the result is told: the worker's next request finds it. A head that says `close` is
    // taken at its word: `hyper` lets a `keep-alive` in a later field take it back.
    if !owner.stopped() && !says_close(&parts.headers) && connection.reusable().await {
        idle.put(owner, destination, connection);
    }
    Ok(body)
}

fn response_head_bytes(parts: &hyper::http::response::Parts) -> usize {
    let fields: usize = parts
        .headers
        .iter()
        .map(|(name, value)| name.as_str().len() + value.len() + 4)
        .sum();
    // The status line is beside the headers.
    head_bytes(reason(parts).len() + 15 + fields, parts.headers.len() + 1)
}

/// The body, each piece copied once, into one `Vec` that a known length sizes at the start.
/// What the `Vec` holds is taken of the room before it grows.
async fn body_of(body: &mut Incoming, room: &Hold) -> Result<Vec<u8>, &'static str> {
    let most = fetch_limits().response_body;
    let length = body.size_hint().exact().unwrap_or(0);
    if length > most as u64 {
        return Err(failed_too_large());
    }
    if !room.add(length as usize) {
        return Err(FAILED_NO_ROOM);
    }
    let mut out = Vec::with_capacity(length as usize);
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|e| body_failure(&e))?;
        if let Ok(data) = frame.into_data() {
            let needed = out.len() + data.len();
            if needed > most {
                return Err(failed_too_large());
            }
            if needed > out.capacity() {
                let grown = needed.max(2 * out.capacity()).min(most);
                if !room.add(grown - out.capacity()) {
                    return Err(FAILED_NO_ROOM);
                }
                out.reserve_exact(grown - out.len());
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(out)
}

/// A request's body as `hyper` holds it: with it, the room is held until it has been written.
struct RequestBody {
    bytes: Vec<u8>,
    _room: Arc<Hold>,
}

impl AsRef<[u8]> for RequestBody {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Where a request goes, and the request as hyper takes it: its target the path, then `Host`,
/// `User-Agent`, `Content-Length` and the other headers.
fn http_request(
    request: Outbound,
    room: &Arc<Hold>,
) -> Result<(Destination, Request), &'static str> {
    let path = PathAndQuery::try_from(request.path).map_err(|_| FAILED_REQUEST)?;
    let method =
        hyper::Method::from_bytes(request.method.as_bytes()).map_err(|_| FAILED_REQUEST)?;
    let value = |text: &str| HeaderValue::from_bytes(text.as_bytes()).map_err(|_| FAILED_REQUEST);
    // A body that was given, even an empty one, has its length said.
    let length = (request.body.is_some() || matches!(request.method.as_str(), "POST" | "PUT" | "PATCH"))
        .then(|| request.body.as_ref().map_or(0, Vec::len));
    let body = RequestBody {
        bytes: request.body.unwrap_or_default(),
        _room: Arc::clone(room),
    };
    let mut out = hyper::Request::new(Full::new(Bytes::from_owner(body)));
    *out.method_mut() = method;
    *out.uri_mut() = path.into();
    let headers = out.headers_mut();
    headers.insert(header::HOST, value(&request.authority)?);
    for (name, text) in &request.headers {
        if name == "user-agent" && !text.is_empty() {
            headers.append(header::USER_AGENT, value(text)?);
        }
    }
    if let Some(length) = length {
        headers.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    }
    for (name, text) in &request.headers {
        if name != "user-agent" {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| FAILED_REQUEST)?;
            headers.append(name, value(text)?);
        }
    }
    let destination = Destination {
        tls: request.tls,
        authority: request.authority,
    };
    Ok((destination, out))
}

/// Whether a head says that its connection closes.
pub(crate) fn says_close(headers: &header::HeaderMap) -> bool {
    headers.get_all(header::CONNECTION).iter().any(|value| {
        value
            .as_bytes()
            .split(|byte| *byte == b',')
            .any(|token| token.trim_ascii().eq_ignore_ascii_case(b"close"))
    })
}

/// The head as the worker takes it, with every header: `workers.js` leaves out those that are for
/// the connection.
fn response_head(parts: &hyper::http::response::Parts) -> Result<EventKind, &'static str> {
    let status = parts.status.as_u16();
    if parts.version != hyper::Version::HTTP_11 || status > 599 || status == 101 {
        return Err(FAILED_HTTP);
    }
    let headers = parts
        .headers
        .iter()
        .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
        .collect();
    Ok(EventKind::Head {
        status,
        reason: reason(parts),
        headers,
    })
}

/// Why this Host refused it, when that is what an error of a chain says.
fn refused(error: &(dyn std::error::Error + 'static)) -> Option<&'static str> {
    error
        .downcast_ref::<io::Error>()?
        .get_ref()?
        .downcast_ref::<Refused>()
        .map(|refused| refused.0)
}

/// The failure of a request that was sent and got no response head.
pub(crate) fn send_failure(error: &hyper::Error) -> &'static str {
    let mut source = error.source();
    while let Some(e) = source {
        if let Some(why) = refused(e) {
            return why;
        }
        source = e.source();
    }
    if error.is_parse() {
        FAILED_HTTP
    } else {
        FAILED_REQUEST
    }
}

/// The failure of a body: framing that doesn't parse, or a connection that ended early.
fn body_failure(error: &hyper::Error) -> &'static str {
    let mut source = error.source();
    while let Some(e) = source {
        if let Some(why) = refused(e) {
            return why;
        }
        if let Some(io) = e.downcast_ref::<io::Error>() {
            return match io.kind() {
                io::ErrorKind::InvalidData | io::ErrorKind::InvalidInput => FAILED_HTTP,
                _ => FAILED_CUT,
            };
        }
        source = e.source();
    }
    FAILED_CUT
}
