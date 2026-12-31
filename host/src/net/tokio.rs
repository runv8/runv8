//! The net thread. The Manager connects a TCP socket in the Pod's network namespace and passes
//! it, and `hyper` speaks HTTP/1.1 on it (`pool.rs`). The thread runs a `current_thread` runtime;
//! each request is a task on it, aborted when its call ends.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::error::Error as _;
use std::rc::Rc;

use ::tokio::io::unix::AsyncFd;
use ::tokio::sync::{Notify, mpsc, oneshot};
use ::tokio::task::coop::consume_budget;
use ::tokio::task::{AbortHandle, LocalSet, spawn_local};
use ::tokio::time::timeout;
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Bytes, Incoming};
use hyper::header::{self, HeaderName, HeaderValue};
use hyper::http::uri::PathAndQuery;

use super::front::{Closed, Front, Said};
use super::pool::{Connection, Destination, Request};
use super::workerd::{reason, send};
use super::workerd_tls::set_roots;
use super::*;
use crate::host_runtime::room::Hold;

/// A response's head may hold this much, as Workers take 128 KB of response headers.
pub(super) const MAX_HEAD: usize = 128 << 10;
/// A connection's and a request's time: a call's whole time.
const DEADLINE: Duration = Duration::from_millis(REQUEST_TIMEOUT_MS as u64);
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
                let served = serve(net, waker, commands, asked, road, front);
                LocalSet::new().block_on(&runtime, served);
            }
        })?;
    Ok(published)
}

// ---- the road ----

type Answer = Result<OwnedFd, &'static str>;

/// A message of the road.
fn message(kind: u8, argument: u8, number: u64, body: &[u8]) -> Vec<u8> {
    let mut message = Vec::with_capacity(ROAD_HEADER + body.len());
    message.extend([kind, argument, 0, 0]);
    message.extend((body.len() as u32).to_le_bytes());
    message.extend(number.to_le_bytes());
    message.extend_from_slice(body);
    message
}

/// The road as the connections use it: what goes out on it and who waits for an answer.
///
/// A write has no time of its own: the writer waits as long as the Manager does not read, until
/// the road ends. What can wait to be written is bounded by what is alive: the asks for a
/// connection by the attempts, the cancels by the asks written and not answered, "ready" by
/// one, and "listening" and "closed" by one of each for a socket passed.
struct Road {
    /// Wakes the writer: there is something to write.
    queued: Notify,
    waiting: Mutex<Waiting>,
}

struct Waiting {
    alive: bool,
    last: u64,
    /// By the connection's number: where its answer goes.
    connects: HashMap<u64, oneshot::Sender<Answer>>,
    /// "ready", "listening", "closed" and the cancels, in the order said. They go ahead of the
    /// asks.
    said: VecDeque<Vec<u8>>,
    /// The asks for a connection that the socket has not taken, by their number.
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
        if let Some(next) = waiting.next() {
            send_message(fd, next)?;
            waiting.written();
        }
        Ok(())
    }

    fn alive(&self) -> bool {
        lock(&self.waiting).alive
    }

    /// A TCP connection the Manager makes in the Pod's network namespace.
    async fn connect(
        &self,
        key: &TaskKey,
        host: &str,
        port: u16,
    ) -> Result<::tokio::net::TcpStream, &'static str> {
        let (sender, receiver) = oneshot::channel();
        let mut body = Vec::with_capacity(128);
        body.extend(REQUEST_TIMEOUT_MS.to_le_bytes());
        body.extend(port.to_le_bytes());
        put_short(&mut body, host.as_bytes());
        put_key(&mut body, key);
        let number = {
            let mut waiting = lock(&self.waiting);
            if !waiting.alive {
                return Err(FAILED_MANAGER);
            }
            waiting.last += 1;
            let number = waiting.last;
            waiting.connects.insert(number, sender);
            waiting
                .asks
                .insert(number, message(ROAD_CONNECT, 0, number, &body));
            number
        };
        self.queued.notify_one();
        let _asked = Asked { road: self, number };
        let fd = match timeout(DEADLINE, receiver).await {
            Ok(Ok(answer)) => answer?,
            // The Manager never answered.
            Ok(Err(_)) | Err(_) => return Err(FAILED_CONNECT),
        };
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
            let _ = sender.send(Err(FAILED_MANAGER));
        }
    }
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
pub(super) struct Refused(pub(super) &'static str);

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
            (ROAD_OPENED, Passed::Lost) => shared.road.answer(number, Err(FAILED_DESCRIPTOR)),
            (ROAD_REFUSED, Passed::Nothing) => {
                shared.road.answer(number, Err(failure(argument)));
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
    /// The tasks that write and read the road, while it lasts.
    halves: Cell<Option<[AbortHandle; 2]>>,
}

#[derive(Default)]
struct State {
    last_request: u64,
    requests: HashMap<u64, (Rc<Owner>, AbortHandle)>,
    /// The requests of each call of each isolate.
    calls: HashMap<(u64, u64), Vec<u64>>,
}

async fn serve(
    net: Arc<Net>,
    waker: Waker,
    mut commands: mpsc::UnboundedReceiver<Command>,
    asked: AskReceiver,
    road: AsyncFd<OwnedFd>,
    (host, waiting_most): (FrontHost, usize),
) {
    let out = Arc::new(Road {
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
        if owner.ended.load(Ordering::Acquire) {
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
            _room: Arc::clone(&owner.room),
        });
        (self.waker)(owner.worker);
    }

    /// Makes a connection for a request: the Manager connects it, and the handshakes follow.
    async fn dial(&self, owner: &Owner, to: &Destination) -> Result<Connection, &'static str> {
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
        let stream = self.road.connect(&owner.key, host, port).await?;
        Connection::new(stream, to.tls.then_some(host), room)
            .await
            .map_err(|error| refused(&error).unwrap_or(FAILED_CONNECT))
    }

    fn start(shared: &Rc<Self>, owner: Owner, request: Outbound) {
        if owner.ended.load(Ordering::Acquire) {
            return;
        }
        if !shared.road.alive() {
            shared.emit(&owner, EventKind::Failed(FAILED_MANAGER));
            return;
        }
        let Ok((destination, request)) = http_request(request, &owner.room) else {
            shared.emit(&owner, EventKind::Failed(FAILED_REQUEST));
            return;
        };
        let owner = Rc::new(owner);
        let mut state = shared.state.borrow_mut();
        state.last_request += 1;
        let number = state.last_request;
        // The task first runs after this borrow has ended.
        let task = spawn_local(run(
            Rc::clone(shared),
            number,
            Rc::clone(&owner),
            destination,
            request,
        ))
        .abort_handle();
        state
            .calls
            .entry((owner.serial, owner.call))
            .or_default()
            .push(number);
        state.requests.insert(number, (owner, task));
    }

    /// Dropping a request's task drops what it has of the connection, which closes it.
    fn end_call(&self, serial: u64, call: u64) {
        let mut state = self.state.borrow_mut();
        for number in state.calls.remove(&(serial, call)).unwrap_or_default() {
            if let Some((_, task)) = state.requests.remove(&number) {
                task.abort();
            }
        }
    }

    /// Ends a request that is still in the table, with its last result.
    fn finish(&self, number: u64, last: EventKind) {
        let owner = {
            let mut state = self.state.borrow_mut();
            let Some((owner, _)) = state.requests.remove(&number) else {
                return;
            };
            let key = (owner.serial, owner.call);
            if let Some(requests) = state.calls.get_mut(&key) {
                requests.retain(|other| *other != number);
                if requests.is_empty() {
                    state.calls.remove(&key);
                }
            }
            owner
        };
        self.emit(&owner, last);
    }

    /// Fails every `fetch()` there is; those made later fail as they start.
    fn fail_requests(&self) {
        self.road.lose();
        let numbers: Vec<u64> = self.state.borrow().requests.keys().copied().collect();
        for number in numbers {
            if let Some((_, task)) = self.state.borrow().requests.get(&number) {
                task.abort();
            }
            self.finish(number, EventKind::Failed(FAILED_MANAGER));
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
    // Other tasks run between two commands, so this one may first run after its call has ended
    // and before that end is taken. It then sends nothing; `finish` tells nothing of an ended
    // call.
    if owner.ended.load(Ordering::Acquire) {
        shared.finish(number, EventKind::Failed(FAILED_REQUEST));
        return;
    }
    let answered = Cell::new(false);
    let last = match timeout(
        DEADLINE,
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

/// Sends a request, tells its head and returns its body. The connection is kept for another only
/// where this ends with the body whole; anywhere else it is dropped, and so closed.
async fn exchange(
    shared: &Shared,
    owner: &Owner,
    destination: Destination,
    request: Request,
    answered: &Cell<bool>,
) -> Result<Vec<u8>, &'static str> {
    let idle = &shared.net.idle;
    // Looked for once: with none, the request makes its own and takes no other that comes free.
    let kept = idle.take(&owner.held, &destination);
    let (mut connection, response) =
        send(kept, shared.dial(owner, &destination), request).await?;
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
    if !says_close(&parts.headers) && connection.reusable().await {
        idle.put(&owner.held, destination, connection, &owner.ended);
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
pub(super) fn says_close(headers: &header::HeaderMap) -> bool {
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
pub(super) fn send_failure(error: &hyper::Error) -> &'static str {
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
