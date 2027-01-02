//! The Host accepts a Pod's HTTP requests itself. The Manager passes, on the road, a copy of the
//! listening socket of the Pod's Front. The net thread accepts on it and speaks HTTP/1.1 with
//! `hyper`; a request becomes the same input JSON the Front builds, goes through the same
//! queue as an Invoke, and is answered as the Front would answer it. It runs on the task the
//! Manager's word for the Pod names when it is admitted.
//!
//! A socket is listening, then perhaps draining (the Host is shut), then cutting (the Manager
//! took it back, or it cannot be accepted on). Only a socket being cut is let go of: the Host
//! says, once, that it holds nothing of it when its last descriptor and task are gone.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::future::{Future, pending, poll_fn};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::pin::{Pin, pin};
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use ::tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use ::tokio::net::{TcpListener, TcpStream};
use ::tokio::sync::{Notify, watch};
use ::tokio::task::{AbortHandle, spawn_local};
use ::tokio::time::{Instant, Sleep, sleep, sleep_until, timeout};
use http_body_util::BodyExt;
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use hyper::ext::ReasonPhrase;
use hyper::header::{self, HeaderName, HeaderValue};
use hyper::http::{Method, Request, Response, StatusCode, Version, request::Parts};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;

use self::room::{Place, Queue, Weight};
use super::gohttp::{self, Input, Returned};
use super::grants::{Grant, Grants};
use crate::adapters::logs::diag_log::HostCounters;
use crate::adapters::road::Listen;
use crate::adapters::settings::times;
use crate::driver::host_runtime::InvokeOutput;
use crate::driver::host_runtime::front::{Answered, Calls, FrontHost};
use crate::driver::host_runtime::room::Seat;
use crate::driver::net::tokio::says_close;

mod room;

const MAX_REQUEST_BODY: usize = 512 << 10;
/// What is read and dropped of a body that is too large, to keep its connection, as `net/http`.
const MAX_DRAINED: usize = 256 << 10;
const MAX_INPUT: usize = runv8_host::wire::MAX_JSON_BYTES;
/// Header lines of a request, of what `handle` returns, and of what `fetch()` sends and gets. The
/// number is bounded apart from the size: each try to parse a head takes 64 bytes for every line
/// there may be, and a `HeaderMap` panics past 24,576 names.
pub(crate) const MAX_HEADERS: usize = 1024;
/// `net/http`'s limit of a request head; the returned headers are held to it too.
pub(super) const MAX_HEAD: usize = (1 << 20) + 4096;
/// The Manager's seats for the Invokes of one Host. A task's call is admitted while what the
/// task then holds is no more than what is free.
pub(crate) const MAX_CALLS: usize = 4096 - 32;

/// How long a failed accept is left before the next, as `net/http` has it: doubled with each
/// that fails in a row, up to the most.
const ACCEPT_RETRY: Duration = Duration::from_millis(5);
const MOST_ACCEPT_RETRY: Duration = Duration::from_secs(1);
/// The least time between two records of one socket's accepts that failed for want of a
/// descriptor.
const ACCEPT_REPORT: Duration = Duration::from_secs(60);
/// A body up to this long has its length said; a longer one is chunked, as `net/http` does.
const BUFFERED_BODY: usize = 2048;
/// `net/http`'s `rstAvoidanceDelay`: with a body left unread, the time from shutting the write
/// side to the close, for the client to take the answer in before the close resets it.
const CLOSE_WAIT: Duration = Duration::from_millis(500);
/// `SO_RCVBUF` of an accepted connection. The kernel doubles it, to the 128 KiB a socket starts
/// with, and no longer grows it.
const RECEIVE_BUFFER: libc::c_int = 64 << 10;

/// What the Host says of the socket of a number.
pub(crate) enum Said {
    /// It accepts on it.
    Listening,
    /// It holds nothing of it any more, and never will again.
    Closed(Closed),
}

/// Why nothing of a socket is held, as the road says it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Closed {
    /// It was not taken.
    Refused = 0,
    /// It cannot be accepted on.
    Failed = 1,
    /// The Manager took it back.
    Asked = 2,
}

/// The state of a socket the Host holds something of. One that is not held is not in the map.
#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Listening,
    /// The Host is shut: nothing more is accepted, and each connection closes after its answer.
    /// The entry stays, saying nothing, for the Manager to take the socket back.
    Draining,
    /// Everything of it is aborted, and once that has gone the Host says why.
    Cutting(Closed),
}

pub(crate) struct Front {
    host: FrontHost,
    /// The calls admitted and not finished.
    pub(crate) calls: Rc<Calls>,
    say: Box<dyn Fn(u64, Said)>,
    sockets: RefCell<HashMap<u64, Rc<Socket>>>,
    /// The words the Manager writes for this Host, once it has passed them.
    grants: Cell<Option<Grants>>,
    /// The most the connections in `L`, those that wait for the other side, weigh together
    /// (`room.rs`).
    waiting_most: usize,
    /// What the connections in `L` weigh together.
    waiting: Cell<usize>,
    /// The last turn given in a queue of `L`.
    turns: Cell<u64>,
    /// Where `host.summary` reads the rooms from, when the Host reports.
    counters: Option<Arc<HostCounters>>,
}

/// One socket the Manager passed, and the connections accepted on it.
struct Socket {
    number: u64,
    /// What its requests are admitted by.
    grant: Grant,
    state: Cell<State>,
    accepting: RefCell<Option<AbortHandle>>,
    connections: RefCell<BTreeMap<u64, Closer>>,
    /// The accept task and the connections that have not been dropped (`Counted`).
    tasks: Cell<usize>,
    /// Asks every connection to close once it has answered.
    close: watch::Sender<bool>,
    /// Its connections in `L`.
    queue: RefCell<Queue>,
}

impl Socket {
    fn stop_accepting(&self) {
        if let Some(task) = self.accepting.borrow_mut().take() {
            // The listener, the Host's copy of the socket, goes when the task is dropped.
            task.abort();
        }
    }
}

/// A connection's future, where whoever closes it drops it on the spot. Its task only polls what
/// is here, and it alone owns the cell.
type Running = RefCell<Option<Pin<Box<dyn Future<Output = ()>>>>>;

/// What closes a connection.
#[derive(Clone)]
struct Closer {
    running: Weak<Running>,
    task: AbortHandle,
}

impl Closer {
    /// Drops the connection now: its descriptor, what it holds and its count. The connection is
    /// not the one being polled, and the caller holds no borrow of the socket's tables, which the
    /// drop takes the connection out of.
    fn close(&self) {
        let Some(running) = self.running.upgrade() else {
            return;
        };
        let future = running.borrow_mut().take();
        // Ends the task, which has nothing left to poll.
        self.task.abort();
        drop(future);
    }
}

/// The task of a connection. One chosen to be closed while it is polled is dropped here, as
/// that turn ends, however `hyper` took it.
async fn run(running: Rc<Running>, weight: Rc<Weight>) {
    poll_fn(|cx| {
        let mut cell = running.borrow_mut();
        let Some(future) = cell.as_mut() else {
            return Poll::Ready(());
        };
        let polled = future.as_mut().poll(cx);
        if !weight.chosen() {
            return polled;
        }
        let future = cell.take();
        // Returned first: the drop takes the connection out of its socket's tables.
        drop(cell);
        drop(future);
        Poll::Ready(())
    })
    .await;
}

/// One task or connection of a socket, counted from before it is spawned until its future is
/// dropped.
struct Counted {
    front: Rc<Front>,
    socket: Rc<Socket>,
}

impl Counted {
    fn new(front: &Rc<Front>, socket: &Rc<Socket>) -> Self {
        socket.tasks.set(socket.tasks.get() + 1);
        Self {
            front: Rc::clone(front),
            socket: Rc::clone(socket),
        }
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.socket.tasks.set(self.socket.tasks.get() - 1);
        self.front.settle(&self.socket);
    }
}

/// What a future of a socket is made with. The fields drop in the order written, so one dropped
/// before its first run closes its descriptor before it is counted off; one that has run does so
/// by declaring `count` ahead of whatever holds the descriptor.
struct Spawned<D, C> {
    descriptor: D,
    count: C,
}

impl Front {
    pub(crate) fn new(
        host: FrontHost,
        waiting_most: usize,
        say: Box<dyn Fn(u64, Said)>,
    ) -> Rc<Self> {
        let counters = host.counters();
        Rc::new(Self {
            host,
            calls: Rc::default(),
            say,
            sockets: RefCell::default(),
            grants: Cell::new(None),
            waiting_most,
            waiting: Cell::new(0),
            turns: Cell::new(0),
            counters,
        })
    }

    /// Takes the words the Manager passed. A second table is not taken.
    pub(crate) fn grants(&self, table: &OwnedFd) {
        if self.grants.get().is_none() {
            self.grants.set(Grants::map(table));
        }
    }

    /// Accepts on the socket, or says that it is not taken: without the words, when the Host is
    /// shut, or when it cannot be registered. False: the number is one that is held.
    pub(crate) fn listen(self: &Rc<Self>, number: u64, listen: Listen, fd: OwnedFd) -> bool {
        if self.sockets.borrow().contains_key(&number) {
            return false;
        }
        // Either way the descriptor is gone before the Host says it holds nothing.
        let Some((grants, listener)) = self
            .grants
            .get()
            .filter(|_| !self.host.is_shut())
            .and_then(|grants| Some((grants, registered(fd)?)))
        else {
            (self.say)(number, Said::Closed(Closed::Refused));
            return true;
        };
        let Listen {
            slot,
            boot_id,
            owner_session,
            sandbox_id,
        } = listen;
        let socket = Rc::new(Socket {
            number,
            grant: Grant {
                grants,
                slot,
                boot_id,
                owner_session,
                sandbox: sandbox_id.into(),
            },
            state: Cell::new(State::Listening),
            accepting: RefCell::default(),
            connections: RefCell::default(),
            tasks: Cell::new(0),
            close: watch::Sender::new(false),
            queue: RefCell::default(),
        });
        let task = spawn_local(accept(Spawned {
            descriptor: listener,
            count: Counted::new(self, &socket),
        }));
        *socket.accepting.borrow_mut() = Some(task.abort_handle());
        self.sockets.borrow_mut().insert(number, socket);
        (self.say)(number, Said::Listening);
        true
    }

    /// The Manager takes the socket back. One that is not held has said so already.
    pub(crate) fn unlisten(&self, number: u64) {
        let socket = self.sockets.borrow().get(&number).cloned();
        if let Some(socket) = socket {
            self.cut(&socket, Closed::Asked);
        }
    }

    /// The road is gone, and the Host is shut with it.
    pub(crate) fn lose(&self) {
        self.host.shut();
        self.drain();
    }

    /// The Host is shut: what is listening drains.
    pub(crate) fn drain(&self) {
        let sockets: Vec<_> = self.sockets.borrow().values().cloned().collect();
        for socket in sockets {
            if socket.state.get() == State::Listening {
                socket.state.set(State::Draining);
                socket.stop_accepting();
                // Kept for a connection whose task has not run yet: it subscribes only then.
                socket.close.send_replace(true);
            }
        }
    }

    /// Aborts the accept task and drops every connection, at once.
    fn cut(&self, socket: &Socket, why: Closed) {
        if matches!(socket.state.get(), State::Cutting(_)) {
            return;
        }
        socket.state.set(State::Cutting(why));
        socket.stop_accepting();
        // Collected first: a connection removes itself from the map as it is dropped.
        let connections: Vec<_> = socket.connections.borrow().values().cloned().collect();
        for connection in connections {
            connection.close();
        }
        self.settle(socket);
    }

    /// Says, once, that nothing of a socket being cut is held, when its last task has gone.
    fn settle(&self, socket: &Socket) {
        if let State::Cutting(why) = socket.state.get()
            && socket.tasks.get() == 0
            && self.sockets.borrow_mut().remove(&socket.number).is_some()
        {
            (self.say)(socket.number, Said::Closed(why));
        }
    }
}

/// What a request that went to the app holds until its answer is counted in `L`.
#[derive(Default)]
struct FromApp {
    /// What its connection weighs, held with the input.
    connection: Option<Seat>,
    /// The room the answer has taken since the Host made it.
    answer: Option<Box<dyn std::any::Any + Send>>,
}

/// The listener of a passed descriptor, on this thread's runtime.
fn registered(fd: OwnedFd) -> Option<TcpListener> {
    let listener = std::net::TcpListener::from(fd);
    listener.set_nonblocking(true).ok()?;
    TcpListener::from_std(listener).ok()
}

/// Whether the next accept may go through after this failure: a connection already gone, or
/// descriptors or memory for the moment used up. These are the ones `net/http` waits out; any
/// other says that the socket is broken.
fn passes(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(
            libc::EINTR
                | libc::EMFILE
                | libc::ENFILE
                | libc::EAGAIN
                | libc::ETIMEDOUT
                | libc::ECONNABORTED
                | libc::ECONNRESET
        )
    )
}

async fn accept(spawned: Spawned<TcpListener, Counted>) {
    // Declared first, so dropped last.
    let count = spawned.count;
    let listener = spawned.descriptor;
    let (front, socket) = (&count.front, &count.socket);
    let mut last = 0_u64;
    let mut retry = ACCEPT_RETRY;
    // The failures to be recorded and not yet, and when the last record was queued.
    let mut unsaid = 0_u64;
    let mut said = None::<Instant>;
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                let code = error.raw_os_error();
                let broken = !passes(&error);
                if broken || matches!(code, Some(libc::EMFILE | libc::ENFILE)) {
                    unsaid += 1;
                    // A record the log's limits drop leaves the count to the next failure.
                    if (broken || said.is_none_or(|at| at.elapsed() >= ACCEPT_REPORT))
                        && front.host.accept_failed(
                            &socket.grant.sandbox,
                            code.unwrap_or(0),
                            unsaid,
                        )
                    {
                        (unsaid, said) = (0, Some(Instant::now()));
                    }
                }
                if broken {
                    front.cut(socket, Closed::Failed);
                    return;
                }
                // Not to be spun on.
                sleep(retry).await;
                retry = MOST_ACCEPT_RETRY.min(retry * 2);
                continue;
            }
        };
        retry = ACCEPT_RETRY;
        set_options(&stream);
        last += 1;
        let place = Place::new(front, socket, last, stream.as_raw_fd());
        let running: Rc<Running> = Rc::new(RefCell::new(Some(Box::pin(connection(Spawned {
            descriptor: stream,
            count: Accepted {
                place: place.clone(),
                _count: Counted::new(front, socket),
            },
        })))));
        let closer = Closer {
            running: Rc::downgrade(&running),
            task: spawn_local(run(running, Rc::clone(&place.weight))).abort_handle(),
        };
        // It has not run yet, so it removes its entry after this.
        socket
            .connections
            .borrow_mut()
            .insert(place.number(), closer);
        place.accepted();
    }
}

/// The options of an accepted connection: those `net/http`'s have, and two that bound what
/// the kernel holds of it.
fn set_options(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    let fd: RawFd = stream.as_raw_fd();
    for (level, name, value) in [
        (libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1),
        (libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, 15),
        (libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, 15),
        (libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 9),
        // What is not yet sent stays here, where it is counted, not in the kernel.
        (libc::IPPROTO_TCP, libc::TCP_NOTSENT_LOWAT, 16 << 10),
        (libc::SOL_SOCKET, libc::SO_RCVBUF, RECEIVE_BUFFER),
    ] {
        let value: libc::c_int = value;
        // SAFETY: an int of the size given, for a descriptor we hold.
        unsafe {
            libc::setsockopt(
                fd,
                level,
                name,
                std::ptr::from_ref(&value).cast(),
                size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
    }
}

/// Whether a connection waits for a request's head, and until when.
struct Head {
    awaited: Cell<bool>,
    due: Cell<Option<Instant>>,
    /// An answer has gone into `hyper`'s buffer, which is not yet known to be empty.
    written: Cell<bool>,
    /// Told when it is.
    handed: Notify,
    /// `hyper` has written all it had, and closes.
    closing: Cell<bool>,
    /// The request at hand has a body that is not read to its end.
    unread: Cell<bool>,
    /// The client closed its side while a request was being answered. Not taken back.
    left: Cell<bool>,
    /// Told when it has.
    leaving: Notify,
}

impl Head {
    /// Waits until the answer before has all been handed to the kernel, so that a client that
    /// sends on without reading has one answer held at a time.
    async fn answer_handed(&self) {
        while self.written.get() {
            self.handed.notified().await;
        }
    }

    /// What a future comes to, or None once the client has left without it.
    async fn unless_left<F: Future>(&self, future: F) -> Option<F::Output> {
        let mut future = pin!(future);
        let mut left = pin!(async {
            while !self.left.get() {
                self.leaving.notified().await;
            }
        });
        poll_fn(|cx| match future.as_mut().poll(cx) {
            Poll::Ready(output) => Poll::Ready(Some(output)),
            Poll::Pending => left.as_mut().poll(cx).map(|()| None),
        })
        .await
    }
}

/// The connection with `net/http`'s time for a request's head: `read_header_timeout` from the
/// accept for the first, as long from its first byte for a later one. A kept connection may idle
/// without end.
/// What is read of a head is weighed as it comes.
struct Timed {
    stream: TcpStream,
    head: Rc<Head>,
    timer: Option<Pin<Box<Sleep>>>,
    /// `CLOSE_WAIT`, once the write side is shut.
    linger: Option<Pin<Box<Sleep>>>,
    place: Place,
}

impl Timed {
    fn expired(&mut self, cx: &mut Context<'_>) -> bool {
        let Some(due) = self.head.due.get().filter(|_| self.head.awaited.get()) else {
            return false;
        };
        let timer = self.timer.get_or_insert_with(|| Box::pin(sleep_until(due)));
        if timer.deadline() != due {
            timer.as_mut().reset(due);
        }
        timer.as_mut().poll(cx).is_ready()
    }
}

impl AsyncRead for Timed {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.place.weight.chosen() {
            return Poll::Pending;
        }
        if self.expired(cx) {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        // No more than `MAX_READ` at once, which bounds what `hyper` reserves for its reads.
        let most = buffer.remaining().min(room::MAX_READ);
        let mut part = ReadBuf::new(buffer.initialize_unfilled_to(most));
        let read = Pin::new(&mut self.stream).poll_read(cx, &mut part);
        let length = part.filled().len();
        let answering = !self.head.awaited.get() || self.head.written.get();
        if answering && length == 0 && matches!(read, Poll::Ready(Ok(()))) {
            // Told now, `hyper` would drop the connection with its answer. As with `net/http`, the
            // body or the app is waited for no longer, and what is answered is written out.
            self.head.left.set(true);
            self.head.leaving.notify_one();
            return Poll::Pending;
        }
        if length > 0 && self.head.awaited.get() {
            if self.head.due.get().is_none() {
                self.head
                    .due
                    .set(Some(Instant::now() + times::get().read_header_timeout));
                let _ = self.expired(cx);
                self.place.waits_anew();
            }
            if !self.place.head_read(length) {
                // Chosen to be closed: nothing more is taken from it.
                return Poll::Pending;
            }
        }
        buffer.advance(length);
        read
    }
}

impl Timed {
    /// A write that took only a part of what `hyper` gave leaves the rest to follow: a 503
    /// written meanwhile would land within it. All `hyper` writes of a request that is owed its
    /// answer is a `100 Continue`.
    fn wrote(&self, written: &Poll<io::Result<usize>>, given: usize) {
        if matches!(written, Poll::Ready(Ok(taken)) if *taken < given) {
            self.place.owes_nothing();
        }
    }
}

/// Of a connection chosen to be closed, `hyper` writes and closes nothing more: what the kernel
/// held as it was chosen is all there is to throw away.
impl AsyncWrite for Timed {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.place.weight.chosen() {
            return Poll::Pending;
        }
        let written = Pin::new(&mut self.stream).poll_write(cx, bytes);
        self.wrote(&written, bytes.len());
        written
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slices: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if self.place.weight.chosen() {
            return Poll::Pending;
        }
        let written = Pin::new(&mut self.stream).poll_write_vectored(cx, slices);
        self.wrote(&written, slices.iter().map(|slice| slice.len()).sum());
        written
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.place.weight.chosen() {
            return Poll::Pending;
        }
        let flushed = Pin::new(&mut self.stream).poll_flush(cx);
        // `hyper` flushes its stream only once its own buffer is empty.
        if matches!(flushed, Poll::Ready(Ok(()))) && self.head.written.replace(false) {
            self.place.handed();
            self.head.handed.notify_one();
            if self.head.left.get() {
                // Nothing else has the end read again.
                cx.waker().wake_by_ref();
            }
        }
        flushed
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.place.weight.chosen() {
            return Poll::Pending;
        }
        self.head.closing.set(true);
        if self.linger.is_none() {
            ready!(Pin::new(&mut self.stream).poll_shutdown(cx))?;
            if !self.head.unread.get() {
                return Poll::Ready(Ok(()));
            }
        }
        let linger = self
            .linger
            .get_or_insert_with(|| Box::pin(sleep(CLOSE_WAIT)));
        linger.as_mut().poll(cx).map(Ok)
    }
}

/// A connection's place among its socket's and in the rooms: removes it however the
/// connection goes.
struct Accepted {
    place: Place,
    _count: Counted,
}

impl Drop for Accepted {
    fn drop(&mut self) {
        // No connection is closed while the map is borrowed.
        self.place
            .socket
            .connections
            .borrow_mut()
            .remove(&self.place.number());
        self.place.leave();
    }
}

async fn connection(spawned: Spawned<TcpStream, Accepted>) {
    // Declared first, so dropped last.
    let accepted = spawned.count;
    let stream = spawned.descriptor;
    let place = accepted.place.clone();
    let head = Rc::new(Head {
        awaited: Cell::new(true),
        due: Cell::new(Some(Instant::now() + times::get().read_header_timeout)),
        written: Cell::new(false),
        handed: Notify::new(),
        closing: Cell::new(false),
        unread: Cell::new(false),
        left: Cell::new(false),
        leaving: Notify::new(),
    });
    let io = TokioIo::new(Timed {
        stream,
        head: Rc::clone(&head),
        timer: None,
        linger: None,
        place: place.clone(),
    });
    let mut close = place.socket.close.subscribe();
    let last = Rc::clone(&head);
    let service = service_fn(move |request: Request<Incoming>| {
        head.awaited.set(false);
        head.due.set(None);
        head.unread.set(!request.body().is_end_stream());
        let (place, head) = (place.clone(), Rc::clone(&head));
        async move {
            let head_only = request.method() == Method::HEAD;
            let version = request.version();
            let mut app = FromApp::default();
            let mut response = serve(&place, &head, &mut app, request).await;
            if head_only {
                head_without_body(&mut response);
            }
            go_reason(&mut response);
            let length = response.body().data.as_ref().map_or(0, Bytes::len);
            place.answered(response.headers(), length, app);
            // After it is counted: a map keeps its size when lines are replaced by one.
            if place.socket.state.get() != State::Listening {
                response
                    .headers_mut()
                    .insert(header::CONNECTION, HeaderValue::from_static("close"));
            }
            // An answer of 1.1 that says to close is turned to keep-alive for a client of 1.0.
            if version == Version::HTTP_10 && says_close(response.headers()) {
                *response.version_mut() = version;
            }
            response.body_mut().head = Some(head);
            Ok::<_, Infallible>(response)
        }
    });
    let mut connection = pin!(
        hyper::server::conn::http1::Builder::new()
            .title_case_headers(true)
            .header_read_timeout(None)
            .max_buf_size(MAX_HEAD)
            .max_headers(MAX_HEADERS)
            .writev(true)
            .serve_connection(io, service)
    );
    let mut asked = pin!(async move {
        let _ = close.wait_for(|close| *close).await;
    });
    let mut told = false;
    poll_fn(|cx| {
        if !told && asked.as_mut().poll(cx).is_ready() {
            told = true;
            connection.as_mut().graceful_shutdown();
        }
        loop {
            let ended = ready!(connection.as_mut().poll(cx));
            // `hyper` ends for a head it cannot parse, and where an `Upgrade` was asked, whatever
            // is left to write. Each it ends for once: polled on, it writes that and closes.
            if last.closing.get() || ended.is_err_and(|error| !error.is_parse()) {
                return Poll::Ready(());
            }
        }
    })
    .await;
}

/// A response's body: none or one piece, its length said or not.
struct Payload {
    data: Option<Bytes>,
    exact: bool,
    /// Less is written than the head declares: the connection closes on it.
    cut: bool,
    /// The connection waits for a head again once `hyper` has taken this in.
    head: Option<Rc<Head>>,
}

impl Payload {
    fn new(data: Vec<u8>) -> Self {
        Self {
            data: (!data.is_empty()).then(|| Bytes::from(data)),
            exact: true,
            cut: false,
            head: None,
        }
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        if let Some(head) = &self.head {
            head.awaited.set(true);
            head.due.set(None);
            head.written.set(true);
        }
    }
}

impl Body for Payload {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        if self.cut {
            // Once, so that `hyper` writes the head out before it finds the body short.
            self.cut = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(self.data.take().map(|data| Ok(Frame::data(data))))
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_none() && !self.cut
    }

    fn size_hint(&self) -> SizeHint {
        if self.exact {
            SizeHint::with_exact(self.data.as_ref().map_or(0, |data| data.len() as u64))
        } else {
            SizeHint::default()
        }
    }
}

/// A HEAD is answered with no body. What was to be its body is said by its length when
/// `net/http` would know it.
fn head_without_body(response: &mut Response<Payload>) {
    if let Some(data) = response.body_mut().data.take() {
        response
            .headers_mut()
            .insert(header::CONTENT_LENGTH, HeaderValue::from(data.len()));
    }
}

/// The reason phrases of `net/http`, where `hyper`'s differ.
fn go_reason(response: &mut Response<Payload>) {
    let status = response.status();
    let text = gohttp::status_text(status.as_u16());
    if status.canonical_reason() != Some(&*text)
        && let Ok(reason) = ReasonPhrase::try_from(text.into_owned().into_bytes())
    {
        response.extensions_mut().insert(reason);
    }
}

fn plain(status: u16, content_type: &'static str, body: Vec<u8>) -> Response<Payload> {
    let mut response = Response::new(Payload::new(body));
    *response.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
    if !content_type.is_empty() {
        response
            .headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    }
    response
}

/// `http.Error`.
fn error(status: u16, message: &str) -> Response<Payload> {
    let mut response = plain(
        status,
        "text/plain; charset=utf-8",
        format!("{message}\n").into_bytes(),
    );
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

fn status_error(status: u16) -> Response<Payload> {
    error(status, &format!("runv8: {}", gohttp::status_text(status)))
}

/// What `net/http` itself answers a request it does not hand on.
fn refused(status: u16, message: &str) -> Response<Payload> {
    let content_type = if message.is_empty() {
        ""
    } else {
        "text/plain; charset=utf-8"
    };
    let mut response = plain(status, content_type, message.as_bytes().to_vec());
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    response
}

/// The status of a Host's error, as the Manager classifies it for the Front.
fn status_of(code: &str) -> u16 {
    match code {
        "queue_deadline_exceeded" | "deadline_exceeded" | "invoke_wait_exceeded" => 504,
        "js_exception" | "invalid_json" | "unsupported_async" => 500,
        "worker_busy"
        | "task_busy"
        | "task_terminating"
        | "unknown_task"
        | "task_not_initialized" => 503,
        _ => 502,
    }
}

/// Answers a request, once the answer before it is out of the way. `app` is filled when it goes
/// to the app: the connection is then out of `L`, and its caller brings it back. A connection
/// chosen to be closed gets no answer: the future waits to be dropped with it.
async fn serve(
    place: &Place,
    before: &Head,
    app: &mut FromApp,
    request: Request<Incoming>,
) -> Response<Payload> {
    let (front, socket) = (&place.front, &place.socket);
    let (parts, mut body) = request.into_parts();
    // `net/http` bounds the bytes of a head, `hyper` only what it has not yet parsed.
    let head: usize = parts.method.as_str().len()
        + parts
            .uri
            .path_and_query()
            .map_or(0, |path| path.as_str().len())
        + parts
            .headers
            .iter()
            .map(|(name, value)| name.as_str().len() + value.len() + 4)
            .sum::<usize>();
    // `hyper` copies the names out of what it read, and the method twice.
    let copies = 2 * parts.method.as_str().len()
        + parts
            .headers
            .iter()
            .map(|(name, _)| name.as_str().len())
            .sum::<usize>();
    // While the answer before is going out, a 503 for this request would land within it.
    let head_only = parts.method == Method::HEAD;
    if !before.written.get() {
        place.owes(head_only);
    }
    // Of lines that repeat a length, only one is in the map, which has room for all.
    if !place.head(head, copies, room::lines(&parts.headers)) {
        return pending().await;
    }
    if before.written.get() {
        // `hyper` reads on meanwhile, as far as the trailers of a body that is empty.
        if !body.is_end_stream() && !place.body(room::TRAILERS) {
            return pending().await;
        }
        before.answer_handed().await;
        place.owes(head_only);
        place.body(0);
    }
    if head > MAX_HEAD {
        return refused(431, "431 Request Header Fields Too Large");
    }
    // No tunnel is made, and what an app answers would be read as one.
    if parts.method == Method::CONNECT {
        return refused(501, "501 Not Implemented");
    }
    // `hyper` takes off `chunked` alone, the last there is.
    let mut encodings = parts.headers.get_all(header::TRANSFER_ENCODING).iter();
    if encodings
        .next()
        .is_some_and(|value| !value.as_bytes().eq_ignore_ascii_case(b"chunked"))
        || encodings.next().is_some()
    {
        return refused(501, "Unsupported transfer encoding");
    }
    let current = parts.version == Version::HTTP_11;
    let mut hosts = parts.headers.get_all(header::HOST).iter();
    let host = hosts.next();
    if hosts.next().is_some() {
        return refused(400, "400 Bad Request");
    }
    if current && host.is_none() {
        return refused(400, "400 Bad Request: missing required Host header");
    }
    let host = host.map_or(&b""[..], HeaderValue::as_bytes);
    if !host
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || b"!$%&'()*+,-.:;=[]_~".contains(b))
    {
        return refused(400, "400 Bad Request: malformed Host header");
    }
    let expects = parts
        .headers
        .get(header::EXPECT)
        .map(HeaderValue::as_bytes)
        .unwrap_or_default();
    if current
        && !expects.is_empty()
        && !expects
            .split(|b| matches!(b, b',' | b' ' | b'\t'))
            .any(|token| token.eq_ignore_ascii_case(b"100-continue"))
    {
        return refused(417, "");
    }
    if parts.method == Method::OPTIONS && parts.uri.path() == "*" {
        return plain(200, "", Vec::new());
    }
    if gohttp::request_path(parts.uri.path()).is_none() {
        return refused(400, "400 Bad Request");
    }

    // A length that leaves `MAX_DRAINED` or more past the first byte over the limit: as
    // `net/http`, nothing after that byte is waited for.
    let declared = body.size_hint().exact();
    let long = declared.is_some_and(|length| length > (MAX_REQUEST_BODY + MAX_DRAINED) as u64);
    // What `content`'s capacity doubles to at most: its weight is what it holds room for. Only the
    // piece that goes past the limit takes it further.
    let most = declared.map_or(MAX_REQUEST_BODY, |length| {
        length.min(MAX_REQUEST_BODY as u64) as usize
    });
    let mut content = Vec::new();
    let mut drained = 0;
    let mut whole = true;
    loop {
        let frame = match before.unless_left(body.frame()).await {
            Some(None) => break,
            Some(Some(Ok(frame))) => frame,
            Some(Some(Err(_))) | None => {
                return error(400, "runv8: read request body failed");
            }
        };
        let Ok(data) = frame.into_data() else {
            continue;
        };
        if content.len() <= MAX_REQUEST_BODY {
            let needed = content.len() + data.len();
            if needed > content.capacity() {
                // Grown as it comes, not to the declared length at once: a client that only
                // declares one takes no room.
                let capacity = (2 * content.capacity()).min(most).max(needed);
                content.reserve_exact(capacity - content.len());
            }
            content.extend_from_slice(&data);
            if !place.body(content.capacity()) {
                return pending().await;
            }
            if long && content.len() > MAX_REQUEST_BODY {
                whole = false;
                break;
            }
        } else {
            drained += data.len();
            if drained > MAX_DRAINED {
                whole = false;
                break;
            }
        }
    }
    before.unread.set(!whole);
    if content.len() > MAX_REQUEST_BODY {
        let mut response = error(413, "runv8: request body exceeds 512 KiB");
        if !whole {
            response
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("close"));
        }
        return response;
    }

    let Some(json) = input(&parts, &content) else {
        return status_error(503);
    };
    drop(content);
    // It weighs less now: nothing is closed for that.
    place.body(0);

    if socket.state.get() != State::Listening {
        return status_error(503);
    }
    if before.left.get() {
        return status_error(502);
    }
    let length = json.capacity();
    let weighs = place.weight.bytes();
    let mut connection = None;
    let answer = match front.host.call(&front.calls, &socket.grant, json, |seats, key| {
        // One seat for the call with its input, and what its connection weighs while the
        // request is with the app: taken together, given back apart.
        let mut call = seats.take(key, length + weighs)?;
        connection = Some(call.split(weighs));
        Some(call)
    }) {
        Ok(answer) => answer,
        // It stays in `L` while the refusal is written.
        Err(code) => return status_error(status_of(code)),
    };
    // Counted with the input from here on: it is not closed to make room.
    place.leave();
    app.connection = connection;
    let answered = before
        .unless_left(timeout(times::get().http_answer_time, answer))
        .await;
    let Some(Ok(Ok(Answered { result, held }))) = answered else {
        return status_error(502);
    };
    app.answer = held;
    let returned = match result {
        Ok(InvokeOutput::Json(output)) => gohttp::returned(&output, None),
        Ok(InvokeOutput::Bytes { metadata, body }) => gohttp::returned(&metadata, Some(body)),
        Err(code) => return status_error(status_of(code)),
    };
    match returned {
        Ok(returned) => response(&parts.method, returned),
        Err(message) => error(502, message),
    }
}

/// The input JSON of a request, or None when it is too long. What it is made from is gone when
/// it is made: beside the head, it is all that is held while the app answers.
fn input(parts: &Parts, content: &[u8]) -> Option<String> {
    let host = parts.uri.authority().map_or_else(
        || {
            parts
                .headers
                .get(header::HOST)
                .map_or(&b""[..], HeaderValue::as_bytes)
        },
        |authority| authority.as_str().as_bytes(),
    );
    let mut url = b"http://".to_vec();
    url.extend_from_slice(host);
    url.extend_from_slice(gohttp::request_path(parts.uri.path())?.as_bytes());
    if let Some(query) = parts.uri.query() {
        url.push(b'?');
        url.extend_from_slice(query.as_bytes());
    }
    // What `net/http` hands on of the headers: Host and the framing it has used are not there.
    let chunked = parts.headers.contains_key(header::TRANSFER_ENCODING);
    let mut headers = BTreeMap::<&str, Vec<&[u8]>>::new();
    for name in parts.headers.keys() {
        if name == header::HOST
            || name == header::TRANSFER_ENCODING
            || chunked && (name == header::TRAILER || name == header::CONTENT_LENGTH)
        {
            continue;
        }
        let mut values: Vec<&[u8]> = parts
            .headers
            .get_all(name)
            .iter()
            .map(HeaderValue::as_bytes)
            .collect();
        if name == header::CONTENT_LENGTH {
            values.dedup();
        }
        headers.insert(name.as_str(), values);
    }
    if headers
        .get("pragma")
        .is_some_and(|list| list[0] == b"no-cache")
    {
        headers
            .entry("cache-control")
            .or_insert_with(|| vec![b"no-cache"]);
    }
    let input = Input {
        method: parts.method.as_str(),
        url: &url,
        headers: &headers,
        body: content,
    };
    // With `headerValues` and then without, and each time, for a body that is not UTF-8, as
    // Base64 and then as text.
    let forms: &[bool] = match std::str::from_utf8(content) {
        Ok(_) => &[false],
        Err(_) => &[false, true],
    };
    [true, false]
        .into_iter()
        .flat_map(|values| forms.iter().map(move |&lost| (values, lost)))
        .map(|(values, lost)| gohttp::input_json(&input, values, lost))
        .find(|json| json.len() <= MAX_INPUT)
}

/// What `net/http` writes for what the Front gives it.
fn response(method: &Method, returned: Returned) -> Response<Payload> {
    let Returned {
        status,
        mut headers,
        body,
    } = returned;
    let allowed = status >= 200 && status != 204 && status != 304;
    let head = method == Method::HEAD;
    let encoded = headers
        .remove("Transfer-Encoding")
        .is_some_and(|values| !values[0].is_empty());
    // No trailers are written: the fields it names stand in the head.
    headers.remove("Trailer");
    // As `net/http` reads it: a sign may stand before the digits, and it is an `int64`.
    let given = headers.remove("Content-Length");
    let declared = given
        .as_ref()
        .and_then(|values| values[0].parse::<i64>().ok())
        .and_then(|length| u64::try_from(length).ok());
    // A length that is no number is dropped, and none is said in its place.
    let bad_length = declared.is_none() && given.is_some();
    // A body longer than declared is refused at its first write: nothing is sniffed from it.
    let longer = declared.is_some_and(|declared| body.len() as u64 > declared);
    let shorter = declared.is_some_and(|declared| (body.len() as u64) < declared);
    let cut = allowed && !head && (longer || shorter && body.is_empty());
    if allowed && let Some(declared) = declared {
        // In digits only: `hyper` takes no other for a length.
        headers.insert("Content-Length".to_owned(), vec![declared.to_string()]);
    }
    if status == 304 {
        headers.remove("Content-Type");
    }
    if allowed
        && !encoded
        && !longer
        && !headers.contains_key("Content-Type")
        && headers
            .get("Content-Encoding")
            .is_none_or(|values| values[0].is_empty())
        && !body.is_empty()
    {
        headers.insert(
            "Content-Type".to_owned(),
            vec![gohttp::content_type(&body).to_owned()],
        );
    }
    let length = body.len();
    let mut exact = true;
    let mut send = Vec::new();
    if !allowed {
    } else if head {
        if declared.is_none() && !bad_length && !encoded && (1..=BUFFERED_BODY).contains(&length) {
            headers.insert("Content-Length".to_owned(), vec![length.to_string()]);
        }
    } else if cut {
        // Longer than declared, or nothing where a length was declared: as `net/http`, only the
        // head is written, and the connection closes.
        exact = false;
    } else if shorter {
        // Left to read the length from the head, `hyper` closes after a body short of it.
        exact = false;
        send = body;
    } else if declared.is_some() {
        send = body;
    } else {
        exact = !encoded && !bad_length && length <= BUFFERED_BODY;
        send = body;
    }
    let data = (!send.is_empty()).then(|| Bytes::from(send));
    let mut response = Response::new(Payload {
        data,
        exact,
        cut,
        head: None,
    });
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
    *response.status_mut() = status;
    let out = response.headers_mut();
    for (name, values) in headers {
        let Ok(name) = HeaderName::from_bytes(name.as_bytes()) else {
            continue;
        };
        for value in values {
            if let Ok(value) = HeaderValue::from_bytes(value.as_bytes()) {
                out.append(&name, value);
            }
        }
    }
    response
}
