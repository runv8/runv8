//! The connections of `fetch()`. `hyper` speaks HTTP/1.1 on each and is polled only by the
//! request that has it: no task of its own runs one, so dropping a request drops its connection,
//! made or still being made, and nothing is left behind it.
//!
//! Between two requests a connection waits in one list (`Idle`), for its Worker alone. Nothing
//! reads it there: what has come on it meanwhile is looked for as it is taken. An answer nobody
//! asked for that comes only after that can be read as the answer to the next request on it: only
//! the peer of that connection can send one.

use std::collections::VecDeque;
use std::future::{Future, poll_fn, ready};
use std::io::{self, IoSlice};
use std::os::fd::{AsRawFd, RawFd};
use std::pin::{Pin, pin};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use ::tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use ::tokio::net::TcpStream;
use ::tokio::sync::Notify;
use ::tokio::task::coop::unconstrained;
use ::tokio::time::{Instant, sleep_until};
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::client::conn::{TrySendError, http1};
use hyper_util::rt::TokioIo;

use super::workerd::{Io, Line, Watched};
use super::workerd_tls as tls;
use crate::adapters::settings::times;
use crate::driver::host_runtime::room::Hold;
use crate::driver::net::tokio::{MAX_HEAD, Refused};
use crate::driver::net::{FAILED_NO_ROOM, MAX_HEADERS, Owner, lock};

/// Where a request goes. A connection is used again only for the same.
#[derive(PartialEq, Eq)]
pub(crate) struct Destination {
    /// Whether the URL is `https:`.
    pub(crate) tls: bool,
    /// The name, and the port unless it is the scheme's.
    pub(crate) authority: String,
}

pub(crate) type Request = hyper::Request<Full<Bytes>>;

/// An open connection. Dropped, its socket is closed, and then its room is given back.
pub(crate) struct Connection {
    sender: http1::SendRequest<Full<Bytes>>,
    /// Moves the bytes, for as long as it is polled. None once the connection has ended.
    /// Boxed: `Idle` moves connections about.
    driver: Option<Box<http1::Connection<TokioIo<Watched>, Full<Bytes>>>>,
    /// Holds the room, so it comes after what holds the socket.
    line: Line,
    /// The descriptor `driver` owns.
    socket: RawFd,
    /// Where what TLS has read ends among its records. Without TLS it stays between two.
    record: Arc<Mutex<Record>>,
    /// Whether TLS is spoken on it.
    tls: bool,
    /// Whether it waits for a next request: set as it is kept, cleared as it is taken.
    waits: bool,
}

/// One that is closed while it waits, at the end of its time, for room, or as its Worker or the
/// Host's use of it ends, first says so to a TLS peer with a `close_notify`. That is tried once:
/// what the socket does not take at once is lost, and nothing is waited for or read. A peer that
/// has closed, or has sent anything meanwhile, is told nothing.
impl Drop for Connection {
    fn drop(&mut self) {
        if !(self.waits && self.tls && self.driver.is_some() && self.quiet()) {
            return;
        }
        let Some(driver) = self.driver.take() else {
            return;
        };
        // Shut down here: `hyper`, polled for it, would read as well.
        let mut io = driver.into_parts().io.into_inner();
        let shutdown = poll_fn(|cx| Pin::new(&mut io).poll_shutdown(cx));
        // Unconstrained: a task that closes many would otherwise use up what tokio lets it do
        // at a time, and the rest would not be written to.
        let _ = pin!(unconstrained(shutdown)).poll(&mut Context::from_waker(Waker::noop()));
    }
}

impl Connection {
    /// HTTP/1.1 on `stream`, over TLS when there is a name to check the peer by. `room` is held
    /// until the connection is closed. With TLS it takes the peer's certificates too, and an
    /// error that says `Refused` means there was no room for them.
    pub(crate) async fn new(
        stream: TcpStream,
        server_name: Option<&str>,
        room: Hold,
    ) -> io::Result<Self> {
        let socket = stream.as_raw_fd();
        let record = Arc::default();
        let io: Box<dyn Io + Send> = match server_name {
            Some(name) => {
                let stream = Records {
                    stream,
                    record: Arc::clone(&record),
                };
                let stream = tls::connect(stream, tls::config()?, name).await?;
                // `rustls` keeps them, as long as the peer made them, while the connection lasts.
                let chain = stream.get_ref().1.peer_certificates().unwrap_or_default();
                if !room.add(chain.iter().map(|one| size_of_val(one) + one.len()).sum()) {
                    return Err(io::Error::other(Refused(FAILED_NO_ROOM)));
                }
                Box::new(stream)
            }
            None => Box::new(stream),
        };
        let line = Line::new(room);
        let (sender, driver) = http1::Builder::new()
            .title_case_headers(true)
            // Flattened, a body would be copied into a buffer that stays with the connection.
            .writev(true)
            .max_headers(MAX_HEADERS)
            .max_buf_size(MAX_HEAD)
            .handshake(TokioIo::new(Watched::new(io, line.clone())))
            .await
            .map_err(io::Error::other)?;
        Ok(Self {
            sender,
            driver: Some(Box::new(driver)),
            line,
            socket,
            record,
            tls: server_name.is_some(),
            waits: false,
        })
    }

    /// Sends a request and waits for the response head.
    pub(crate) async fn send(
        &mut self,
        request: Request,
    ) -> Result<hyper::Response<Incoming>, Box<TrySendError<Request>>> {
        self.line.request(head_length(&request));
        let response = self.sender.try_send_request(request);
        let response = self.drive(response).await;
        if response.is_ok() {
            self.line.answered();
        }
        response.map_err(Box::new)
    }

    /// Whether no byte of a response to the last request has come.
    pub(crate) fn unanswered(&self) -> bool {
        self.line.unanswered()
    }

    /// Runs `work` with the connection polled beside it.
    pub(crate) async fn drive<T>(&mut self, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        poll_fn(|cx| {
            if let Some(driver) = &mut self.driver
                && Pin::new(driver).poll(cx).is_ready()
            {
                self.driver = None;
            }
            work.as_mut().poll(cx)
        })
        .await
    }

    /// Whether the next request can go on it, asked once a response's body has been read to its
    /// end: all of the request is written, `hyper` takes another, it has found nothing more from
    /// the peer, and TLS holds no part of a record, the rest of which would answer the next
    /// request.
    pub(crate) async fn reusable(&mut self) -> bool {
        // Polled once more: `hyper` ends a connection on which it then finds more.
        self.drive(ready(())).await;
        self.driver.is_some()
            && self.sender.is_ready()
            && self.line.reusable()
            && lock(&self.record).head == 0
    }

    /// Whether nothing has come for one that waits, neither bytes nor the peer's end.
    fn quiet(&self) -> bool {
        let mut byte = 0_u8;
        // SAFETY: one writable byte, on a socket that `driver`, still there, owns.
        let seen = unsafe {
            libc::recv(
                self.socket,
                (&raw mut byte).cast(),
                1,
                libc::MSG_PEEK | libc::MSG_DONTWAIT,
            )
        };
        seen < 0 && io::Error::last_os_error().kind() == io::ErrorKind::WouldBlock
    }
}

/// Follows the records of TLS in what is read: each is a head of 5 bytes, the last two of which
/// say how long the rest is.
#[derive(Default)]
struct Record {
    /// The bytes of a head that have come, none between two records.
    head: u8,
    /// The length the head says, as far as it has, and then what of it is still to come.
    left: usize,
}

impl Record {
    fn read(&mut self, mut bytes: &[u8]) {
        while let Some((&first, rest)) = bytes.split_first() {
            if self.head < 5 {
                if self.head >= 3 {
                    self.left = self.left << 8 | usize::from(first);
                }
                self.head += 1;
                bytes = rest;
            } else {
                let some = self.left.min(bytes.len());
                self.left -= some;
                bytes = &bytes[some..];
            }
            if self.head == 5 && self.left == 0 {
                self.head = 0;
            }
        }
    }
}

/// The socket under TLS: what `rustls` keeps of a record that has come in part is not seen from
/// outside it, so what it reads is followed here.
struct Records {
    stream: TcpStream,
    record: Arc<Mutex<Record>>,
}

impl AsyncRead for Records {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let read = Pin::new(&mut this.stream).poll_read(cx, buf);
        lock(&this.record).read(&buf.filled()[before..]);
        read
    }
}

impl AsyncWrite for Records {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

/// The length of a request's head as it is sent.
fn head_length(request: &Request) -> usize {
    let path = request.uri().path_and_query();
    let fields: usize = request
        .headers()
        .iter()
        .map(|(name, value)| name.as_str().len() + value.len() + 4)
        .sum();
    request.method().as_str().len()
        + path.map_or(1, |path| path.as_str().len())
        + " HTTP/1.1\r\n\r\n ".len()
        + fields
}

struct Kept {
    /// What its Worker holds of the room is counted here, and no other Worker's is.
    worker: Arc<AtomicUsize>,
    to: Destination,
    until: Instant,
    connection: Connection,
}

/// The connections that wait for a next request, of all Workers.
#[derive(Default)]
pub(crate) struct Idle {
    /// The one that has waited longest first. Room is given back with this locked, so it is not
    /// to be locked with the room's lock held.
    kept: Mutex<VecDeque<Kept>>,
    added: Notify,
}

impl Idle {
    /// Keeps a connection for its Worker's next request to the same place while the request is
    /// still wanted. The check is made with the list locked so none stays behind its Worker.
    pub(crate) fn put(&self, owner: &Owner, to: Destination, mut connection: Connection) {
        connection.waits = true;
        let mut kept = lock(&self.kept);
        if !owner.stopped() {
            kept.push_back(Kept {
                worker: Arc::clone(owner.held()),
                to,
                until: Instant::now() + times::get().fetch_idle_time,
                connection,
            });
            self.added.notify_one();
        }
    }

    /// The Worker's newest connection to `to` that can still be used. Those found that cannot be
    /// are closed.
    pub(crate) fn take(&self, worker: &Arc<AtomicUsize>, to: &Destination) -> Option<Connection> {
        let mut kept = lock(&self.kept);
        // From the newest: removing one moves none of those still to be seen.
        for at in (0..kept.len()).rev() {
            if Arc::ptr_eq(&kept[at].worker, worker) && kept[at].to == *to {
                let one = kept.remove(at)?;
                if Instant::now() < one.until && one.connection.quiet() {
                    let mut connection = one.connection;
                    connection.waits = false;
                    return Some(connection);
                }
            }
        }
        None
    }

    /// Closes the connection of the Worker that has waited longest. False when it has none.
    pub(crate) fn close_one(&self, worker: &Arc<AtomicUsize>) -> bool {
        let mut kept = lock(&self.kept);
        let at = kept
            .iter()
            .position(|one| Arc::ptr_eq(&one.worker, worker));
        at.and_then(|at| kept.remove(at)).is_some()
    }

    /// Closes every connection of the Worker.
    pub(crate) fn close_all(&self, worker: &Arc<AtomicUsize>) {
        lock(&self.kept).retain(|one| !Arc::ptr_eq(&one.worker, worker));
    }

    /// Closes every connection.
    pub(crate) fn clear(&self) {
        lock(&self.kept).clear();
    }

    /// Closes each connection as its time ends, for as long as this is polled.
    pub(crate) async fn expire(&self) {
        loop {
            let first = lock(&self.kept).front().map(|one| one.until);
            let Some(until) = first else {
                self.added.notified().await;
                continue;
            };
            sleep_until(until).await;
            let mut kept = lock(&self.kept);
            while kept.front().is_some_and(|one| one.until <= Instant::now()) {
                kept.pop_front();
            }
        }
    }
}
