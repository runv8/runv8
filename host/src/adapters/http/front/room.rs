//! What a connection weighs, and `L`, the room of the connections that wait for the other side.
//!
//! A connection's weight is its own. It is in `L` while the connection waits, with the calls'
//! input while its request is with the app, and nowhere once the connection has gone. A Pod's
//! connections in `L` stand in a queue, the longest waiting first. When `L` holds more than its
//! size, the Pod that weighs most there loses the first of its queue, dropped on the spot, after
//! a 503 when a request on it is still owed an answer and the client has taken all sent before.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::os::fd::RawFd;
use std::rc::Rc;

use hyper::header::HeaderMap;

use super::{FromApp, Front, Socket};

/// What a connection weighs before any head: about 18 KiB for one that only waits, and the
/// 16 KiB `hyper` reserves ahead of its reads, which is all that comes to while a read gives
/// no more than `MAX_READ`.
pub(super) const CONNECTION: usize = (18 << 10) + (16 << 10);
pub(super) const MAX_READ: usize = 8 << 10;
/// What a line of a head takes: in a header map, and of what `hyper` reserves to write it.
const LINE: usize = 160;
/// The status line of an answer, and the lines `hyper` adds to its head.
const STATUS: usize = 256;
/// The most the trailers of a request's body take: `hyper` bounds them to 16 KiB, in as many
/// lines as a head.
pub(super) const TRAILERS: usize = (32 << 10) + LINE * super::MAX_HEADERS;
/// The 503 of a request whose connection is closed to make room before it has an answer.
const NO_ROOM: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\n\
    Content-Type: text/plain; charset=utf-8\r\n\
    X-Content-Type-Options: nosniff\r\n\
    Connection: close\r\n\
    Content-Length: 27\r\n\
    \r\n\
    runv8: Service Unavailable\n";
/// The length of its body, which a HEAD does not get.
const NO_ROOM_BODY: usize = 27;

/// The price of `read` bytes of a head, whatever they are. `hyper` reads a head into a buffer
/// that grows by doubling, with as much before it, at most, of heads it is done with: that is
/// four times what is over the first `MAX_READ`, which `CONNECTION` has room for.
fn read_price(read: usize) -> usize {
    4 * read.saturating_sub(MAX_READ)
}

/// The most the heads of requests, or of answers, have come to: in price of their bytes and in
/// lines, which can be of two heads. Buffers and maps stay as large with the connection.
#[derive(Default)]
struct Heads {
    bytes: Cell<usize>,
    lines: Cell<usize>,
}

impl Heads {
    fn add(&self, bytes: usize, lines: usize) {
        self.bytes.set(self.bytes.get().max(bytes));
        self.lines.set(self.lines.get().max(lines));
    }

    /// An answer's: its bytes as sent, twice, which this returns once.
    fn add_answer(&self, headers: &HeaderMap) -> usize {
        let mut bytes = STATUS;
        for (name, value) in headers {
            bytes += name.as_str().len() + value.len() + 4;
        }
        self.add(2 * bytes, lines(headers));
        bytes
    }
}

/// The lines a header map has room for.
pub(super) fn lines(headers: &HeaderMap) -> usize {
    headers.capacity().max(headers.len())
}

/// What a connection weighs. It changes only through its `Place`, which keeps `L`'s sums.
pub(super) struct Weight {
    /// The connection's number among its socket's.
    number: u64,
    /// Its socket, which is open for as long as the connection is in `L` or is being polled.
    fd: RawFd,
    /// Its turn in its socket's queue, while it is in `L`.
    turn: Cell<Option<u64>>,
    /// The bytes read while a head was awaited, since the last head.
    read: Cell<usize>,
    requests: Heads,
    answers: Heads,
    /// The request's body being collected.
    body: Cell<usize>,
    /// The answer being written: what is held of it, and what the kernel has taken.
    writing: Cell<usize>,
    /// What the kernel held to send when it was last asked.
    unsent: Cell<usize>,
    /// Chosen to be closed while it was being polled: its task drops it.
    chosen: Cell<bool>,
    /// A request whose head is read and whose answer can be written next, none of it being
    /// begun: whether it is a HEAD.
    owed: Cell<Option<bool>>,
}

impl Weight {
    pub(super) fn bytes(&self) -> usize {
        CONNECTION
            + self.requests.bytes.get().max(read_price(self.read.get()))
            + self.answers.bytes.get()
            + LINE * (self.requests.lines.get() + self.answers.lines.get())
            + self.body.get()
            + self.writing.get()
            + self.unsent.get()
    }

    pub(super) fn chosen(&self) -> bool {
        self.chosen.get()
    }

    /// Before a connection is closed to make room. When the kernel still holds bytes to send
    /// for it, the client is not taking them: the close throws them away. Otherwise a request
    /// that is owed an answer gets a 503, as far as it goes at once. Where the kernel does not
    /// say what it holds, the connection is only closed.
    fn before_close(&self) {
        let Some(held) = queued(self.fd) else {
            return;
        };
        if held == 0 {
            if let Some(head_only) = self.owed.take() {
                refuse(self.fd, head_only);
            }
            return;
        }
        let at_once = libc::linger {
            l_onoff: 1,
            l_linger: 0,
        };
        // SAFETY: a linger of the size given, for a descriptor we hold.
        unsafe {
            libc::setsockopt(
                self.fd,
                libc::SOL_SOCKET,
                libc::SO_LINGER,
                std::ptr::from_ref(&at_once).cast(),
                size_of::<libc::linger>() as libc::socklen_t,
            )
        };
    }
}

/// Writes the 503 on a socket about to be closed, without waiting. What has arrived and is not
/// read, of a body for one, is then thrown away: a close over it would reset the connection,
/// and the client could lose the answer. The close is not put off for what arrives later.
fn refuse(fd: RawFd, head_only: bool) {
    let length = NO_ROOM.len() - if head_only { NO_ROOM_BODY } else { 0 };
    // SAFETY: at least `length` bytes are read of `NO_ROOM`; with `MSG_TRUNC`, TCP writes
    // nothing to the buffer of a receive. The descriptor is one we hold.
    unsafe {
        libc::send(
            fd,
            NO_ROOM.as_ptr().cast(),
            length,
            libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
        );
        libc::recv(
            fd,
            std::ptr::null_mut(),
            // All a receive buffer holds: the kernel doubles what is set.
            2 * super::RECEIVE_BUFFER as usize,
            libc::MSG_TRUNC | libc::MSG_DONTWAIT,
        );
    }
}

/// The bytes the kernel holds to send on a socket, those not yet acknowledged among them
/// (`SIOCOUTQ`). None when it does not say.
fn queued(fd: RawFd) -> Option<usize> {
    let mut bytes: libc::c_int = 0;
    // SAFETY: SIOCOUTQ writes an int, for a descriptor we hold.
    let asked = unsafe { libc::ioctl(fd, libc::TIOCOUTQ, &mut bytes) };
    (asked == 0).then(|| usize::try_from(bytes).unwrap_or(0))
}

/// A Pod's connections in `L`, by their turn, and what they weigh together.
#[derive(Default)]
pub(super) struct Queue {
    connections: BTreeMap<u64, Rc<Weight>>,
    bytes: usize,
}

/// A connection among the rooms.
#[derive(Clone)]
pub(super) struct Place {
    pub(super) front: Rc<Front>,
    pub(super) socket: Rc<Socket>,
    pub(super) weight: Rc<Weight>,
}

impl Place {
    /// The place of a new connection, not yet in `L`.
    pub(super) fn new(front: &Rc<Front>, socket: &Rc<Socket>, number: u64, fd: RawFd) -> Self {
        Self {
            front: Rc::clone(front),
            socket: Rc::clone(socket),
            weight: Rc::new(Weight {
                number,
                fd,
                turn: Cell::new(None),
                read: Cell::new(0),
                requests: Heads::default(),
                answers: Heads::default(),
                body: Cell::new(0),
                writing: Cell::new(0),
                unsent: Cell::new(0),
                chosen: Cell::new(false),
                owed: Cell::new(None),
            }),
        }
    }

    pub(super) fn number(&self) -> u64 {
        self.weight.number
    }

    /// A new connection waits from now. `L` is made to fit, without closing this one.
    pub(super) fn accepted(&self) {
        self.enter();
        self.front.fit(&self.weight, true);
    }

    /// Goes to the tail of its queue.
    fn enter(&self) {
        let turn = self.front.turns.get() + 1;
        self.front.turns.set(turn);
        self.weight.turn.set(Some(turn));
        let mut queue = self.socket.queue.borrow_mut();
        queue.connections.insert(turn, Rc::clone(&self.weight));
        let bytes = self.weight.bytes();
        queue.bytes += bytes;
        self.front.weighs(self.front.waiting.get() + bytes);
    }

    /// Leaves `L`, when it is there.
    pub(super) fn leave(&self) {
        self.front.take_out(&self.socket, &self.weight);
    }

    /// Changes what the connection weighs, wherever it is: whether it weighs more now.
    fn change(&self, change: impl FnOnce(&Weight)) -> bool {
        let before = self.weight.bytes();
        change(&self.weight);
        let after = self.weight.bytes();
        if self.weight.turn.get().is_some() {
            let mut queue = self.socket.queue.borrow_mut();
            queue.bytes = queue.bytes - before + after;
            self.front.weighs(self.front.waiting.get() - before + after);
        }
        after > before
    }

    /// A change by what is read of the connection. One that grew makes `L` fit, with this one
    /// among those that may be closed: false when it is, and nothing more is to be done of it.
    fn grow(&self, change: impl FnOnce(&Weight)) -> bool {
        if self.change(change) {
            self.front.fit(&self.weight, false);
        }
        !self.weight.chosen()
    }

    /// The first read since an answer: it waits from now.
    pub(super) fn waits_anew(&self) {
        if self.weight.turn.get().is_some() {
            self.leave();
            self.enter();
        }
    }

    /// So many bytes have been read while a head is awaited. As `grow`.
    pub(super) fn head_read(&self, bytes: usize) -> bool {
        self.grow(|weight| weight.read.set(weight.read.get() + bytes))
    }

    /// The head that was awaited is whole: its parts come to `bytes`, in `lines` lines, and
    /// the copies made of them to `copies`. What was read for it can be more. As `grow`.
    pub(super) fn head(&self, bytes: usize, copies: usize, lines: usize) -> bool {
        self.grow(|weight| {
            let read = weight.read.take().max(bytes);
            weight.requests.add(read_price(read) + copies, lines);
        })
    }

    /// A request is owed an answer, which is the next thing to be written: until `answered`, a
    /// close to make room writes a 503 first.
    pub(super) fn owes(&self, head_only: bool) {
        self.weight.owed.set(Some(head_only));
    }

    /// No 503 is to be written any more: something else is under way.
    pub(super) fn owes_nothing(&self) {
        self.weight.owed.set(None);
    }

    /// The body being collected takes `bytes`. As `grow`.
    pub(super) fn body(&self, bytes: usize) -> bool {
        self.grow(|weight| weight.body.set(bytes))
    }

    /// An answer of `length` bytes beside its head is about to be written, those before it all
    /// handed over. A connection whose request was with the app comes back to the tail of `L`.
    /// `L` is made to fit, without closing this one.
    pub(super) fn answered(&self, headers: &HeaderMap, length: usize, app: FromApp) {
        self.weight.owed.set(None);
        self.change(|weight| {
            let head = weight.answers.add_answer(headers);
            weight.body.set(0);
            // While it is written there is the answer held here, and what the kernel has of it
            // and its head.
            weight.writing.set(2 * length + head);
            weight.unsent.set(queued(weight.fd).unwrap_or(0));
        });
        if app.connection.is_some() {
            self.enter();
        }
        // Only now that `L` counts the answer is its room given back.
        drop(app);
        self.front.fit(&self.weight, true);
    }

    /// The kernel has all of the answer written: the connection weighs no more than as it was
    /// begun.
    pub(super) fn handed(&self) {
        self.change(|weight| {
            weight.writing.set(0);
            weight.unsent.set(queued(weight.fd).unwrap_or(0));
        });
    }
}

impl Front {
    fn weighs(&self, waiting: usize) {
        self.waiting.set(waiting);
        if let Some(counters) = &self.counters {
            counters.waiting(waiting);
        }
    }

    /// Takes a connection of the socket out of `L`, when it is there.
    fn take_out(&self, socket: &Socket, weight: &Weight) {
        let Some(turn) = weight.turn.take() else {
            return;
        };
        let mut queue = socket.queue.borrow_mut();
        queue.connections.remove(&turn);
        let bytes = weight.bytes();
        queue.bytes -= bytes;
        self.weighs(self.waiting.get() - bytes);
    }

    /// While `L` holds more than its size, closes the connection that has waited longest of the
    /// Pod that weighs most there. `this` is the connection at hand: with `spare`, it is not
    /// the one closed; without, it may be, and is then only marked, for its task to drop it.
    /// Nothing of the rooms or a socket's tables is borrowed where a connection is dropped.
    fn fit(&self, this: &Rc<Weight>, spare: bool) {
        while self.waiting.get() > self.waiting_most {
            let heaviest = self
                .sockets
                .borrow()
                .values()
                .filter_map(|socket| {
                    let queue = socket.queue.borrow();
                    let first = queue
                        .connections
                        .values()
                        .find(|weight| !(spare && Rc::ptr_eq(weight, this)))?;
                    Some((queue.bytes, Rc::clone(socket), Rc::clone(first)))
                })
                .max_by_key(|(bytes, ..)| *bytes);
            let Some((_, socket, weight)) = heaviest else {
                return;
            };
            if let Some(counters) = &self.counters {
                counters.closed_to_make_room();
            }
            self.take_out(&socket, &weight);
            weight.before_close();
            if Rc::ptr_eq(&weight, this) {
                weight.chosen.set(true);
                continue;
            }
            let closer = socket.connections.borrow().get(&weight.number).cloned();
            if let Some(closer) = closer {
                closer.close();
            }
        }
    }
}
