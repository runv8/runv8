//! The net thread. It runs a `current_thread` runtime; on the road the Manager passes the Pods'
//! listening sockets, and the requests accepted on them are tasks on it (`front.rs`).

use std::cell::Cell;
use std::collections::VecDeque;
use std::future::pending;
use std::rc::Rc;

use ::tokio::io::unix::AsyncFd;
use ::tokio::sync::Notify;
use ::tokio::task::coop::consume_budget;
use ::tokio::task::{AbortHandle, LocalSet, spawn_local};

use super::front::{Front, Said};
use super::*;

/// Starts the net thread. What can fail does so here, where the road is still dropped with it.
/// It accepts, for `front`, the requests of the Pods whose sockets the Manager passes; with
/// `front` goes what the connections that wait may weigh.
pub(super) fn start(
    asked: AskReceiver,
    road: OwnedFd,
    front: (FrontHost, usize),
) -> io::Result<()> {
    let runtime = ::tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()?;
    let road = {
        let _inside = runtime.enter();
        AsyncFd::new(road)?
    };
    thread::Builder::new()
        .name("runv8-net".to_owned())
        .spawn(move || {
            let served = serve(asked, road, front);
            LocalSet::new().block_on(&runtime, served);
        })?;
    Ok(())
}

// ---- the road ----

/// A message of the road.
fn message(kind: u8, argument: u8, number: u64) -> Vec<u8> {
    let mut message = Vec::with_capacity(ROAD_HEADER);
    message.extend([kind, argument, 0, 0]);
    message.extend(0_u32.to_le_bytes());
    message.extend(number.to_le_bytes());
    message
}

/// The road as the connections use it: what goes out on it.
///
/// A write has no time of its own: the writer waits as long as the Manager does not read, until
/// the road ends. What can wait to be written is bounded by what is alive: "ready" by one, and
/// "listening" and "closed" by one of each for a socket passed.
struct Road {
    /// Wakes the writer: there is something to write.
    queued: Notify,
    waiting: Mutex<Waiting>,
}

struct Waiting {
    alive: bool,
    /// "ready", "listening" and "closed", in the order said.
    said: VecDeque<Vec<u8>>,
}

impl Waiting {
    /// What goes out next.
    fn next(&self) -> Option<&Vec<u8>> {
        self.said.front()
    }

    /// The socket has taken what `next` gave.
    fn written(&mut self) {
        self.said.pop_front();
    }
}

impl Road {
    /// Says "ready", "listening" or "closed": on a road that has ended, to no one.
    fn say(&self, kind: u8, argument: u8, number: u64) {
        let mut waiting = lock(&self.waiting);
        if waiting.alive {
            waiting.said.push_back(message(kind, argument, number));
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

    fn lose(&self) {
        let mut waiting = lock(&self.waiting);
        waiting.alive = false;
        waiting.said.clear();
    }
}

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
    shared.road.lose();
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
    loop {
        // As the writer: the task gives way however fast messages come.
        consume_budget().await;
        let Ok(mut ready) = fd.readable().await else {
            break;
        };
        // The Manager's longest message is ROAD_LISTEN, with the names its socket goes by.
        let mut message = [0_u8; 1024];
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
        let kind = message[0];
        let mut number = [0_u8; 8];
        number.copy_from_slice(&message[8..ROAD_HEADER]);
        let number = u64::from_le_bytes(number);
        match (kind, passed) {
            (ROAD_GRANTS, Some(table)) => shared.front.grants(&table),
            (ROAD_LISTEN, Some(socket)) => {
                let Some(listen) = get_listen(&message[ROAD_HEADER..length]) else {
                    break;
                };
                // A number is passed once.
                if !shared.front.listen(number, listen, socket) {
                    break;
                }
            }
            (ROAD_UNLISTEN, None) => shared.front.unlisten(number),
            _ => break,
        }
    }
    end_road(&shared, &fd);
}

// ---- the thread ----

struct Shared {
    road: Arc<Road>,
    front: Rc<Front>,
    /// The tasks that write and read the road, while it lasts.
    halves: Cell<Option<[AbortHandle; 2]>>,
}

async fn serve(
    asked: AskReceiver,
    road: AsyncFd<OwnedFd>,
    (host, waiting_most): (FrontHost, usize),
) {
    let out = Arc::new(Road {
        queued: Notify::new(),
        waiting: Mutex::new(Waiting {
            alive: true,
            said: VecDeque::new(),
        }),
    });
    let road_of_front = Arc::clone(&out);
    let shared = Rc::new(Shared {
        road: out,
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
    // The road is registered with the runtime and about to be read.
    shared.road.say(ROAD_READY, 0, 0);
    let road = Rc::new(road);
    // Neither runs before this thread first waits, below.
    let writer = spawn_local(write_road(Rc::clone(&shared), Rc::clone(&road)));
    let reader = spawn_local(read_road(Rc::clone(&shared), road));
    shared
        .halves
        .set(Some([writer.abort_handle(), reader.abort_handle()]));
    spawn_local(answer_asks(shared, asked));
    // The thread serves for as long as the process runs.
    pending::<()>().await;
}

async fn answer_asks(shared: Rc<Shared>, mut asked: AskReceiver) {
    while let Some(ask) = asked.recv().await {
        match ask {
            Ask::Check { grace, answer } => answer(shared.front.calls.overdue(grace)),
            Ask::Drain => shared.front.drain(),
        }
    }
}

/// Whether a head says that its connection closes.
pub(super) fn says_close(headers: &hyper::header::HeaderMap) -> bool {
    headers
        .get_all(hyper::header::CONNECTION)
        .iter()
        .any(|value| {
            value
                .as_bytes()
                .split(|byte| *byte == b',')
                .any(|token| token.trim_ascii().eq_ignore_ascii_case(b"close"))
        })
}
