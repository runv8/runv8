//! The Host's network: the requests it accepts itself (`net/front.rs`).
//!
//! One thread per Host does all of it, so that neither it nor a worker ever waits for a peer. It
//! talks to the Manager over one `SOCK_SEQPACKET` socket, the road, that the Manager passes on
//! the invoke connection. The thread is in `net/tokio.rs`.

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use ::tokio::sync::mpsc;

use crate::host_runtime::front::FrontHost;
use crate::host_runtime::room::Seats;

mod front;
mod gohttp;
mod tokio;

/// The Manager passes, once and first, the words this Host reads.
const ROAD_GRANTS: u8 = b'G';
/// The Manager passes a Pod's listening socket under a number of its own, with the word that
/// names the task, whose tasks the word's numbers are and the Pod's sandbox (`get_listen`); the
/// Host says that it accepts on it; the Manager takes it back, and what is left on it is cut. The
/// Host says once, for each number, that it holds nothing of it: the argument is why
/// (`front::Closed`).
const ROAD_LISTEN: u8 = b'L';
const ROAD_LISTENING: u8 = b'l';
const ROAD_UNLISTEN: u8 = b'U';
const ROAD_CLOSED: u8 = b'c';
/// The Host says it reads the road, once: the Manager passes sockets from then on.
const ROAD_READY: u8 = b'R';
/// The header of a road message: kind, argument, two zero bytes, the length of what follows and
/// the request's number, little endian.
const ROAD_HEADER: usize = 16;

/// The sizes of the Host's three rooms, in bytes, as the Manager gives them.
#[derive(Clone, Copy)]
pub(crate) struct Sizes {
    input: usize,
    pub(crate) answer: usize,
    /// `L`, the connections that wait.
    waiting: usize,
}

impl Sizes {
    /// From `input,answer,waiting`.
    pub(crate) fn parse(value: &str) -> Option<Self> {
        let sizes: Option<Vec<usize>> = value.split(',').map(|size| size.parse().ok()).collect();
        match sizes?.as_slice() {
            &[input, answer, waiting] => Some(Self {
                input,
                answer,
                waiting,
            }),
            _ => None,
        }
    }

    /// The seats of the calls the Host holds, by both ways they come.
    pub(crate) fn seats(self) -> Arc<Seats> {
        Seats::new(front::MAX_CALLS, self.input)
    }
}

/// Sees to what the network needs, before the Host says it is ready: one that cannot have it does
/// not start. Later, its tasks would go with it.
pub(crate) fn prepare() -> io::Result<()> {
    raise_descriptor_limit().inspect_err(|error| eprintln!("runv8-host: cannot start: {error}"))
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

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Takes the road the Manager passed and starts the net thread; `asked` is where the Host's asks
/// come.
pub(crate) fn open(road: OwnedFd, front: FrontHost, sizes: Sizes, asked: AskReceiver) {
    let start = || -> io::Result<()> {
        set_nonblocking(road.as_raw_fd())?;
        tokio::start(asked, road, (front, sizes.waiting))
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

// ---- system calls ----

fn set_nonblocking(fd: RawFd) -> io::Result<()> {
    // SAFETY: F_GETFL and F_SETFL only touch the flags of a descriptor we hold.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Room for the control message that carries one descriptor.
#[repr(C, align(8))]
struct Control([u8; 64]);

fn send_message(fd: RawFd, bytes: &[u8]) -> io::Result<usize> {
    // SAFETY: `bytes` is readable for its length.
    let sent = unsafe {
        libc::send(
            fd,
            bytes.as_ptr().cast(),
            bytes.len(),
            libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT,
        )
    };
    usize::try_from(sent).map_err(|_| io::Error::last_os_error())
}

/// One `recvmsg`, with the descriptor that came with it, if one did.
pub(crate) fn receive_message(
    fd: RawFd,
    buffer: &mut [u8],
    flags: libc::c_int,
) -> io::Result<(usize, Option<OwnedFd>)> {
    let mut part = libc::iovec {
        iov_base: buffer.as_mut_ptr().cast(),
        iov_len: buffer.len(),
    };
    let mut control = Control([0; 64]);
    let mut passed = None;
    // SAFETY: a zeroed msghdr is valid, and every pointer set below outlives the call; the
    // control buffer is aligned and large enough for one descriptor, and the kernel writes at
    // most what the lengths say. Every descriptor it installed is owned at once, so none leaks.
    let received = unsafe {
        let mut message: libc::msghdr = std::mem::zeroed();
        message.msg_iov = &mut part;
        message.msg_iovlen = 1;
        message.msg_control = control.0.as_mut_ptr().cast();
        message.msg_controllen = libc::CMSG_SPACE(4) as _;
        let received = libc::recvmsg(fd, &mut message, flags | libc::MSG_CMSG_CLOEXEC);
        if received >= 0 {
            let mut header = libc::CMSG_FIRSTHDR(&message);
            while !header.is_null() {
                if (*header).cmsg_level == libc::SOL_SOCKET
                    && (*header).cmsg_type == libc::SCM_RIGHTS
                {
                    let data = libc::CMSG_DATA(header).cast::<RawFd>();
                    let count = ((*header).cmsg_len as usize - libc::CMSG_LEN(0) as usize) / 4;
                    for index in 0..count {
                        let fd = OwnedFd::from_raw_fd(std::ptr::read_unaligned(data.add(index)));
                        passed.get_or_insert(fd);
                    }
                }
                header = libc::CMSG_NXTHDR(&message, header);
            }
        }
        received
    };
    let received = usize::try_from(received).map_err(|_| io::Error::last_os_error())?;
    Ok((received, passed))
}

// ---- encodings ----

/// What an L message says of a socket besides its number.
struct Listen {
    /// The word that names the task.
    slot: u32,
    /// Whose tasks the word's numbers are.
    boot_id: String,
    owner_session: String,
    /// The Pod's sandbox, which the Host's records name.
    sandbox_id: String,
}

/// The body of an L message: the word's place, the BootID, the OwnerSession and the sandbox.
fn get_listen(mut bytes: &[u8]) -> Option<Listen> {
    let slot = u32::from_le_bytes(take(&mut bytes, 4)?.try_into().ok()?);
    let boot_id = get_short(&mut bytes)?;
    let owner_session = get_short(&mut bytes)?;
    let sandbox_id = get_short(&mut bytes)?;
    bytes.is_empty().then_some(Listen {
        slot,
        boot_id,
        owner_session,
        sandbox_id,
    })
}

fn take<'a>(bytes: &mut &'a [u8], length: usize) -> Option<&'a [u8]> {
    let (taken, rest) = bytes.split_at_checked(length)?;
    *bytes = rest;
    Some(taken)
}

/// A string after its length, two bytes, little endian.
fn get_short(bytes: &mut &[u8]) -> Option<String> {
    let length = u16::from_le_bytes(take(bytes, 2)?.try_into().ok()?);
    String::from_utf8(take(bytes, usize::from(length))?.to_vec()).ok()
}

pub(crate) fn is_token(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}
