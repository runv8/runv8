//! Socket packets and file descriptors passed between the Host and Manager.

use std::io;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};

use crate::TaskKey;
use crate::adapters::settings::limits::binding_limits;
use crate::driver::net::FileRead;
use crate::wire::MAX_IDENTIFIER_BYTES;

pub(crate) const ROAD_CONNECT: u8 = b'C';
/// The Host asks for a file of a binding: the binding's name, the key and the task. The Manager
/// answers every one once, with `O` and the file or `N`.
pub(crate) const ROAD_FILE: u8 = b'F';
/// The argument of the `N` that answers an F for a file that is not there.
pub(crate) const NO_SUCH_FILE: u8 = 5;
pub(crate) const ROAD_CANCEL: u8 = b'X';
pub(crate) const ROAD_OPENED: u8 = b'O';
pub(crate) const ROAD_REFUSED: u8 = b'N';
/// The Manager passes, once and first, the words this Host reads.
pub(crate) const ROAD_GRANTS: u8 = b'G';
/// The Manager passes a Pod's listening socket under a number of its own, with the word that
/// names the task, whose tasks the word's numbers are and the Pod's sandbox (`get_listen`); the
/// Host says that it accepts on it; the Manager takes it back, and what is left on it is cut. The
/// Host says once, for each number, that it holds nothing of it: the argument is why
/// (`front::Closed`).
pub(crate) const ROAD_LISTEN: u8 = b'L';
pub(crate) const ROAD_LISTENING: u8 = b'l';
pub(crate) const ROAD_UNLISTEN: u8 = b'U';
pub(crate) const ROAD_CLOSED: u8 = b'c';
/// The Host says it reads the road, once: the Manager passes sockets from then on.
pub(crate) const ROAD_READY: u8 = b'R';
/// The Manager passes the certificate authorities the node trusts, ahead of a connection when the
/// Host has not what the node has then: the PEM text of its bundle, in pieces. The argument: 0,
/// more follows; 1, the bundle ends here. A bundle the Manager cannot read, or one that is gone
/// after the Host was passed one, is an empty one. A Host that is passed none has the built-in
/// list.
pub(crate) const ROAD_ROOTS: u8 = b'A';
pub(crate) const ROOTS_PIECE: usize = 32 << 10;
/// The largest bundle, in the bytes of its pieces: several times a distribution's, and the most a
/// Kubernetes `ConfigMap` holds.
pub(crate) const MAX_ROOTS: usize = 1 << 20;
/// The header of a road message: kind, argument, two zero bytes, the length of what follows and
/// the request's number, little endian.
pub(crate) const ROAD_HEADER: usize = 16;
/// The F header, deadline, create sequence and five short-string length fields.
const FILE_REQUEST_FIXED_BYTES: usize = ROAD_HEADER + 2 * size_of::<u64>() + 5 * size_of::<u16>();
pub(crate) const FILE_REQUEST_OVERHEAD: usize = FILE_REQUEST_FIXED_BYTES + 3 * MAX_IDENTIFIER_BYTES;

// ---- system calls ----

pub(crate) fn set_nonblocking(fd: RawFd) -> io::Result<()> {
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

pub(crate) fn send_message(fd: RawFd, bytes: &[u8]) -> io::Result<usize> {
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

/// The descriptor of a message.
pub(crate) enum Passed {
    /// None was sent.
    Nothing,
    Descriptor(OwnedFd),
    /// One was sent, and the kernel could not give it to this process, as to one out of
    /// descriptors.
    Lost,
}

/// One `recvmsg`, with the descriptor that came with it.
pub(crate) fn receive_message(
    fd: RawFd,
    buffer: &mut [u8],
    flags: libc::c_int,
) -> io::Result<(usize, Passed)> {
    let mut part = libc::iovec {
        iov_base: buffer.as_mut_ptr().cast(),
        iov_len: buffer.len(),
    };
    let mut control = Control([0; 64]);
    let mut passed = None;
    let mut cut = false;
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
            cut = message.msg_flags & libc::MSG_CTRUNC != 0;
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
    // What is cut off a control message that brought nothing is the descriptor itself.
    let passed = match passed {
        Some(passed) => Passed::Descriptor(passed),
        None if cut => Passed::Lost,
        None => Passed::Nothing,
    };
    Ok((received, passed))
}

// ---- encodings ----

pub(crate) fn put_short(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(bytes);
}

pub(crate) fn put_key(out: &mut Vec<u8>, key: &TaskKey) {
    out.extend(key.generation.create_sequence.to_le_bytes());
    put_short(out, key.task_id.as_bytes());
    put_short(out, key.generation.boot_id.as_bytes());
    put_short(out, key.generation.owner_session.as_bytes());
}

pub(crate) fn road_packet(kind: u8, argument: u8, number: u64, body_bytes: usize) -> Vec<u8> {
    let mut packet = Vec::with_capacity(ROAD_HEADER + body_bytes);
    packet.extend([kind, argument, 0, 0]);
    packet.extend((body_bytes as u32).to_le_bytes());
    packet.extend(number.to_le_bytes());
    packet
}

/// An F packet, numbered when queued: the deadline, binding, key, and the task as in C.
pub(crate) fn file_ask(
    key: &TaskKey,
    file: &FileRead,
    deadline_ns: u64,
    packet_max: usize,
) -> Option<Vec<u8>> {
    let limits = binding_limits();
    if !(1..=limits.name_bytes).contains(&file.binding.len())
        || !(1..=limits.key_bytes).contains(&u32::try_from(file.key.len()).ok()?)
    {
        return None;
    }
    let fields = [
        &file.binding,
        &file.key,
        &key.task_id,
        &key.generation.boot_id,
        &key.generation.owner_session,
    ];
    let mut bytes = FILE_REQUEST_FIXED_BYTES;
    for field in fields {
        bytes += usize::from(u16::try_from(field.len()).ok()?);
    }
    if bytes > packet_max {
        return None;
    }
    let mut packet = road_packet(ROAD_FILE, 0, 0, bytes - ROAD_HEADER);
    packet.extend(deadline_ns.to_le_bytes());
    put_short(&mut packet, file.binding.as_bytes());
    put_short(&mut packet, file.key.as_bytes());
    put_key(&mut packet, key);
    Some(packet)
}

/// What an L message says of a socket besides its number.
pub(crate) struct Listen {
    /// The word that names the task.
    pub(crate) slot: u32,
    /// Whose tasks the word's numbers are.
    pub(crate) boot_id: String,
    pub(crate) owner_session: String,
    /// The Pod's sandbox, which the Host's records name.
    pub(crate) sandbox_id: String,
}

/// The body of an L message: the word's place, the BootID, the OwnerSession and the sandbox.
pub(crate) fn get_listen(mut bytes: &[u8]) -> Option<Listen> {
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

/// What `put_short` writes.
fn get_short(bytes: &mut &[u8]) -> Option<String> {
    let length = u16::from_le_bytes(take(bytes, 2)?.try_into().ok()?);
    String::from_utf8(take(bytes, usize::from(length))?.to_vec()).ok()
}
