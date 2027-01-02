// Copyright (c) 2017-2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! What of a pooled HTTP/1.1 client is taken from `src/rust/cxx/kj-hyper/client.rs` of workerd
//! (commit d414dccae): the transport of a connection, the resending of a request that met a
//! pooled connection its peer had closed, and a response's reason phrase.
//!
//! Changed from the original:
//! - The pool is not `hyper-util`'s legacy client: the idle connections are the Host's own
//!   (`host/src/adapters/network/pool.rs`), a request that finds none makes one for itself, and
//!   `hyper` speaks HTTP/1.1 on each.
//! - kj's types, the WebSocket, CONNECT, proxy and tunnel paths and the hang-up signal are left
//!   out: a request is made of `http` types and its response is returned as `hyper` gives it.
//! - The TLS handshake has no time limit of its own: the request's bounds it.
//! - Bodies are whole (`Full<Bytes>`), so a request can be replayed when its body is empty.
//! - A request is sent again at most once, on a connection made for it. One that a pooled
//!   connection did not take is, whatever its method, as the legacy client does it. A replayable
//!   one is only if no byte of a response had come.
//! - A response head may have 1024 headers and 128 KiB, not 16 Ki headers.
//! - `http1_preserve_header_case` is not set: the spellings it needs are behind a change to hyper
//!   that is not made here.
//! - Writes are vectored.
//! - The transport counts what the connection holds of the room of `fetch()` (`Line`).

use std::error::Error;
use std::future::Future;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use ::tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use http_body_util::Full;
use hyper::body::{Body, Bytes, Incoming};
use hyper::ext::ReasonPhrase;
use hyper::http::request::Parts as RequestParts;
use hyper::http::response::Parts;

use super::pool::{Connection, Request};
use crate::driver::host_runtime::room::Hold;
use crate::driver::net::tokio::{MAX_HEAD, Refused, send_failure};
use crate::driver::net::{FAILED_NO_ROOM, Owner, lock};

/// The most one read gives, which bounds what `hyper` reserves for its reads to twice as much.
const MAX_READ: usize = 16 << 10;
/// What may be read of a response before its head is taken, beyond which the connection holds
/// more of the room: a small head, and what one read brings of the body.
const READ_FREE: usize = 2 * MAX_READ;

/// What is known of one connection, shared by the stream `hyper` drives and whoever has the
/// connection.
#[derive(Clone)]
pub(super) struct Line(Arc<Mutex<LineState>>);

struct LineState {
    /// Written to and not flushed since: part of a request may not have reached the kernel.
    dirty: bool,
    /// The largest request head it has had, which `hyper`'s buffer has room for from then on.
    head: usize,
    /// Whether a response head is awaited, what has been read since its request, and the most
    /// there has been of that.
    awaited: bool,
    read: usize,
    most_read: usize,
    /// There was no room for a request's head: the connection is not to be used again.
    full: bool,
    /// What the connection holds of the room of `fetch()`.
    room: Hold,
}

impl Line {
    pub(super) fn new(room: Hold) -> Self {
        Self(Arc::new(Mutex::new(LineState {
            dirty: false,
            head: 0,
            awaited: false,
            read: 0,
            most_read: 0,
            full: false,
            room,
        })))
    }

    /// A request with a head of `head` bytes is about to be sent.
    pub(super) fn request(&self, head: usize) {
        let mut state = lock(&self.0);
        state.awaited = true;
        state.read = 0;
        let more = head.saturating_sub(state.head);
        state.head += more;
        // The buffer grows by doubling.
        state.full |= !state.room.add(2 * more);
    }

    /// The response head has come.
    pub(super) fn answered(&self) {
        lock(&self.0).awaited = false;
    }

    pub(super) fn unanswered(&self) -> bool {
        lock(&self.0).read == 0
    }

    /// Whether all that was written has gone, and nothing has said that this is the last of it.
    pub(super) fn reusable(&self) -> bool {
        let state = lock(&self.0);
        !state.dirty && !state.full
    }

    fn dirty(&self) -> bool {
        lock(&self.0).dirty
    }

    fn set_dirty(&self, dirty: bool) {
        lock(&self.0).dirty = dirty;
    }

    /// So many bytes have come. It fails when there is no room for the head they are of.
    fn received(&self, bytes: usize) -> io::Result<()> {
        let mut state = lock(&self.0);
        if !state.awaited {
            return Ok(());
        }
        // Informational heads come before it and are not kept: a head is at most so long.
        state.read = (state.read + bytes).min(MAX_HEAD + MAX_READ);
        let more = state.read.saturating_sub(state.most_read.max(READ_FREE));
        state.most_read = state.most_read.max(state.read);
        // The buffer grows by doubling, with as much before the head, at most, of heads that
        // `hyper` is done with.
        if state.room.add(4 * more) {
            Ok(())
        } else {
            Err(io::Error::other(Refused(FAILED_NO_ROOM)))
        }
    }
}

/// A connection's transport: any tokio stream.
pub(super) trait Io: AsyncRead + AsyncWrite + Unpin {}
impl<T: AsyncRead + AsyncWrite + Unpin + ?Sized> Io for T {}

/// The outermost stream of a connection, the one `hyper` drives: over TLS where there is TLS, so
/// that a flush of it means a request has all reached the kernel.
pub(super) struct Watched {
    io: Box<dyn Io + Send>,
    line: Line,
}

impl Watched {
    pub(super) fn new(io: Box<dyn Io + Send>, line: Line) -> Self {
        Self { io, line }
    }
}

impl AsyncRead for Watched {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let most = buf.remaining().min(MAX_READ);
        let mut part = ReadBuf::new(buf.initialize_unfilled_to(most));
        let read = Pin::new(&mut this.io).poll_read(cx, &mut part);
        let length = part.filled().len();
        buf.advance(length);
        if length > 0 {
            this.line.received(length)?;
        }
        read
    }
}

impl AsyncWrite for Watched {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.line.set_dirty(true);
        Pin::new(&mut this.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.line.set_dirty(true);
        Pin::new(&mut this.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let flushed = Pin::new(&mut this.io).poll_flush(cx);
        match flushed {
            Poll::Ready(Ok(())) => this.line.set_dirty(false),
            // The request has all gone, and what is left is TLS's own: `hyper`, which flushes
            // before it closes, is not to wait for a peer that reads nothing.
            Poll::Pending if !this.line.dirty() => return Poll::Ready(Ok(())),
            _ => {}
        }
        flushed
    }

    /// The stream below is asked once: TLS would wait for a peer that reads nothing.
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match Pin::new(&mut self.get_mut().io).poll_shutdown(cx) {
            Poll::Pending => Poll::Ready(Ok(())),
            done => done,
        }
    }
}

/// Sends `request` on `kept`, a connection from the pool, or on the one `dial` makes, and waits
/// for the response head. The connection comes with it.
pub(crate) async fn send(
    kept: Option<Connection>,
    dial: impl Future<Output = Result<Connection, &'static str>>,
    mut request: Request,
    owner: &Owner,
) -> Result<(Connection, hyper::Response<Incoming>), &'static str> {
    if let Some(mut connection) = kept {
        let (parts, body) = request.into_parts();
        let replay = replayable(&parts, &body).then(|| parts.clone());
        owner.check_fetch()?;
        let mut failed = match connection
            .send(hyper::Request::from_parts(parts, body))
            .await
        {
            Ok(response) => return Ok((connection, response)),
            Err(failed) => failed,
        };
        request = match failed.take_message() {
            // None of it went out.
            Some(unsent) => unsent,
            None => match replay {
                Some(parts) if connection.unanswered() && closed_while_idle(failed.error()) => {
                    hyper::Request::from_parts(parts, Full::new(Bytes::new()))
                }
                _ => return Err(send_failure(failed.error())),
            },
        };
    }
    owner.check_fetch()?;
    let mut connection = dial.await?;
    owner.check_fetch()?;
    match connection.send(request).await {
        Ok(response) => Ok((connection, response)),
        Err(failed) => Err(send_failure(failed.error())),
    }
}

/// Whether a request can be sent again exactly as it was. Its method must be idempotent, since
/// RFC 9110 §9.2.2 permits automatic retries only of those, and its body must have put nothing
/// on the wire.
fn replayable(parts: &RequestParts, body: &Full<Bytes>) -> bool {
    use hyper::Method;
    let idempotent = matches!(
        parts.method,
        Method::GET | Method::HEAD | Method::OPTIONS | Method::TRACE | Method::PUT | Method::DELETE
    );
    idempotent && body.size_hint().exact() == Some(0)
}

/// Whether `error` means the peer closed or reset the connection without answering.
fn closed_while_idle(error: &hyper::Error) -> bool {
    let mut source: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(e) = source {
        if e.downcast_ref::<hyper::Error>()
            .is_some_and(hyper::Error::is_incomplete_message)
        {
            return true;
        }
        if let Some(io) = e.downcast_ref::<io::Error>() {
            return matches!(
                io.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
            );
        }
        source = e.source();
    }
    false
}

/// The reason phrase a response came with, or the status's canonical one.
pub(crate) fn reason(parts: &Parts) -> Vec<u8> {
    parts
        .extensions
        .get::<ReasonPhrase>()
        .map(|r| r.as_bytes().to_vec())
        .or_else(|| {
            parts
                .status
                .canonical_reason()
                .map(|r| r.as_bytes().to_vec())
        })
        .unwrap_or_default()
}
