// Copyright (c) 2017-2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! The client side of TLS, taken from `src/rust/cxx/kj-hyper/tls.rs` of workerd (commit
//! d414dccae): the client configuration and the handshake over a tokio stream.
//!
//! Changed from the original:
//! - One configuration for the process. Its roots are the node's certificate authorities, as the
//!   Manager passes them (`set_roots`), and those of `webpki-roots` while it has passed none.
//!   The platform verifier, extra roots, directly trusted certificates, client certificates,
//!   version floors and the server side are left out.
//! - No session is resumed.
//! - ring alone verifies signatures. The original also verifies, with `BoringSSL`, those ring
//!   cannot: by a P-521 key, or with SHA-512 by a P-256 or P-384 key. They fail here.
//! - `http/1.1` is the one protocol offered, and errors are `io::Error`.

use std::borrow::Cow;
use std::io;
use std::sync::{Arc, Mutex, OnceLock};

use ::tokio::io::{AsyncRead, AsyncWrite};
use rustls::RootCertStore;
use rustls::client::Resumption;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::client;

use crate::adapters::logs::diag_log::{Emitter, Roots};
use crate::driver::net::lock;

/// What the next connection is made with. `None` while the Manager has passed no bundle and no
/// `https:` connection has needed the built-in list.
static CONFIG: Mutex<Option<Arc<rustls::ClientConfig>>> = Mutex::new(None);

/// Where what is trusted is said, without waiting: the net thread says it.
static LOG: OnceLock<Emitter> = OnceLock::new();

pub(crate) fn log_to(log: Emitter) {
    let _ = LOG.set(log);
}

fn say(roots: Roots) {
    if let Some(log) = LOG.get() {
        log.roots(roots);
    }
}

/// The process's client configuration.
pub(super) fn config() -> io::Result<Arc<rustls::ClientConfig>> {
    let mut config = lock(&CONFIG);
    if let Some(config) = config.as_ref() {
        return Ok(Arc::clone(config));
    }
    say(Roots::BuiltIn);
    let built = client_config(RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    })?;
    *config = Some(Arc::clone(&built));
    Ok(built)
}

/// Takes what the node trusts, for the connections made from now on: the PEM text of its bundle.
pub(crate) fn set_roots(pem: &[u8]) {
    // It fails for what the provider is, whatever the roots: `config` would then fail as well.
    let config = client_config(node_roots(pem)).ok();
    *lock(&CONFIG) = config;
}

/// `pem` with a line break between a `-----END CERTIFICATE-----` that starts its line and a
/// `-----BEGIN CERTIFICATE-----` right after it, as `cat` joins two files of which the first ends
/// without one. `rustls` reads one marker of a line and would pass over the certificate that follows
/// without a word. Everything else stays as it is: a marker broken out of a line that is a comment
/// would start a certificate that never ends, and none of the bundle would be read.
fn break_joined_markers(pem: &[u8]) -> Cow<'_, [u8]> {
    const END: &[u8] = b"-----END CERTIFICATE-----";
    const JOINED: &[u8] = b"-----END CERTIFICATE----------BEGIN CERTIFICATE-----";
    let mut out = Vec::new();
    let mut copied = 0;
    for (at, window) in pem.windows(JOINED.len()).enumerate() {
        if window == JOINED && (at == 0 || matches!(pem[at - 1], b'\n' | b'\r')) {
            let begin = at + END.len();
            out.extend_from_slice(&pem[copied..begin]);
            out.push(b'\n');
            copied = begin;
        }
    }
    if copied == 0 {
        return Cow::Borrowed(pem);
    }
    out.extend_from_slice(&pem[copied..]);
    Cow::Owned(out)
}

fn node_certificates(pem: &[u8]) -> Vec<CertificateDer<'static>> {
    let Ok(original) = CertificateDer::pem_slice_iter(pem).collect::<Result<Vec<_>, _>>() else {
        return Vec::new();
    };
    let Cow::Owned(repaired) = break_joined_markers(pem) else {
        return original;
    };
    let Ok(repaired) = CertificateDer::pem_slice_iter(&repaired).collect::<Result<Vec<_>, _>>()
    else {
        return original;
    };

    // Splitting the markers can also change what comes from a later PEM block.
    // Keep the repair only if every original DER entry still appears in order.
    let mut remaining = repaired.iter();
    if original
        .iter()
        .all(|cert| remaining.any(|next| next == cert))
    {
        repaired
    } else {
        original
    }
}

/// The certificate authorities of a bundle. Of one that is not PEM all through, or holds no
/// certificate that can be read, there are none: `https:` connections fail until another bundle
/// comes, and no other list stands in for it. Nothing of the text is recorded. What is said to be
/// left out is what was PEM and could not be read as a certificate: of a bundle that is not PEM
/// all through, nothing.
fn node_roots(pem: &[u8]) -> RootCertStore {
    let mut roots = RootCertStore::empty();
    let (taken, left) = roots.add_parsable_certificates(node_certificates(pem));
    say(Roots::Node { taken, left });
    roots
}

fn client_config(roots: RootCertStore) -> io::Result<Arc<rustls::ClientConfig>> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    // What is kept to resume a session is as large as the peer makes it, is held outside the room
    // of `fetch()` and cannot be measured from outside `rustls`. Kept for all, it would also tell
    // a peer that two Pods are in one process. A connection that is kept alive needs none of it.
    config.resumption = Resumption::disabled();
    Ok(Arc::new(config))
}

/// The client side of a TLS connection over `io` to `server_name`, handshake complete: the
/// server's chain and its name are checked.
pub(super) async fn connect<IO>(
    io: IO,
    config: Arc<rustls::ClientConfig>,
    server_name: &str,
) -> io::Result<client::TlsStream<IO>>
where
    IO: AsyncRead + AsyncWrite + Unpin,
{
    let name = ServerName::try_from(server_name.to_owned()).map_err(io::Error::other)?;
    tokio_rustls::TlsConnector::from(config)
        .connect(name, io)
        .await
}
