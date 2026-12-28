//! One connection from a surface to a node's operate listener: TCP to the
//! node's operate address with Xmip's mutual TLS agreeing `h2`, or the
//! node's local endpoint on this machine (`plane::local`) — and HTTP/2
//! carrying one call after another, read through `net::watched`, its reads
//! the surface's to end (`net::reads`).

use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use net::http2::{BoxedClient, Now};
use net::reads::{Cuts, Reads};
use net::watched::Watched;
use serde_json::Value;
use xcore::Clock;
use xcore::lock::Locked;

use crate::plane::call;
use crate::plane::local::{self, Cancel, Stream};

/// How a surface reaches its node.
pub(crate) enum Reach {
    /// `host:port`, inside mutual TLS by this configuration, the node's
    /// certificate checked for `name`.
    Network {
        address: String,
        name: String,
        config: Arc<tls::ClientConfig>,
    },
    /// The node's local endpoint at this path.
    Local(PathBuf),
}

impl Reach {
    /// The node `name` at `address`, `host:port`, inside mutual TLS by
    /// `config`, its certificate checked for `name`: the address's host
    /// where the node is reached by its name, or the name of a node whose
    /// machine is reached by its address.
    ///
    /// # Errors
    ///
    /// An address that is no operate address.
    pub(crate) fn named(
        address: &str,
        name: &str,
        config: Arc<tls::ClientConfig>,
    ) -> Result<Self, String> {
        host_of(address)?;
        Ok(Self::Network {
            address: address.to_string(),
            name: name.to_string(),
            config,
        })
    }
}

/// The connection under a line.
pub(crate) enum Link {
    Tls(Box<tls::Guarded>),
    Local(Stream),
}

impl Link {
    /// Each read from here on waits at most as long as `silence` takes to
    /// be found passed; a pipe's waits until its deadline cancels it
    /// (`plane::deadline`).
    fn silent_after(&self, silence: Duration) -> std::io::Result<()> {
        let timeout = net::watched::timeout(silence);
        match self {
            Self::Tls(guarded) => guarded.sock.set_read_timeout(Some(timeout)),
            Self::Local(stream) => stream.read_within(timeout),
        }
    }
}

impl Read for Link {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Tls(guarded) => guarded.read(buffer),
            Self::Local(stream) => stream.read(buffer),
        }
    }
}

impl Write for Link {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Tls(guarded) => guarded.write(bytes),
            Self::Local(stream) => stream.write(bytes),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Tls(guarded) => guarded.flush(),
            Self::Local(stream) => stream.flush(),
        }
    }
}

/// A watched connection whose silence a call restarts: the line sets
/// `called` as it sends, and the next read counts the peer's silence from
/// then, not from the last answer, and bounds it by the line's silence as
/// it stands then (`Line::hold`), in nanoseconds — on the Clock the line
/// was handed.
struct Asking {
    watched: Watched<Link, Now>,
    called: Arc<AtomicBool>,
    silence: Arc<AtomicU64>,
    /// Whether a write was tried since the call in hand began ([`Line::wrote`]).
    wrote: Arc<AtomicBool>,
}

impl Read for Asking {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.called.swap(false, Ordering::SeqCst) {
            self.watched.heard = (self.watched.now)();
            let silence = Some(Duration::from_nanos(self.silence.load(Ordering::SeqCst)));
            if let Some(changed) = silence.filter(|_| silence != self.watched.silence) {
                self.watched.reading.silent_after(changed)?;
                self.watched.silence = silence;
            }
        }
        self.watched.read(buffer)
    }
}

impl Write for Asking {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        // Before the write: one that fails may have reached the node.
        self.wrote.store(true, Ordering::SeqCst);
        self.watched.write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.watched.flush()
    }
}

/// A connection.
pub(crate) struct Line {
    client: BoxedClient<'static>,
    called: Arc<AtomicBool>,
    silence: Arc<AtomicU64>,
    wrote: Arc<AtomicBool>,
    authority: String,
}

impl Line {
    /// Connect as `reach` says within `patience` — on the network checking
    /// the node's certificate names its host and reaches the anchors the
    /// configuration holds, and presenting this side's; an answer is
    /// waited for at most `silence` where the connection keeps time, and
    /// not once the surface ends its reads through `cuts`. What ends a read
    /// or a write whose deadline passed, on a pipe, which keeps no time, is
    /// put in `cancel` as soon as the connection is made — before the
    /// handshake, whose own read and write may wait on a node that does not
    /// answer.
    /// The silence, and HTTP/2's frames in a span, are counted on `clock`.
    ///
    /// # Errors
    ///
    /// The connection, the handshake or the protocol it agreed, in words.
    pub(crate) fn open(
        reach: &Reach,
        patience: Duration,
        silence: Duration,
        cuts: &Cuts,
        cancel: &Mutex<Option<Cancel>>,
        clock: &Arc<dyn Clock>,
    ) -> Result<Self, String> {
        let (link, reads, authority, scheme, ends) = match reach {
            Reach::Network {
                address,
                name,
                config,
            } => {
                let (link, reads) = secured_as((address, name), config, patience, cuts)?;
                (link, reads, address.clone(), "https", None)
            }
            Reach::Local(path) => {
                let mut stream = local::connect(path, patience)?;
                let reads = stream.reads().map_err(|error| error.to_string())?;
                cuts.take(&reads);
                let ends = stream.cancel();
                (
                    Link::Local(stream),
                    reads,
                    "localhost".to_string(),
                    "http",
                    Some(ends),
                )
            }
        };
        *cancel.locked() = ends;
        link.silent_after(silence)
            .map_err(|error| error.to_string())?;
        let mut watched: Watched<Link, Now> =
            Watched::new(link, reads, Box::new(xcore::clock::reading(clock)));
        watched.silence = Some(silence);
        let called = Arc::new(AtomicBool::new(false));
        let silence = Arc::new(AtomicU64::new(nanos(silence)));
        let wrote = Arc::new(AtomicBool::new(false));
        let asking = Asking {
            watched,
            called: Arc::clone(&called),
            silence: Arc::clone(&silence),
            wrote: Arc::clone(&wrote),
        };
        // HTTP/2 compiled in `net`, as it ships (`net::http2::boxed`).
        let now = Box::new(xcore::clock::reading(clock));
        let client = BoxedClient::handshake(Box::new(asking), scheme, now)
            .map_err(|failed| failed.message)?;
        Ok(Self {
            client,
            called,
            silence,
            wrote,
            authority,
        })
    }

    /// Wait at most `silence` for each answer from the next call on, where
    /// the connection keeps time: what a follow holding the node's wait
    /// waits, once its first answer came within the wait every call on its
    /// surface has.
    pub(crate) fn hold(&self, silence: Duration) {
        self.silence.store(nanos(silence), Ordering::SeqCst);
    }

    /// Call `method` with `message` — for the caller the node's handle
    /// `caller` names, where this side relays for one — and read what it
    /// answered.
    ///
    /// # Errors
    ///
    /// The connection broke, or the node refused the call, in words.
    pub(crate) fn call(
        &mut self,
        method: &str,
        message: &Value,
        caller: Option<u64>,
    ) -> Result<Value, String> {
        let request = call::request(&self.authority, method, message, caller)?;
        // Silence is counted from the call, not from the last answer.
        self.called.store(true, Ordering::SeqCst);
        self.wrote.store(false, Ordering::SeqCst);
        let response = self
            .client
            .send(&request)
            .map_err(|failed| failed.message)?;
        call::answered(&response)
    }

    /// Whether anything of the last call was written, or tried: where not,
    /// the node cannot have taken it.
    pub(crate) fn wrote(&self) -> bool {
        self.wrote.load(Ordering::SeqCst)
    }

    /// Ask whether the node still answers on this line, one PING there and
    /// back, before a call that must not be written twice is written on it.
    ///
    /// # Errors
    ///
    /// The line is lost, in words.
    pub(crate) fn answers(&mut self) -> Result<(), String> {
        self.called.store(true, Ordering::SeqCst);
        self.client.ping().map_err(|failed| failed.message)
    }
}

/// `silence` in nanoseconds, the longest a line keeps.
fn nanos(silence: Duration) -> u64 {
    u64::try_from(silence.as_nanos()).unwrap_or(u64::MAX)
}

/// TCP to `address` and Xmip's mutual TLS agreeing `h2`, the node's
/// certificate checked for `name`; its reads `cuts`' to end from the
/// handshake on.
fn secured_as(
    (address, name): (&str, &str),
    config: &Arc<tls::ClientConfig>,
    patience: Duration,
    cuts: &Cuts,
) -> Result<(Link, Reads), String> {
    let tcp = net::connect(address, Some(patience)).map_err(|failed| failed.message)?;
    tcp.set_nodelay(true)
        .and_then(|()| tcp.set_read_timeout(Some(patience)))
        .and_then(|()| tcp.set_write_timeout(Some(patience)))
        .map_err(|error| error.to_string())?;
    let reads = Reads::of(&tcp).map_err(|error| error.to_string())?;
    cuts.take(&reads);
    let handshake = || {
        let mut guarded = tls::client_with(name, tcp, Arc::clone(config))?;
        let agreed = tls::alpn::agreed(&mut guarded)?;
        Ok((guarded, agreed))
    };
    let (guarded, agreed) = reads
        .waited(handshake)
        .ok_or("the surface ended")?
        .map_err(|failed: tls::TlsError| failed.message)?;
    if agreed.as_deref() != Some(b"h2") {
        return Err(format!("{address} did not agree h2: no operate listener"));
    }
    Ok((Link::Tls(Box::new(guarded)), reads))
}

/// The host of an operate address, `host:port` or `[v6]:port`.
///
/// # Errors
///
/// An address with no port.
pub fn host_of(address: &str) -> Result<&str, String> {
    let (host, port) = address
        .rsplit_once(':')
        .ok_or_else(|| format!("{address} is no operate address; it is host:port"))?;
    if host.is_empty() || host.contains('/') || port.parse::<u16>().is_err() {
        return Err(format!("{address} is no operate address; it is host:port"));
    }
    Ok(host.trim_start_matches('[').trim_end_matches(']'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;

    #[test]
    fn an_operate_address_is_a_host_and_a_port() {
        assert_eq!(host_of("node1:7401"), Ok("node1"));
        assert_eq!(host_of("[::1]:7401"), Ok("::1"));
        assert_matches!(host_of("node1"), Err(_));
        assert_matches!(host_of("https://node1"), Err(_));
        assert_matches!(host_of("http://node1:5087"), Err(_));
        assert_matches!(host_of(":7401"), Err(_));
    }
}
