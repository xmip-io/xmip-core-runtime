//! One connection a web host's client made, its handshake finished: read
//! on one thread and written on another at once (`tls::duplex`).

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use net::reads::Reads;
use tls::duplex::{ServedReading, ServedWriting};
use tls::peer::Unanswered;
use xcore::lock::Locked;

use super::Waiting;
use crate::plane::held;

/// One connection a web host's client made, its handshake finished.
pub struct SecureSession {
    _connection: net::accepting::Counted,
    reading: Mutex<ServedReading>,
    writing: Mutex<ServedWriting>,
    socket: TcpStream,
    /// What a close ends a read waiting on another thread through.
    reads: Reads,
    presented: Option<Vec<u8>>,
    local: SocketAddr,
    remote: SocketAddr,
    /// The caller its browser's certificate proved, held for the session
    /// (`secured`); 0 for no one.
    caller: u64,
    own: Duration,
}

impl core::fmt::Debug for SecureSession {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SecureSession")
            .field("local", &self.local)
            .field("remote", &self.remote)
            .finish_non_exhaustive()
    }
}

impl Drop for SecureSession {
    /// The session's own hold on its caller let go; a holder that took one
    /// of its own keeps it.
    fn drop(&mut self) {
        held::release(self.caller);
    }
}

impl SecureSession {
    /// The handshake on `tcp`, bounded by [`HANDSHAKE_WITHIN`](super::HANDSHAKE_WITHIN), and the
    /// session it finished, its caller proven (`secured`).
    pub(super) fn handshaken(
        tcp: TcpStream,
        config: Arc<tls::ServerConfig>,
        waiting: &Waiting,
        taken: net::accepting::Taken,
    ) -> Result<Self, Unanswered> {
        let failed = |what: &str, failure: std::io::Error| {
            Unanswered::Failed(tls::TlsError::new(format!("{what}: {failure}")))
        };
        let crate::secured::Proven {
            guarded,
            ends: (local, remote),
            presented,
            caller,
            own,
        } = crate::secured::proven(tcp, config, waiting, taken.within)?;
        drop(taken.handshake);
        let released = |unanswered| {
            held::release(caller);
            unanswered
        };
        guarded
            .sock
            .set_read_timeout(None)
            .and_then(|()| guarded.sock.set_write_timeout(None))
            .map_err(|f| released(failed("unbounding the session", f)))?;
        let socket = guarded
            .sock
            .try_clone()
            .map_err(|f| released(failed("holding the socket", f)))?;
        let reads = Reads::of(&socket).map_err(|f| released(failed("holding the socket", f)))?;
        let split = tls::duplex::split(guarded).map_err(|f| released(Unanswered::Failed(f)))?;
        Ok(Self {
            _connection: taken.connection,
            reading: Mutex::new(split.reading),
            writing: Mutex::new(split.writing),
            socket,
            reads,
            presented,
            local,
            remote,
            caller,
            own,
        })
    }

    /// The leaf the client presented, DER; `None` where it presented none.
    #[must_use]
    pub fn presented(&self) -> Option<&[u8]> {
        self.presented.as_deref()
    }

    /// The caller its browser's certificate proved, held for the session
    /// until it is freed (`plane::held`): what each holder holds its own of
    /// (`xmip_caller_proven_v1`); 0 for no one.
    #[must_use]
    pub const fn caller(&self) -> u64 {
        self.caller
    }

    /// Xmip's own share of the session's start, the millisecond rule's
    /// figure: the processor time spent proving its caller, to this process
    /// and to every node it follows, beside TLS's handshake (`secured`).
    #[must_use]
    pub const fn own(&self) -> Duration {
        self.own
    }

    /// Where the connection was accepted, and where the client is.
    #[must_use]
    pub const fn ends(&self) -> (SocketAddr, SocketAddr) {
        (self.local, self.remote)
    }

    /// What the client sent next, into `buffer`, waiting for it; 0 where
    /// the connection has ended — closed, cleanly or not, or reset.
    ///
    /// # Errors
    ///
    /// Where the record could not be read.
    pub fn read(&self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let mut reading = self.reading.locked();
        match self.reads.read(|| reading.read(buffer)) {
            Err(ended) if ended_by(&ended) => Ok(0),
            read => read,
        }
    }

    /// `bytes` written whole and sent.
    ///
    /// # Errors
    ///
    /// Where the connection has ended or the socket refused them.
    pub fn write(&self, bytes: &[u8]) -> std::io::Result<()> {
        let mut writing = self.writing.locked();
        writing.write_all(bytes)?;
        writing.flush()
    }

    /// Close: the client told the session is closing where no write holds
    /// the connection, a read waiting on another thread ended
    /// (`net::reads`), and the socket shut both ways, so a write blocked on
    /// a client that reads nothing ends too.
    pub fn close(&self) {
        if let Ok(mut writing) = self.writing.try_lock() {
            writing.close();
        }
        self.reads.cut().end();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "a socket its client already closed refuses the shutdown, and is shut"
        )]
        let _ = self.socket.shutdown(Shutdown::Both);
    }
}

/// Whether `failure` is a connection ending rather than a record that
/// could not be read: a client that closes without saying so first, as a
/// browser does, or one that resets.
fn ended_by(failure: &std::io::Error) -> bool {
    matches!(
        failure.kind(),
        ErrorKind::UnexpectedEof
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::NotConnected
    )
}
