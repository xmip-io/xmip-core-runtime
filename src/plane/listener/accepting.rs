//! How an operate listener accepts its connections (`net::accepting`):
//! each answered on one of its threads (`plane::workers`) within its counts
//! — one past them closed as it is accepted and told to the audit once, the
//! handshake of one taken bounded in all (`tls::bounded`) — and each kept
//! among its connections until it has ended, its end told by its thread
//! as it comes (`xcore::ending`), so a stop ends every one reading and is
//! woken as each ends.

use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use net::accepting::{Counts, Refused};
use xcore::ending::Ending;
use xcore::lock::Locked;

use super::{Serve, WAKE};
use crate::plane::limits::OPERATE;
use crate::plane::local::{Acceptor, CANCELLED_AGAIN, Cancel};
use crate::plane::served::{answer, answer_local, noted};
use crate::plane::workers::Workers;

/// A connection being answered, its end as the thread answering it tells
/// it, and what ends a read it waits in.
pub(super) struct Connection {
    done: Arc<Ending>,
    cancel: Option<Cancel>,
}

/// The connections being answered, the threads answering them, and what
/// it takes at once, counted within its limits.
pub(super) struct Served {
    pub(super) connections: Mutex<Vec<Connection>>,
    pub(super) workers: Arc<Workers>,
    pub(super) counts: Counts,
}

impl Default for Served {
    fn default() -> Self {
        Self {
            connections: Mutex::default(),
            workers: Arc::default(),
            counts: Counts::new(OPERATE),
        }
    }
}

/// A connection from `peer` closed for going past a bound, told to the
/// audit where it is the first since one was taken.
fn refused(serve: &Serve, peer: &str, refused: Refused) {
    if refused.first {
        let Refused { bound, most, .. } = refused;
        let said = format!(
            "refused: the listener takes {most} {bound} at once ([tuning] operate_{bound}); \
             every connection past them is closed until one ends"
        );
        noted(serve, peer, &said);
    }
}

pub(super) type Connections = Arc<Served>;

/// A connection ended: a read it waits in cancelled, and again each
/// [`CANCELLED_AGAIN`] until it has ended — a pipe has no timeout to look
/// between — woken the moment it ends and waiting at most [`WAKE`]; one
/// that has not by then is left to end alone.
pub(super) fn ended(connection: &Connection) {
    let until = Instant::now() + WAKE;
    connection.done.ended_by_asking(until, CANCELLED_AGAIN, || {
        if let Some(cancel) = &connection.cancel {
            cancel.cancel();
        }
        true
    });
}

/// Each connection accepted answered within the listener's counts: one
/// past them closed as it is accepted, the handshake of one taken bounded
/// in all.
pub(super) fn accept(listener: &TcpListener, serve: &Arc<Serve>, served: &Connections) {
    net::accepting::each(
        // bounded: a listener waits as long as its node runs; a stop wakes it
        || listener.accept(),
        || serve.stopped(),
        |(connection, peer)| match served.counts.take() {
            Ok(taken) => {
                let serve = Arc::clone(serve);
                answered(served, None, move || {
                    answer(connection, peer, &serve, taken);
                });
            }
            Err(refusal) => refused(serve, &peer.to_string(), refusal),
        },
    );
}

pub(super) fn accept_local(acceptor: &Acceptor, serve: &Arc<Serve>, served: &Connections) {
    net::accepting::each(
        || acceptor.accept(),
        || serve.stopped(),
        |stream| match served.counts.take_connection() {
            Ok(counted) => {
                let cancel = stream.cancel();
                let serve = Arc::clone(serve);
                answered(served, Some(cancel), move || {
                    answer_local(stream, &serve);
                    drop(counted);
                });
            }
            Err(refusal) => refused(serve, "the local endpoint", refusal),
        },
    );
}

/// `work` answered on one of the listener's threads (`plane::workers`),
/// and kept among its connections until it has ended: told as the work
/// returns, and as it unwinds. Under the connections' lock from the look
/// at the ended to the push, so a stop that takes them takes this one too.
fn answered(served: &Connections, cancel: Option<Cancel>, work: impl FnOnce() + Send + 'static) {
    let done = Ending::new();
    let telling = done.telling();
    let mut connections = served.connections.locked();
    connections.retain(|connection| !connection.done.ended());
    let running = served.workers.run(Box::new(move || {
        work();
        drop(telling);
    }));
    if running {
        connections.push(Connection { done, cancel });
    }
}
