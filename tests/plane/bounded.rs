//! A node's operate listener held to its limits against a caller that holds
//! it up rather than asks it anything (`plane::limits`; `net::accepting`,
//! `tls::bounded`, `net::fixture::holding`): a connection past the
//! connections or the handshakes in progress it takes is closed as it is
//! accepted, a place freed is taken again, and a handshake dribbled a byte
//! at a time is cut at its deadline in all, not read by read.

use std::assert_matches;
use std::sync::Arc;
use std::time::{Duration, Instant};

use net::accepting::Limits;
use net::fixture::holding::{Dribbling, closed, silent};
use xmip_core_runtime::fixture::Authority;
use xmip_core_runtime::plane::limits::OPERATE;
use xmip_core_runtime::plane::{Board, Grants, Listener};

use super::certified::{node, remote};

/// A node whose surface `CN=surface` observes, bounded by `limits`.
fn bounded(authority: &Authority, board: &Arc<Board>, limits: Limits) -> Listener {
    let (listener, _) = node(
        authority,
        board,
        Grants::listed([&["CN=surface".to_string()], &[], &[]]),
    );
    listener.limit(limits);
    listener
}

/// Where `listener` listens.
fn at(listener: &Listener) -> std::net::SocketAddr {
    listener.address().parse().expect("host:port")
}

#[test]
fn a_connection_past_the_connections_or_handshakes_it_takes_is_closed() {
    let authority = Authority::new();
    let board = Arc::new(Board::default());
    let short = Duration::from_millis(300);
    let limits = Limits {
        connections: 2,
        ..OPERATE
    };
    let listener = bounded(&authority, &board, limits);
    let mut held = [silent(at(&listener), short), silent(at(&listener), short)];
    let mut third = silent(at(&listener), Duration::from_secs(5));
    assert!(closed(&mut third), "the third connection is closed");
    for tcp in &mut held {
        assert!(!closed(tcp), "the two taken are held");
    }
    // A place freed is taken again: a surface of its own each try, since
    // one refused says its node is unreachable until its follow finds it.
    drop(held);
    let until = Instant::now() + Duration::from_secs(5);
    let answered = loop {
        let answered = remote(&authority, &listener).publication();
        if answered.is_ok() || Instant::now() >= until {
            break answered;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_matches!(answered, Ok(_), "answered once a place is free");

    let limits = Limits {
        handshakes: 1,
        ..OPERATE
    };
    let listener = bounded(&authority, &board, limits);
    let mut handshaking = silent(at(&listener), short);
    let mut second = silent(at(&listener), Duration::from_secs(5));
    assert!(closed(&mut second), "the second handshake is refused");
    assert!(!closed(&mut handshaking), "the first is held");
}

#[test]
fn a_handshake_dribbled_a_byte_at_a_time_is_cut_at_its_deadline() {
    let authority = Authority::new();
    let board = Arc::new(Board::default());
    let within = Duration::from_millis(400);
    let limits = Limits {
        handshake_within: within,
        ..OPERATE
    };
    let listener = bounded(&authority, &board, limits);
    // Before the connect: the node's deadline runs from its accept.
    let began = Instant::now();
    let mut slow = Dribbling::to(at(&listener), Duration::from_secs(10));
    assert!(closed(&mut slow.tcp), "cut");
    let cut = began.elapsed();
    assert!(
        cut >= within && cut < within * 4,
        "cut after {cut:?}, the deadline {within:?}"
    );
}
