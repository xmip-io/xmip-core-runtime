//! The operate plane stopped, measured: a listener whose surface follows it
//! and holds a connection for its calls, and a surface dropped while it
//! follows, over loopback TLS and on the local endpoint. Each ends within a
//! millisecond beyond the wakes it makes, by its wall clock
//! (`xcore::latency::woke_beside_a_plain_wake`): the end left in the same
//! process works too as the other goes. Until 2026-12-28 a connection
//! waiting on its peer looked every 50 ms at whether its side stopped, and a
//! pipe's read was cancelled every 200 µs until it had (open problem 342).

use std::sync::Arc;
use std::time::{Duration, Instant};

use xcore::latency::{PlainWake, spread, woke_beside_a_plain_wake};
use xmip_core_runtime::fixture::Authority;
use xmip_core_runtime::plane::{Board, Listener, Remote, Role};

use super::{certified, endpoint};

/// How many stops of each are timed.
const STOPS: usize = 25;

/// The wakes a listener's stop makes, each thread's to end and the stopping
/// thread's as it hears: the accepting one, the one holding the follow's
/// wait and the one waiting for the next call.
const LISTENER_WOKEN: u32 = 6;

/// The wakes a surface's drop makes: its follow's thread, and its own as it
/// hears that end.
const SURFACE_WOKEN: u32 = 2;

/// A surface that follows its node and has asked it once, so each of its
/// two lines waits.
fn followed(surface: Remote) -> Remote {
    surface.publication().expect("it answers");
    let reached = surface.wait(0, Duration::from_secs(5));
    assert!(reached.reachable, "{}", reached.reason);
    surface
}

fn posted() -> Arc<Board> {
    let board = Arc::new(Board::default());
    board.post("source = \"one\"\n".to_string());
    board
}

/// `ends`, given a round's node and surface, timed over [`STOPS`] of them
/// and held as `what` beyond `woken` wakes; what it left ends after.
fn held(
    (what, woken): (&str, u32),
    stands: impl Fn() -> (Listener, Remote),
    ends: impl Fn(&mut Listener, &mut Option<Remote>),
) {
    let plain = PlainWake::start();
    let (mut took, mut woke) = (Vec::new(), Vec::new());
    for _ in 0..STOPS {
        let (mut listener, surface) = stands();
        let mut surface = Some(followed(surface));
        let began = Instant::now();
        ends(&mut listener, &mut surface);
        took.push(began.elapsed());
        woke.push(plain.round().0);
    }
    let took = spread(what, took).fastest_of_five;
    let usual = spread("a plain wake beside it", woke).fastest_of_five;
    woke_beside_a_plain_wake(what, took, usual, woken);
}

#[test]
fn a_listener_and_a_surface_over_loopback_stop_within_a_millisecond_beyond_their_wakes() {
    let authority = Authority::new();
    let stands = || {
        let watching = endpoint::listing(Role::Observer, &["CN=surface"]);
        let (listener, _) = certified::node(&authority, &posted(), watching);
        let surface = certified::remote(&authority, &listener);
        (listener, surface)
    };
    let stopped = ("a listener over loopback TLS, stopped", LISTENER_WOKEN);
    held(stopped, stands, |listener, _| listener.stop());
    let dropped = ("a surface over loopback TLS, dropped", SURFACE_WOKEN);
    held(dropped, stands, |_, surface| drop(surface.take()));
}

#[test]
fn a_listener_and_a_surface_on_this_machine_stop_within_a_millisecond_beyond_their_wakes() {
    let audited = file::temporary::Folder::new("runtime-measured-stopped");
    let stands = || {
        let watching = endpoint::account_as(Role::Observer, &[]);
        let (listener, _, called) = endpoint::node(&posted(), watching, &audited);
        let surface = endpoint::surface(&called);
        (listener, surface)
    };
    let stopped = ("a listener on the local endpoint, stopped", LISTENER_WOKEN);
    held(stopped, stands, |listener, _| listener.stop());
    let dropped = ("a surface on the local endpoint, dropped", SURFACE_WOKEN);
    held(dropped, stands, |_, surface| drop(surface.take()));
}
