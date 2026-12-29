//! The module's timing program (`doc/governance/rust-style.md` section
//! 5c): the runtime held to how long Xmip takes — the millisecond rule
//! (`CONTRIBUTING.md`, *Rust is here for one reason*). A plain `cargo test`
//! leaves it out; the landing runs it after every other test of the
//! module, alone, one test at a time (`cargo test --test measured
//! --all-features -- --test-threads=1`), so what is measured is Xmip's work
//! and not its neighbors':
//!
//! - `running.rs`: a node carries every Message from its Receive Location
//!   to the far end, Xmip's own share of each under a millisecond;
//! - `side_by_side.rs`: eight senders carried side by side, the send side
//!   keeping up with them;
//! - `plane.rs`: a follower told as the publication advances, over
//!   loopback TLS and on the local endpoint, a connection on the local
//!   endpoint answered, and a node known unreachable said so at once;
//! - `gathered.rs`: a gatherer's view of a cluster drawing 176 things,
//!   related by role, assembled within a millisecond;
//! - `clustered.rs`: `Cluster` answered from a monitoring node's gathered
//!   view of the test cluster's members within a millisecond over loopback TLS, and that
//!   view written, once an assembly, within a millisecond of processor time;
//! - `acted.rs`: an operator's act asked at a node's door, written to Xmip
//!   Storage, taken by its node's act watch and answered within a
//!   millisecond beyond Xmip Storage's own writes, reads and wakes;
//! - `deadline.rs`: a node that does not answer within the wait is
//!   unreachable at once after;
//! - `membership.rs`: a node's stop with its Xmip Storage gone adds no more
//!   than a millisecond, its stop not written and said why;
//! - `relayed.rs`: proving a browser's caller to one node, or three at once,
//!   adds under a
//!   millisecond to its session's start;
//! - `due.rs`: a queue's retry woken for within a millisecond of its due
//!   time;
//! - `directory_watch.rs`: a dropped watch ends its thread at once;
//! - `resume_lookup.rs`: separate and combined reservation and Instance
//!   reads, in process and through Storage over loopback TLS;
//! - `round_trip.rs`: thread wake and persistent TCP and TLS echo costs;
//! - `sequenced_cost.rs` and `work_turn.rs`: what a hop's sequence check
//!   and a Work Process's turn cost, each under the millisecond;
//! - `work_drain.rs`: a backlog of 2,000 drained through a Work Process over
//!   Xmip Storage on loopback, each its own sequence or behind four, under a
//!   millisecond a Message and a sequence's next;
//! - `send_drain.rs`: a backlog of 2,000 behind one Receive Location's
//!   sequence sent over Xmip Storage on loopback, each next under a
//!   millisecond, and the processor time of a Message kept in order under
//!   one and a half times one's side by side;
//! - `stopped.rs`: an operate listener stopped and a surface dropped, over
//!   loopback TLS and on the local endpoint, each within a millisecond
//!   beyond its wakes;
//! - `debugging.rs`: while the debugger is not active, a Publication asks
//!   nothing of the breakpoints set;
//! - `woken.rs`: a Message another node published is sent over the wire,
//!   through one in-memory Storage node within a millisecond of one the
//!   sending node published itself, each Storage call of the sending node
//!   timed (`fixture::Failing::taken`). Repeat with `RocksDB` for full disk timings.
//!
//! What it stands up is the other test programs' own, shared, not copied:
//! `tests/running/node.rs`, `tests/plane/certified.rs`, `endpoint.rs` and
//! `browsing.rs`, and `tests/ledger/loopback.rs`, `receive_cycle.rs`, `sending.rs`,
//! `work_design.rs`, `work_turning.rs` and `said.rs`. Each is written for every test of its
//! own program, so where this program leaves some of it unused, that is
//! expected here as dead.
//!
//! Every figure is held by `xcore::latency`, as rust-style.md section 5c
//! says: a wait that works as it wakes by `Rounds`, or by one of its halves
//! beside a plain wake measured in the same rounds; a figure with no wake
//! in it by the fastest of five under its bound, or beside what it is
//! measured against in the same rounds. The median and the tail are printed
//! and held by nothing.

#![expect(
    clippy::expect_used,
    reason = "a test's helper: a failed expect is the test failing"
)]
#![expect(clippy::panic, reason = "a test's helper: a panic is the test failing")]

#[expect(dead_code, reason = "written for its own program, partly used here")]
#[path = "../plane/browsing.rs"]
mod browsing;
#[path = "../plane/certified.rs"]
mod certified;
#[path = "../plane/endpoint.rs"]
mod endpoint;
#[path = "../ledger/loopback.rs"]
mod loopback;
#[expect(dead_code, reason = "written for its own program, partly used here")]
#[path = "../running/node.rs"]
mod node;
#[expect(dead_code, reason = "written for its own program, partly used here")]
#[path = "../ledger/receive_cycle.rs"]
mod receive_cycle;
#[path = "../ledger/said.rs"]
mod said;
#[expect(dead_code, reason = "written for its own program, partly used here")]
#[path = "../ledger/sending.rs"]
mod sending;
#[expect(dead_code, reason = "written for its own program, partly used here")]
#[path = "../ledger/work_design.rs"]
mod work_design;
#[expect(dead_code, reason = "written for its own program, partly used here")]
#[path = "../ledger/work_turning.rs"]
mod work_turning;

mod acted;
mod clustered;
mod deadline;
mod debugging;
mod directory_watch;
mod due;
mod gathered;
mod membership;
mod plane;
mod relayed;
mod resume_lookup;
mod round_trip;
mod running;
mod send_drain;
mod sequenced_cost;
mod side_by_side;
mod stopped;
mod woken;
mod work_drain;
mod work_turn;

use std::time::Duration;

use said::say;

/// The spread of `taken` printed under `what`, for information: the median
/// and the tail said beside what a test holds, and held by nothing.
fn printed(what: &str, taken: Vec<Duration>) {
    #[expect(
        clippy::let_underscore_must_use,
        reason = "a spread said for information is held by nothing"
    )]
    let _ = xcore::latency::spread(what, taken);
}
