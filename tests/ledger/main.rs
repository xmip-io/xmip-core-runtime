//! The receive path through the Ledger, killed hard (`runtime-model.md`
//! section 3, *What proves it*: *a kill at each step: nothing lost*):
//!
//! - a receive killed after its Stream's chunks are written and before its
//!   Publication leaves the chunks and no Message;
//! - a Message whose receive cycle completed — what the sender is
//!   acknowledged for — is in the Ledger after the process is killed, its
//!   Journeys with it, and reads back as it was received.
//!
//! The test Storage node is the owner's (2026-10-01: *for testing purposes
//! the Xmip Nodes of Storage type can use SQLite in memory for
//! administration and `RocksDB` for runtime*), sealed under the platform's
//! key store so the test reopens what a killed child wrote. A child is this
//! test program started again with [`CHILD`] naming what it does, as the
//! estate root's `storage` test does it; the kill is the operating system's.
//!
//! What each file holds: this one the harness — the test Storage node, what
//! a child says — and the child itself; `child_process.rs` a child started,
//! heard and killed, ended on every path its test takes, a panic and the
//! test program's own end among them;
//! `receive_cycle.rs` the receive a child runs; `halts.rs`
//! the Xmip Storage that stops a receive at its Publication, or a streamed
//! Debatch at its release; `sealed_debatch.rs` one killed there, its children
//! delivered once by whoever opens its Storage; `killed.rs`
//! the two kill tests, and what they read back; `unsynced.rs` a receive
//! killed between its Publication's answer and its sync, and exactly what
//! the Ledger holds after; `bounded.rs` a Stream far
//! larger than a chunk carried in bounded memory, and the allocator's count
//! every test of what is held measures by, each such test run alone in a
//! process of its own; `held.rs` what a paused
//! Subscription holds, over Xmip Storage that fails on demand;
//! `dead_message_queue.rs` a Message nothing matched, kept with why and
//! replayed; `panicked.rs` a carrying thread that panics, settled as failed;
//! `send.rs` the send step reading its Messages from the Ledger — Failed
//! and Completed written, a retry's backoff holding no thread and its count
//! surviving a restart, a Sequential Send Port's order; `send_group.rs` a
//! Send Port Group's one Journey per Port, and the deduplication key every
//! send carries; `group_correlation.rs` a Group naming a Correlation, its
//! key held for a delivery until every member has ended, blocking or
//! skipping on a failure; `message_act.rs` an operator's Resume and Dismiss
//! of a Message that failed; `send_killed.rs` the send step killed before it
//! sent and mid-send, and what another node, or the node restarted, sends;
//! `searched.rs` a Publication found by its searchable columns;
//! `send_raced.rs` another writer landing between a read and a claim;
//! `send_bounded.rs` a panicking send, a scan and a Publication bounded by
//! the pool, Messages another node holds keeping no place, renewal while a
//! scan is held up, and failure evidence after a restart;
//! `send_claim.rs` a claim found another's, or unconfirmed past its lease,
//! stopping a send's further attempts; `send_beside.rs` the next of a
//! sequence waiting beside the send ahead of it, never claimed again, and
//! one further behind given back and taken up once, sent to `holding.rs`'s
//! far end, which holds each send until the test lets it go;
//! `stream_order.rs` the Streams of one Receive Location reaching an
//! in-order Send Port in the order received, a burst handed over one by
//! one, and one read before its Publication is handed to the send step
//! handed over all the same; `send_after_durable.rs`
//! the next of a sequence let out to its far end only once the hand-on
//! ahead of it, another node's, is durable; `send_waiting.rs` retries that wait
//! in the Ledger holding no claim and no place, a healthy Port sent past
//! them, and a pass that tried nothing writing nothing; `send_streamed.rs`
//! a fan-out of a Message far larger than a chunk sent in bounded memory,
//! each chunk read once, a stalled far end freeing the others of its
//! Stream, and sends that gather waiting for room in the
//! node's byte budget; `roomed.rs` receives taking no more than their pool
//! and the node have room for, a Location that waits holding no place, and
//! the bytes carries hold within the node's
//! budget; `limited.rs` a Location within its limits; `sending.rs` the test
//! node that sends they run, and its far end;
//! `file_claims.rs` a dropped file whose Publication's reply was lost, its
//! claim settled by the Ledger's word and never given back on a guess;
//! `untold.rs` a far end that could not be told, audited once per reason;
//! `turned_away.rs` a caller past a bound turned away and audited while its
//! Location serves the next, and a listener that cannot bind stopping it;
//! `held_whole.rs` a Message above its Location's ceiling refused in words
//! before its sender is told, for its size where the Location takes no
//! large Messages and by the step that would hold it whole where it does,
//! audited and never read whole, and a send that gathers one above its
//! node's ceiling Failed in words; `large.rs` a large Message taken where
//! its Location takes large Messages and no step holds it whole, its
//! content never read for routing, matched only by a destination that
//! takes large Messages, and a Dead Message saying why where none does;
//! `audited.rs` a Publication's audit record carrying its Message and its
//! Stream's bytes, verified when read (ADR-0070); `work_process.rs` a Work
//! Process's Instances correlated, batched and finished after a kill;
//! `work_design.rs` that Work Process's design and the node it runs on, and
//! the designs and routes the other Work Process tests run;
//! `work_backlog.rs` a backlog over a few of its Receive Location's
//! sequences drained claiming, reading and turning each Message once, each
//! in its sequence's order;
//! `work_turning.rs` the flows and units they record, hold or panic with,
//! the node whose Work pool they count, and its step dispatching;
//! `work_debatch.rs` its Debatch through the one splitting implementation,
//! `work_debatch_room.rs` one waiting for the node's memory;
//! `work_instances.rs` an order delivered in parts looping back to its wait,
//! its Instance's own values and history listed, a failed turn retried and
//! dismissed, over `work_in_parts.rs`'s design and node;
//! `work_panicked.rs` a turn that panics written Failed with what it said,
//! its place and ownership given back on every path, the dispatching going
//! on; `work_bounded.rs` turns admitted under a place in the Work pool, each
//! Work Process its share, a queue read a page a round, in memory a page
//! bounds; `work_sequenced.rs` a turn of a Work Process naming a Correlation
//! that fails — a thrown error, a refusal, a panic — letting the next of its
//! key go on under `skip` and keeping it waiting under `block`;
//! `woken.rs` a Journey another node published taken up at once, by the
//! send step and by the Work Process step, neither waiting for its scan,
//! and what is due coming with the wake; `woken_behind.rs` a Journey
//! behind another Stream of its sequence taken up at once where another
//! node ends that Stream, by either step, and what a turn its Instance did
//! not take waits on; `claim_ahead.rs` a Message taken from its queue sent
//! under a claim answered once readable, its far end seeing it only once
//! the claim is durable, in process and over the wire, and a send whose
//! claim never is abandoned unseen, counting no try; `loopback.rs` Xmip
//! Storage reached over loopback;
//! `said.rs` a line said at once. `loopback.rs`, `receive_cycle.rs`,
//! `sending.rs`, `work_design.rs`, `work_turning.rs` and `said.rs` are the
//! timing program's too
//! (`tests/measured`), where what a hop's sequence check and a Work
//! Process's turn cost is measured.
#![expect(
    clippy::expect_used,
    reason = "a test's helper: a failed expect is the test failing"
)]
#![expect(clippy::panic, reason = "a test's helper: a panic is the test failing")]
#![expect(
    clippy::print_stderr,
    reason = "a test's helper says what its test left or measured, as the test itself may"
)]

mod allocated;
mod audited;
mod blackout;
mod bounded;
mod bytes_kept;
mod child_process;
mod claim_ahead;
mod context_kept;
mod dead_message_queue;
mod debugging;
mod direct_recovery;
mod drained;
mod fenced;
mod file_claims;
mod group_correlation;
mod halts;
mod head_proof;
mod held;
mod held_whole;
mod holding;
mod killed;
mod large;
mod limited;
mod loopback;
mod message_act;
mod paced;
mod panicked;
mod receive_cycle;
mod received_together;
mod roomed;
mod said;
mod sealed_debatch;
mod searched;
mod send;
mod send_after_durable;
mod send_audited;
mod send_behind;
mod send_beside;
mod send_bounded;
mod send_claim;
mod send_committed;
mod send_group;
mod send_killed;
mod send_paged;
mod send_raced;
mod send_reads;
mod send_receipt;
mod send_streamed;
mod send_waiting;
mod sending;
mod stopped;
mod stream_order;
mod turn_audit;
mod turned_away;
mod unsynced;
mod untold;
mod woken;
mod woken_behind;
mod work_backlog;
mod work_bounded;
mod work_debatch;
mod work_debatch_room;
mod work_design;
mod work_in_parts;
mod work_instances;
mod work_panicked;
mod work_process;
mod work_recovery;
mod work_resume;
mod work_sequenced;
mod work_turning;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use file::temporary::Folder;
use persist::storage::{Embedded, XmipStorage};
use rocksdb::RocksDb;
use secret::{Held, KekName, KeyStore};
use sqlite::Sqlite;

use halts::{At, halting};
use receive_cycle::receive_until_killed;
use said::say;

/// The environment variable naming what a child does.
const CHILD: &str = "XMIP_LEDGER_CHILD";
/// The environment variable naming the directory a child keeps its Ledger in.
const PLACE: &str = "XMIP_LEDGER_PLACE";
/// How long a child is given to show it is working.
const STARTED: Duration = Duration::from_mins(1);

/// A directory of a test's own, empty.
fn directory(test: &str) -> Folder {
    Folder::new(&format!("runtime-ledger-{test}"))
}

/// The platform's key store over `keys` (ADR-0063 clause 4).
fn keys(keys: &Path) -> Box<dyn KeyStore> {
    let store = cfg_select! {
        windows => Held::new(secret_dpapi::Dpapi::new(keys)),
        unix => Held::new(secret_file::KeyFile::new(keys)),
    };
    Box::new(store)
}

/// The test Storage node in `place`.
fn test_node(place: &Path) -> Arc<dyn XmipStorage> {
    test_node_at(place, Arc::new(xcore::SystemClock))
}

fn test_node_at(place: &Path, clock: Arc<dyn xcore::Clock>) -> Arc<dyn XmipStorage> {
    use persist::EncryptedStore;
    // The key directory is the key store's to make: it makes it private,
    // and a directory made here with the default mode it would refuse
    // (ADR-0063 clause 4).
    std::fs::create_dir_all(place).expect("its directory");
    let runtime = RocksDb::open(&place.join("runtime")).expect("the runtime database");
    let administration = Sqlite::in_memory().expect("the administration database");
    let audit = Sqlite::in_memory().expect("the audit database");
    let kek = KekName::new("storage").expect("a name");
    let keys = keys(&place.join("key"));
    Arc::new(
        Embedded::over(
            EncryptedStore::open(runtime, keys.as_ref(), &kek).expect("runtime"),
            EncryptedStore::open(administration, keys.as_ref(), &kek).expect("administration"),
            EncryptedStore::open(audit, keys.as_ref(), &kek).expect("audit"),
            clock,
        )
        .expect("the test Storage node"),
    )
}

/// The child: does what [`CHILD`] names, and nothing where nothing is named.
#[test]
fn child() {
    use direct_recovery::Route;
    let (Ok(what), Ok(place)) = (std::env::var(CHILD), std::env::var(PLACE)) else {
        return;
    };
    let place = PathBuf::from(place);
    match what.as_str() {
        "blackout-host" => return blackout::mixed::host(),
        "physical-primary" => return blackout::physical::primary(&place),
        "physical-witness" => return blackout::physical::witness(),
        "blackout-store" => return blackout::storage(&place, 0),
        "blackout-aged" => return blackout::storage(&place, 301),
        "blackout-worker" => return blackout::worker(Route::Sequenced),
        "blackout-partial" => return blackout::partial(),
        "blackout-record" => return blackout::record(&place),
        "blackout-direct" => return blackout::worker(Route::Single),
        "blackout-sealed" => return blackout::sealed(),
        "blackout-debatch" => return blackout::debatch(),
        "blackout-work" => return blackout::waiting(),
        _ => child_process::ending_with_its_test(),
    }
    match what.as_str() {
        "direct-queued" => direct_recovery::publish(&test_node(&place), Route::Single, false),
        "direct-interrupted" => direct_recovery::publish(&test_node(&place), Route::Single, true),
        "group-queued" => direct_recovery::publish(&test_node(&place), Route::Group, false),
        "group-interrupted" => direct_recovery::publish(&test_node(&place), Route::Group, true),
        "group-sequenced" => direct_recovery::publish(&test_node(&place), Route::Sequenced, true),
        "receive" => receive_until_killed(&test_node(&place)),
        "halt" => receive_until_killed(&halting(test_node(&place), At::Publication)),
        "sealed" => sealed_debatch::seal(&test_node(&place)),
        "publish" => send_killed::publish_until_killed(&test_node(&place)),
        "skipped" => message_act::skipped::fail_in_child(&place),
        "accepted" => send_committed::accepted(&place),
        "sending" => send_killed::send_until_killed(&test_node(&place)),
        "fenced" => fenced::send_in_order_until_killed(&test_node(&place)),
        "working" => work_process::work_until_killed(&test_node(&place)),
        "resume-due" => work_resume::resume(&test_node(&place), true),
        "resume-arrival" => work_resume::resume(&test_node(&place), false),
        "work-timer" => work_recovery::waiting(&test_node(&place)),
        "work-interrupted" => work_recovery::interrupted(&test_node(&place)),
        "turn-audit" => turn_audit::commit_until_killed(&test_node(&place), None),
        "turn-written" => {
            turn_audit::commit_until_killed(&test_node(&place), Some(place.join("output")));
        }
        "unsynced" => unsynced::answered_until_killed(&place),
        other => panic!("no child does '{other}'"),
    }
}
