//! An operator's acts on a Message that failed (`runtime-model.md` section
//! 13: Resume and Dismiss):
//!
//! - Resume sends it again from its Send Port's queue, once its fault is
//!   fixed, and audits who acted;
//! - on a Sequential Send Port that blocks behind it, Resume keeps its place,
//!   so its sequence goes on in order from it, and Dismiss ends it
//!   Dismissed and lets the next of its sequence go;
//! - an act on a Message that has not failed, or on none, is refused in
//!   words, and so is a word that is no act on a Message;
//! - the Port's figures say it is blocked while the failed Message waits,
//!   and neither failing nor blocked once it is acted on, its last failure
//!   kept apart as history;
//! - a scan whose read of the queue came before the Message failed takes
//!   nothing of it once its failure is settled, so an act claims it at
//!   once, never refused as though another node held it.

pub(super) mod skipped;

use std::assert_matches;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};

use action::Act;
use audit_file::FileSink;
use configure::OnFailure;
use journey::XmipJourneyState;
use transport::TransportError;
use xaudit::program_audit::ProgramAudit;
use xcore::XmipJourneyId;
use xmip_core_runtime::fixture::{Answer, FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;

use super::directory;
use super::receive_cycle::{node, on_node};
use super::sending::{
    PATIENCE, dispatching, entries, in_order, interleaving, journey, memory, onward, order, out,
    sender, took, until, waiting,
};

/// A far end refusing `order <refused>` for good until `fixed`.
pub(super) fn broken_for(refused: u32, fixed: &Arc<AtomicBool>) -> Answer {
    let fixed = Arc::clone(fixed);
    let refusing = format!("order {refused}");
    Box::new(move |bytes| {
        if !fixed.load(Ordering::Acquire) && bytes == refusing.as_bytes() {
            return Err(TransportError {
                message: "the far end is broken".to_string(),
                retryable: false,
            });
        }
        Ok(())
    })
}

#[test]
fn a_resume_sends_a_failed_message_again_once_its_fault_is_fixed_and_is_audited() {
    let at = directory("journey-act");
    let storage = memory();
    let fixed = Arc::new(AtomicBool::new(false));
    let (far, taken) = FarEnd::answering(broken_for(1, &fixed));
    let mut sending = sender(node(), far, out(|_| {}));
    sending.audit = Some(ProgramAudit::new(
        "xmip-runtime journey act tests",
        Some(FileSink::new(&*at)),
    ));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                told.wait_for(id, "failed");
                let refused = runtime.send.act(&id.to_string(), Act::Replay, "alice");
                assert_matches!(refused, Err(said) if said.contains("Resume, Dismiss"));

                fixed.store(true, Ordering::Release);
                let said = runtime
                    .send
                    .act(&id.to_string(), Act::Resume, "alice")
                    .expect("resumed");
                assert!(said.contains("resumed by alice"), "{said}");
                told.wait_for(id, "completed");
                let sent = journey(storage.as_ref(), id);
                assert_eq!(sent.state(), XmipJourneyState::Completed);
                let acts: Vec<String> = entries(storage.as_ref(), id)
                    .into_iter()
                    .map(|entry| entry.action.clone())
                    .collect();
                assert_eq!(acts, ["send", "resume", "send"], "its history kept");
                assert_eq!(took(&taken), ["order 1"]);
                assert_eq!(waiting(runtime), [] as [XmipJourneyId; 0]);

                let again = runtime.send.act(&id.to_string(), Act::Resume, "alice");
                assert_matches!(
                    again,
                    Err(said) if said.starts_with("REFUSED") && said.contains("Failed"),
                    "a Completed Journey is not resumed"
                );
                let none = XmipJourneyId::new(7).to_string();
                let unknown = runtime.send.act(&none, Act::Dismiss, "alice");
                assert_matches!(unknown, Err(said) if said.contains("no Journey"));
            });
        },
    );
    xaudit::keeper::settle();
    let text = std::fs::read_to_string(at.join(xaudit::audit_store::FILE_NAME)).expect("kept");
    assert!(text.contains("action = \"journey.resume\""), "{text}");
    assert!(text.contains("\"by\" = \"alice\""), "{text}");
}

/// Six orders through a Sequential `Out` that blocks, the third refused
/// until `act` is taken on it: what the far end took, and the Journey.
fn blocked_then(act: Act) -> (Vec<String>, XmipJourneyState, Vec<XmipJourneyId>) {
    let storage = memory();
    let fixed = Arc::new(AtomicBool::new(false));
    let (far, taken) = FarEnd::answering(broken_for(3, &fixed));
    let sequential = out(|port| {
        in_order(OnFailure::Block)(port);
    });
    let mut state = XmipJourneyState::Active;
    let mut left = Vec::new();
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, sequential),
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let ids: Vec<XmipJourneyId> = (1..=6)
                    .map(|n| carry(runtime, pickup, gate, order(n)).journeys[0].journey_id())
                    .collect();
                told.wait_for(ids[2], "failed");
                assert_eq!(waiting(runtime), ids[2..], "blocked behind it");
                let now = || {
                    let figures = &runtime.send.figures()["Out"];
                    (figures.failing, figures.blocked)
                };
                until(|| now() == (1, true), "said blocked");
                fixed.store(true, Ordering::Release);
                runtime
                    .send
                    .act(&ids[2].to_string(), act, "alice")
                    .expect("acted");
                // A scan that read it Failed just before the act may say so
                // once more; the next reads it as the act left it.
                until(|| now() == (0, false), "acted on: none failing now");
                let last = runtime.send.figures()["Out"].last_failure.clone();
                assert_eq!(last.map(|(id, _)| id), Some(ids[2].to_string()), "history");
                for (place, id) in ids.iter().enumerate() {
                    if place != 2 {
                        told.wait_for(*id, "completed");
                    }
                }
                if act == Act::Resume {
                    told.wait_for(ids[2], "completed");
                }
                state = journey(storage.as_ref(), ids[2]).state();
                left = waiting(runtime);
            });
        },
    );
    (took(&taken), state, left)
}

#[test]
fn a_resume_of_a_message_a_sequential_port_blocks_behind_keeps_its_order() {
    let (took, state, left) = blocked_then(Act::Resume);
    let all: Vec<String> = (1..=6).map(|n| format!("order {n}")).collect();
    assert_eq!(took, all, "in order, from it");
    assert_eq!(state, XmipJourneyState::Completed);
    assert_eq!(left, [] as [XmipJourneyId; 0]);
}

#[test]
fn a_dismiss_ends_a_failed_message_dismissed_and_lets_its_sequence_go() {
    let (took, state, left) = blocked_then(Act::Dismiss);
    assert_eq!(
        took,
        ["order 1", "order 2", "order 4", "order 5", "order 6"]
    );
    assert_eq!(
        state,
        XmipJourneyState::Dismissed,
        "a decision, not a failure"
    );
    assert!(left.is_empty(), "out of its queue");
}

#[test]
fn a_scan_whose_read_came_before_a_failure_was_settled_takes_nothing_of_it() {
    // A scan reads `Out`'s queue while the Message's pass is under way, so
    // its read shows the Message due and not failed; the failure lands and
    // is settled, and only then does the scan go on with what it read. Its
    // read is that pass's past: it takes nothing of the Message, so an act
    // claims it at once. Until 2026-11-15 such a scan claimed it for a
    // moment, and an act in that moment was refused as claimed by another.
    let (interleaved, storage) = interleaving();
    let fixed = Arc::new(AtomicBool::new(false));
    let (far, _) = FarEnd::answering(broken_for(1, &fixed));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, out(|_| {})),
        |runtime, pickup, gate| {
            let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
            let (read, was_read) = mpsc::channel::<()>();
            let (settled, was_settled) = mpsc::channel::<()>();
            let (scanned, was_scanned) = mpsc::channel::<()>();
            let (release, released) = mpsc::channel::<()>();
            let reading = Arc::clone(&interleaved);
            // Before the pass's hand-on lands, a scan reads the queue, and
            // holds what it read until that pass is settled.
            interleaved.before(
                Operation::HandOn,
                Box::new(move || {
                    reading.after(
                        Operation::ReadDue,
                        Box::new(move || {
                            read.send(()).expect("told");
                            was_settled.recv_timeout(PATIENCE).expect("settled");
                        }),
                    );
                    was_read.recv_timeout(PATIENCE).expect("the queue read");
                }),
            );
            dispatching(runtime, |told| {
                told.wait_for(id, "failed");
                // A take of it, were the scan to take one, held at its claim
                // until it is looked at, so it cannot end unseen.
                let armed = Arc::new(AtomicBool::new(true));
                let holding = Arc::clone(&armed);
                interleaved.before(
                    Operation::Claim,
                    Box::new(move || {
                        if holding.load(Ordering::Acquire) {
                            #[expect(
                                clippy::let_underscore_must_use,
                                reason = "the hold ends either way: the test let it go, or its \
                                          patience ran out and the test fails on what it holds"
                            )]
                            let _ = released.recv_timeout(PATIENCE);
                        }
                    }),
                );
                // The next read of the queue is the next scan's: the scan
                // that read before the failure has ended by then.
                interleaved.after(
                    Operation::ReadDue,
                    Box::new(move || {
                        #[expect(
                            clippy::let_underscore_must_use,
                            reason = "a later scan's word finds nobody once the test stopped \
                                      waiting for the first"
                        )]
                        let _ = scanned.send(());
                    }),
                );
                settled.send(()).expect("told");
                was_scanned.recv_timeout(PATIENCE).expect("scanned again");
                let taken = runtime.send.takes(id);
                assert!(!taken, "a scan whose read came before its failure took it");
                armed.store(false, Ordering::Release);
                drop(release);
                fixed.store(true, Ordering::Release);
                let said = runtime.send.act(&id.to_string(), Act::Resume, "alice");
                let said = said.expect("resumed, not refused");
                assert!(said.contains("resumed by alice"), "{said}");
                told.wait_for(id, "completed");
            });
        },
    );
}
