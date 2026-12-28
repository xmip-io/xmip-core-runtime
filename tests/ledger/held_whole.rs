//! A step that must hold a Message whole takes it only up to its node's
//! ceiling (`[tuning] whole_chunks`, else the node's byte budget;
//! `runtime-model.md` section 3, *A node's budget beside its pools*; open
//! problems 38 and 50; the owner, 2026-12-02: *I thought we solved larger
//! messages than available memory. Streams, read in chunks and storage*):
//!
//! - a Message at its Receive Location's ceiling passes a step that reads
//!   it whole — routing through a path into its content — and one a byte
//!   over is refused in words before its sender is told: at a Location
//!   that takes no large Messages for its size alone, at one that takes
//!   them (`allow_large_message`; open problem 256) by the step that would
//!   hold it whole; its far end told it is refused, never that it was
//!   taken, and the refusal audited;
//! - a Message far over the ceiling is refused without being read whole,
//!   what this process allocated counted;
//! - a send whose transport gathers takes a Message at its node's ceiling
//!   and fails one a byte over in words — routed where the ceiling is
//!   higher, each node's its own — its Journey Failed and kept in its
//!   queue for an operator's Resume or Dismiss, nothing held for it.

use std::assert_matches;
use std::io::Cursor;
use std::sync::{Arc, Mutex};
use xcore::Mechanism;
use xcore::lock::Locked;

use audit_file::FileSink;
use expression::Expression;
use identify::{IdentifyError, MessageIdentifier, Presented};
use journey::JourneyState;
use message::Message;
use path::{Namespaces, PathEngine};
use path_dot::DotLanguage;
use receive::ReceivedStream;
use route::{Gathering, Source, Subscriber, Subscription};
use route_content::ContentSource;
use transport::{Acknowledgement, Arrivals, Directions, Refusal, Transport, Verdict, Waiting};
use xaudit::program_audit::ProgramAudit;
use xmip_core_runtime::budget::{Ceiling, Lane, NodeBudget};
use xmip_core_runtime::fixture::FarEnd;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, Runtime, carry};
use xmip_core_runtime::outcome::{Arrived, Refused};
use xmip_core_runtime::receiving::{ReceiveGate, Receiving};
use xmip_core_runtime::stopping::Stopping;
use xmip_core_runtime::tuning::Tuning;

use super::bounded::{Made, alone};
use super::drained::location;
use super::receive_cycle::{node, on_node, on_runtime_with};
use super::sending::{dispatching, journey, memory, onward, out, sender, taking, waiting};
use super::stopped::until_stopped;
use super::{directory, test_node};

/// The ceiling the Receive Location's tests hold their Messages to: a few
/// kilobytes, so a Message at it and one over it are small.
pub(super) const CEILING: u64 = 4096;

/// An order of exactly `length` bytes, its identifier `A-1`.
pub(super) fn order(length: u64) -> Vec<u8> {
    let tail = br#""}}"#;
    let mut order = br#"{"order":{"id":"A-1","pad":""#.to_vec();
    order.resize(usize::try_from(length).expect("small") - tail.len(), b'x');
    order.extend_from_slice(tail);
    order
}

/// The Subscription `orders`, by an order's identifier read through a path
/// into its content — a step that holds the content whole — to a Send Port
/// this node has no Location for.
pub(super) fn by_content() -> [Subscription; 1] {
    [Subscription::new(
        "orders",
        Subscriber::SendPort("Out".to_string()),
        Expression::parse("\"content:dot:order.id\" = 'A-1'").expect("compiles"),
    )]
}

/// What a node reading content through the dot language compiles
/// `subscriptions`' filters into.
pub(super) fn reading_content(subscriptions: &[Subscription]) -> Gathering {
    let engine = PathEngine::new(vec![Box::new(DotLanguage)]);
    let content = ContentSource::new(engine, Namespaces::new());
    let sources: [&dyn Source; 1] = [&content];
    Gathering::of(&sources, subscriptions)
}

/// A Stream received from loopback.
pub(super) fn received(body: impl std::io::Read + Send + 'static) -> ReceivedStream {
    ReceivedStream::new(body, "tcp://127.0.0.1:1")
}

/// A far end handing over its `bodies` once, in order, and keeping the
/// verdict each was told.
struct Handing {
    bodies: Mutex<Vec<Vec<u8>>>,
    told: Arc<Mutex<Vec<Verdict>>>,
}

impl Transport for Handing {
    fn name(&self) -> &'static str {
        "handing"
    }

    fn directions(&self) -> Directions {
        Directions::RECEIVE
    }

    fn arrivals(&self) -> Arrivals {
        Arrivals::Ordered("each told before the next receive")
    }

    fn waiting(&self) -> Waiting {
        Waiting::Polled("it hands over what it holds at once")
    }

    fn receive_up_to(&self, most: usize) -> transport::Result<Vec<transport::Arrived>> {
        let mut bodies = self.bodies.locked();
        let taken = most.min(bodies.len());
        Ok(bodies
            .drain(..taken)
            .enumerate()
            .map(|(place, body)| {
                let told = Arc::clone(&self.told);
                let acknowledgement = Acknowledgement::deferred(move |verdict| {
                    told.locked().push(verdict);
                    Ok(())
                });
                let from = format!("handing://in/{place}");
                transport::Arrived::new(from, Cursor::new(body), acknowledgement)
            })
            .collect())
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Streamed("it sends nothing")
    }

    fn taking(&self) -> transport::Taking {
        transport::Taking::Streamed("each body is read as the runtime asks")
    }

    fn send_from(&self, _: &str, _: transport::Outgoing<'_>) -> transport::Result<()> {
        Ok(())
    }
}

#[test]
fn a_message_over_the_ceiling_of_a_location_taking_no_large_messages_is_refused_before_it_is_told()
{
    refused_before_told(
        Lane::Small,
        "a Message over the 4096 bytes the Receive Location 'In' takes: it takes no large \
         Messages",
    );
}

#[test]
fn a_message_over_the_ceiling_of_a_step_holding_it_whole_is_refused_before_it_is_told() {
    refused_before_told(
        Lane::Large,
        "4097 bytes is over the 4096 bytes a step that holds a Message whole takes",
    );
}

/// A message identifier that reads the Message's envelope whole, as an
/// interchange's does: a step that holds it whole.
struct ReadsWhole;

impl MessageIdentifier for ReadsWhole {
    fn mechanism(&self) -> Mechanism {
        xcore::mechanism::stand_in::edi_x12_interchange()
    }

    fn identify(&self, message: &Message) -> Result<Option<Presented>, IdentifyError> {
        message.sections()[0].stream.load()?;
        Ok(None)
    }
}

/// A Message at the ceiling of a Location in `lane`, routed by a path into
/// its content, and one a byte over, refused in `words` before its sender
/// is told, and audited: at a Location that takes large Messages, by a
/// message identifier that reads it whole.
fn refused_before_told(lane: Lane, words: &str) {
    let at = directory(if lane.large() {
        "held-whole-large"
    } else {
        "held-whole"
    });
    let storage = test_node(&at.join("node"));
    let audited = at.join("audit");
    let subscriptions = by_content();
    let told = Arc::new(Mutex::new(Vec::new()));
    let arrived = Mutex::new(Vec::new());
    let reads: [&dyn MessageIdentifier; 1] = [&ReadsWhole];
    let ended = on_runtime_with(&storage, CHUNK, &subscriptions, |runtime, pickup, gate| {
        let gathering = reading_content(&subscriptions);
        let runtime = Runtime {
            gathering: &gathering,
            message_identifiers: if lane.large() { &reads } else { &[] },
            ..*runtime
        };
        let gate = ReceiveGate {
            ceiling: Ceiling::of(CEILING),
            lane,
            ..gate.clone()
        };
        let handing = Box::new(Handing {
            bodies: Mutex::new(vec![order(CEILING), order(CEILING + 1)]),
            told: Arc::clone(&told),
        });
        let location = Receiving {
            audit: Some(ProgramAudit::new(
                "xmip-runtime held-whole tests",
                Some(FileSink::new(&audited)),
            )),
            ..location("handing://in", handing, &gate)
        };
        let stopping = Stopping::default();
        until_stopped(&location, (&runtime, pickup), &stopping, |carried| {
            let mut arrived = arrived.locked();
            arrived.push(carried.arrived.clone());
            if arrived.len() == 2 {
                stopping.raise();
            }
        })
    });
    ended.expect("the Location went on, and stopped when asked");
    let arrived = arrived.locked().clone();
    assert_matches!(
        arrived[0],
        Arrived::Routed { .. },
        "at the ceiling, read whole and routed"
    );
    let Arrived::Refused {
        reason: Refused::Ceiling(over),
    } = &arrived[1]
    else {
        panic!("a byte over, refused for the ceiling: {:?}", arrived[1]);
    };
    assert!(over.to_string().starts_with(words), "{over}");
    assert_eq!(
        *told.locked(),
        [Verdict::Accepted, Verdict::Refused(Refusal::Unacceptable)],
        "the one over refused, never acknowledged: its sender answers for it still"
    );
    xaudit::keeper::settle();
    let text =
        std::fs::read_to_string(audited.join(xaudit::audit_store::FILE_NAME)).expect("audited");
    let refused = "the Receive Location 'In' refused a Stream above its ceiling: ";
    assert!(text.contains(&format!("{refused}{words}")), "{text}");
}

#[test]
fn a_message_far_over_the_ceiling_is_refused_without_being_read_whole() {
    alone(
        "held_whole::a_message_far_over_the_ceiling_is_refused_without_being_read_whole",
        refused_unread,
    );
}

fn refused_unread() {
    const LENGTH: u64 = 64 * 1024 * 1024;
    let place = directory("held-whole-unread");
    let node = test_node(&place);
    let subscriptions = by_content();
    let (most, carried) = on_runtime_with(&node, CHUNK, &subscriptions, |runtime, pickup, gate| {
        let gathering = reading_content(&subscriptions);
        let runtime = Runtime {
            gathering: &gathering,
            ..*runtime
        };
        let gate = ReceiveGate {
            ceiling: Ceiling::of(CEILING),
            ..gate.clone()
        };
        xcore::held::above(|| carry(&runtime, pickup, &gate, received(Made::of(LENGTH))))
    });
    eprintln!(
        "HELD WHOLE a Message of {LENGTH} bytes over a ceiling of {CEILING} held {most} bytes \
         at most, refused"
    );
    assert_matches!(
        carried.arrived,
        Arrived::Refused {
            reason: Refused::Ceiling(_)
        }
    );
    assert_eq!(carried.cycle(), ReceiveCycle::Refused, "never acknowledged");
    // What `bounded.rs` holds a Stream carried in to: a few chunks, never
    // the sixty-four MiB a whole read would hold.
    assert!(most < 4 * 1024 * 1024, "{most} bytes held at once");
}

#[test]
fn a_send_that_gathers_takes_a_message_at_the_ceiling_and_fails_one_over_in_words() {
    let storage = memory();
    let (far, taken) = FarEnd::answering(taking());
    let sending = sender(node(), far, out(|_| {}));
    let chunk = CHUNK as u64;
    // Each node's ceiling is its own: a Message routed where the ceiling
    // is higher is sent by a node whose ceiling is one chunk.
    let tight = NodeBudget::of(&Tuning {
        whole_chunks: Some(1),
        ..Tuning::default()
    });
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            let sends = Runtime {
                budget: &tight,
                ..*runtime
            };
            assert_eq!(sends.budget.ceiling, Ceiling::of(chunk), "one chunk");
            dispatching(&sends, |told| {
                let at = carry(runtime, pickup, gate, received(Made::of(chunk)));
                let over = carry(runtime, pickup, gate, received(Made::of(chunk + 1)));
                for carried in [&at, &over] {
                    assert_eq!(carried.cycle(), ReceiveCycle::Completed, "no step held it");
                }
                let (at, over) = (at.journeys[0].journey_id(), over.journeys[0].journey_id());
                told.wait_for(at, "completed");
                told.wait_for(over, "failed");
                let failed = journey(storage.as_ref(), over);
                assert_eq!(failed.state, JourneyState::Failed);
                let said = &failed.entries().last().expect("its send").outcome;
                let words = format!("{} bytes is over the {chunk} bytes", chunk + 1);
                assert!(said.contains(&words), "{said}");
                assert_eq!(
                    waiting(runtime),
                    [over],
                    "kept for an operator's Resume or Dismiss"
                );
                assert_eq!(sends.budget.small.sent.held(), 0, "nothing held for it");
            });
        },
    );
    let taken = taken.locked();
    assert_eq!(taken.len(), 1, "the one at the ceiling alone");
    assert_eq!(taken[0].len() as u64, chunk, "whole");
}
