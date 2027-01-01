//! Streams of one Receive Location reach an in-order Send Port in the
//! order they were received, one through a Work Process and one straight
//! there, and nothing waits for ever (the owner, 2026-10-22: *Default one
//! stream, message, journey at a time. Put it in the ledger if it is not
//! processed now*).
//!
//! Stream S1 goes through a Work Process, which publishes its Message to
//! `Out` later; S2, received behind S1, goes to `Out` directly. S2 is not
//! being processed while S1 heads the Location's sequence, so its Message
//! takes no place at `Out` until S1 has ended: S1's Message goes first, and
//! S2's follows (`xmip_core_runtime::sequence::take_late`).
//!
//! Straight to `Out`, each Stream's Message is claimed in its Publication
//! and handed to the send step in memory; one behind the Stream ahead is
//! handed over as that one ends, however its queue was read meanwhile.

use std::io::Cursor;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::{Duration, Instant};

use configure::OnFailure;
use expression::Expression;
use process::{Compiled, DesignFormat, NoResources};
use process_bpmn::Bpmn;
use receive::ReceivedStream;
use route::{Subscriber, Subscription};
use xcore::ScalarValue;
use xmip_core_runtime::fixture::{Failing, FarEnd, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, Runtime, carry};
use xmip_core_runtime::work_step::{NoUnits, Running, turn_due};

use super::holding::Holding;
use super::receive_cycle::{node, on_working_node};
use super::sending::{
    PATIENCE, dispatching, in_order, interleaving, memory, out, sender, taking, took, until,
    waiting,
};

/// The Work Process: a Message marked and published back.
const ENRICH: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
    id="D" targetNamespace="urn:example:orders">
  <bpmn:process id="Enrich" isExecutable="true">
    <bpmn:startEvent id="Arrived"/>
    <bpmn:task id="Mark">
      <bpmn:dataOutputAssociation id="Marked">
        <bpmn:assignment><bpmn:from>"enriched"</bpmn:from><bpmn:to>message.Status</bpmn:to></bpmn:assignment>
      </bpmn:dataOutputAssociation>
    </bpmn:task>
    <bpmn:sendTask id="Publish"/>
    <bpmn:endEvent id="Done"/>
    <bpmn:sequenceFlow id="F1" sourceRef="Arrived" targetRef="Mark"/>
    <bpmn:sequenceFlow id="F2" sourceRef="Mark" targetRef="Publish"/>
    <bpmn:sequenceFlow id="F3" sourceRef="Publish" targetRef="Done"/>
  </bpmn:process>
</bpmn:definitions>"#;

fn route_header() -> String {
    let header = context::property::header("http", "x-route");
    expression::context_name(&header).text().to_string()
}

pub(super) fn enrich() -> Running {
    let program = Bpmn.compile(ENRICH, &NoResources).expect("compiles");
    let flow = Compiled::new(program).expect("opens");
    let cluster = configure::fixture::test_cluster().scope();
    Running::new(
        (&cluster, "Enrich"),
        Box::new(flow),
        &[],
        &[],
        Arc::new(NoUnits),
    )
    .expect("it runs")
}

pub(super) fn routes() -> Vec<Subscription> {
    let header = route_header();
    let route = |name: &str, to: Subscriber, filter: String| {
        Subscription::new(name, to, Expression::parse(&filter).expect("compiles"))
    };
    vec![
        route(
            "work",
            Subscriber::WorkProcess("Enrich".into()),
            format!("{header} == \"process\" && message.Status.is_none()"),
        ),
        route(
            "direct",
            Subscriber::SendPort("Out".into()),
            format!("{header} == \"direct\""),
        ),
        route(
            "enriched",
            Subscriber::SendPort("Out".into()),
            "message.Status == \"enriched\"".to_string(),
        ),
    ]
}

pub(super) fn stream(text: &str, route: &str) -> ReceivedStream {
    ReceivedStream::new(Cursor::new(text.as_bytes().to_vec()), "tcp://127.0.0.1:1").with_header(
        "http",
        "x-route",
        ScalarValue::Text(route.to_string().into()),
    )
}

#[test]
fn a_stream_behind_another_takes_its_send_place_only_once_the_first_has_ended() {
    let storage = memory();
    let (far, taken) = FarEnd::answering(taking());
    let sending = sender(node(), far, out(in_order(OnFailure::Block)));
    on_working_node(
        &storage,
        (CHUNK, &routes()),
        (sending, vec![enrich()]),
        |runtime, pickup, gate| {
            assert!(!gate.points.is_empty(), "the Location's own sequence");
            dispatching(runtime, |_| {
                for (text, route) in [("first stream", "process"), ("second stream", "direct")] {
                    let carried = carry(runtime, pickup, gate, stream(text, route));
                    assert_eq!(carried.cycle(), ReceiveCycle::Completed, "{text}");
                }
                let until = Instant::now() + Duration::from_secs(10);
                while took(&taken).len() < 2 && Instant::now() < until {
                    let _ = turn_due(runtime, pickup);
                    std::thread::sleep(Duration::from_millis(5));
                }
            });
        },
    );
    assert_eq!(
        took(&taken),
        ["first stream", "second stream"],
        "S1, through its Work Process, before S2, and neither waits for ever"
    );
}

/// A burst of Streams of one Receive Location, each straight to a Send
/// Port, goes in the order received, each handed over as the one ahead
/// of it ends: past a page kept behind the head, with the scan of every
/// queue too far off to carry any (ADR-0018, amendment 2026-12-05).
#[test]
fn a_burst_behind_one_sequence_is_handed_over_one_by_one_past_a_page() {
    const BURST: usize = 300;
    let storage = memory();
    let (far, taken) = FarEnd::answering(taking());
    let mut sending = sender(node(), far, out(|_| {}));
    sending.tuning.send_scan = Duration::from_mins(10);
    let sent: Vec<String> = (0..BURST).map(|at| format!("stream {at:03}")).collect();
    on_working_node(
        &storage,
        (CHUNK, &routes()),
        (sending, Vec::new()),
        |runtime, pickup, gate| {
            assert!(!gate.points.is_empty(), "the Location's own sequence");
            dispatching(runtime, |_| {
                for text in &sent {
                    let carried = carry(runtime, pickup, gate, stream(text, "direct"));
                    assert_eq!(carried.cycle(), ReceiveCycle::Completed, "{text}");
                }
                let until = Instant::now() + Duration::from_secs(30);
                while took(&taken).len() < BURST && Instant::now() < until {
                    std::thread::sleep(Duration::from_millis(5));
                }
            });
        },
    );
    let took = took(&taken);
    assert_eq!(took.len(), BURST, "every Stream, none waiting for a scan");
    assert_eq!(took, sent, "in the order received");
}

/// A Stream whose Message a read of `Out`'s queue meets between its
/// Publication's write, which claimed it, and its hand to the send step is
/// handed over all the same as the Streams ahead of it end: the read passes
/// it as the node's own and keeps its place, and its pass, ended behind,
/// reads the queue again from there. Until 2026-12-07 such a read took it
/// up as no one's and gave it back once its claim was refused as
/// another's, and its pass found the reads gone past it, so it and every
/// Stream behind it waited for the scan of every queue; a loaded machine
/// opened that gap (open problem 443). The far end holds the first
/// Stream's send, so the third is behind two; the scan is ten minutes off.
#[test]
fn a_stream_read_before_its_publication_is_handed_on_is_handed_over_all_the_same() {
    let (failing, storage) = interleaving();
    let holding = Arc::new(Holding::default());
    let held = Arc::clone(&holding);
    let (far, taken) = FarEnd::answering(Box::new(move |_| held.hold()));
    let mut sending = sender(node(), far, out(|_| {}));
    sending.tuning.send_scan = Duration::from_mins(10);
    let sent = ["stream 0", "stream 1", "stream 2"];
    on_working_node(
        &storage,
        (CHUNK, &routes()),
        (sending, Vec::new()),
        |runtime, pickup, gate| {
            let carried = |text: &str| {
                let carried = carry(runtime, pickup, gate, stream(text, "direct"));
                assert_eq!(carried.cycle(), ReceiveCycle::Completed, "{text}");
            };
            let reads: &Failing = &failing;
            dispatching(runtime, |_| {
                until(
                    || reads.asked_times(Operation::ReadDue) > 0,
                    "the first scan",
                );
                carried(sent[0]);
                holding.reached(1);
                carried(sent[1]);
                std::thread::scope(|scope| {
                    let (written, told_written) = channel();
                    let (read, told_read) = channel();
                    scope.spawn(move || read_between(runtime, reads, (told_written, read)));
                    reads.after(
                        Operation::Publish,
                        Box::new(move || {
                            #[expect(
                                clippy::let_underscore_must_use,
                                reason = "the word finds nobody only once the reader gave up waiting, and the test then fails on its order"
                            )]
                            let _ = written.send(());
                            #[expect(
                                clippy::let_underscore_must_use,
                                reason = "no answer comes only once the reader gave up, and the publication goes on as it would"
                            )]
                            let _ = told_read.recv();
                        }),
                    );
                    carried(sent[2]);
                });
                for _ in &sent {
                    holding.let_go();
                }
                until(
                    || took(&taken).len() == sent.len(),
                    "every Stream, none waiting for a scan",
                );
            });
        },
    );
    assert_eq!(took(&taken), sent, "in the order received");
}

/// Once the Publication of the last Stream carried is `written`, and before
/// its Message is handed to the send step: `Out`'s queue read to its end,
/// and a claim that read began answered — then `read` told.
fn read_between(
    runtime: &Runtime<'_>,
    reads: &Failing,
    (written, read): (Receiver<()>, Sender<()>),
) {
    if written.recv_timeout(PATIENCE).is_err() {
        return;
    }
    let queue = runtime.send.queue(&Subscriber::SendPort("Out".into()));
    let last = *waiting(runtime).last().expect("its Message in the queue");
    // A read asked again begins only once the one before it has ended.
    for _ in 0..2 {
        let before = reads.asked_times(Operation::ReadDue);
        runtime.send.ask(queue);
        until(
            || reads.asked_times(Operation::ReadDue) > before,
            "a read of the queue",
        );
    }
    until(
        || !runtime.send.takes(last),
        "a claim the read began answered",
    );
    #[expect(
        clippy::let_underscore_must_use,
        reason = "the word finds nobody only once the publication it holds has ended"
    )]
    let _ = read.send(());
}
