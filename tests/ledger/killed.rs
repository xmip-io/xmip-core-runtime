//! A kill before Publication can leave only private, reclaimable chunks.
//! Every Message acknowledged before a kill must survive.

use std::assert_matches;

use journey::XmipJourney;
use message::XmipMessage;
use xcore::{XmipJourneyId, XmipMessageId, XmipStreamId};

use xmip_core_runtime::ledger::Chunks;

use super::child_process::ChildProcess;
use super::{STARTED, directory, test_node};

/// One completed receive as the child said it: the number its content
/// carries, its Message and its Journeys.
struct Acknowledged {
    number: u64,
    message: XmipMessageId,
    journeys: Vec<XmipJourneyId>,
}

fn acknowledged(said: &str) -> Acknowledged {
    let mut words = said.split_whitespace();
    let mut next = || words.next().expect("a word");
    let number = next().parse().expect("a number");
    let message = XmipMessageId::new(next().parse().expect("a Message"));
    let journeys = next()
        .split(',')
        .map(|id| XmipJourneyId::new(id.parse().expect("a Journey")))
        .collect();
    Acknowledged {
        number,
        message,
        journeys,
    }
}

#[test]
fn a_message_acknowledged_before_the_kill_is_in_the_ledger_after_it() {
    let place = directory("acknowledged");
    let child = ChildProcess::start("receive", &place);
    let mut received = Vec::new();
    while received.len() < 100 {
        received.push(acknowledged(&child.heard("received ", STARTED)));
    }
    received.extend(
        child
            .killed()
            .iter()
            .filter_map(|line| line.find("received ").map(|at| &line[at + 9..]))
            .map(acknowledged),
    );

    let node = test_node(&place);
    for one in &received {
        let record = node
            .read_message(one.message)
            .expect("read")
            .unwrap_or_else(|| panic!("acknowledged Message {} lost", one.number));
        let message =
            XmipMessage::from_record(&record.body, |stream| Chunks::referred(&node, stream))
                .expect("the Message reads back");
        let expected = format!("order {}", one.number);
        assert_eq!(
            message.sections()[0]
                .stream
                .load()
                .expect("the Ledger reads it"),
            expected.as_bytes()
        );
        assert_eq!(one.journeys.len(), 1, "one per matched Subscription");
        for journey in &one.journeys {
            let record = node
                .read_journey(*journey)
                .expect("read")
                .unwrap_or_else(|| panic!("the Journey of Message {} lost", one.number));
            let journey = XmipJourney::from_record(&record.body).expect("the Journey reads back");
            assert_eq!(journey.messages()[0].message_id, one.message);
            assert_eq!(
                journey.cause().map(|cause| cause.subscription_id.as_str()),
                Some("onward")
            );
        }
    }
    drop(node);
}

#[test]
fn a_receive_killed_after_its_chunks_and_before_publication_leaves_no_message() {
    use persist::storage::{PRIVATE_IDLE, ReceiveInput};
    use xcore::{Clock, SystemClock, clock::Stepped};

    let place = directory("halted");
    let child = ChildProcess::start("halt", &place);
    let stream: u128 = child
        .heard("chunk ", STARTED)
        .split_whitespace()
        .next()
        .expect("a Stream")
        .parse()
        .expect("a number");
    let message: u128 = child.heard("halting ", STARTED).parse().expect("a Message");
    child.killed();

    // The staging directory and payload commit together. Their sync may
    // have finished before the kill. A surviving copy must still be private.
    let stream = XmipStreamId::new(stream);
    let message = XmipMessageId::new(message);
    let clock = std::sync::Arc::new(Stepped::at(SystemClock.unix_timestamp_nanos()));
    let node = super::test_node_at(&place, std::sync::Arc::<Stepped>::clone(&clock));
    assert!(!node.has_publication(message).expect("decision"));
    assert_matches!(node.read_message(message).expect("read"), None);
    if node.read_chunk(stream, 0).expect("chunk").is_some() {
        node.receive_input(ReceiveInput::Renew(stream, None))
            .expect("only private chunks may survive");
    }
    clock.pass(PRIVATE_IDLE + std::time::Duration::from_secs(1));
    // A standalone store performs maintenance on its next writer operation.
    assert!(!node.has_publication(message).expect("still unpublished"));
    assert_matches!(node.read_chunk(stream, 0).expect("read"), None);
    assert_matches!(node.read_stream(stream).expect("record"), None);
    assert_matches!(node.read_message(message).expect("read"), None);
    drop(node);
}
