//! The two kills: a receive killed before its Publication leaves no
//! Message, nor the chunks it wrote, never synced; and every Message
//! acknowledged before a kill is there after it.

use std::assert_matches;

use journey::Journey;
use message::Message;
use xcore::{JourneyId, MessageId, StreamId};

use xmip_core_runtime::ledger::Chunks;

use super::child_process::ChildProcess;
use super::{STARTED, directory, test_node};

/// One completed receive as the child said it: the number its content
/// carries, its Message and its Journeys.
struct Acknowledged {
    number: u64,
    message: MessageId,
    journeys: Vec<JourneyId>,
}

fn acknowledged(said: &str) -> Acknowledged {
    let mut words = said.split_whitespace();
    let mut next = || words.next().expect("a word");
    let number = next().parse().expect("a number");
    let message = MessageId::new(next().parse().expect("a Message"));
    let journeys = next()
        .split(',')
        .map(|id| JourneyId::new(id.parse().expect("a Journey")))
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
        let message = Message::from_record(&record.body, |stream| Chunks::referred(&node, stream))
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
            let journey = Journey::from_record(&record.body).expect("the Journey reads back");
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

    // The child said its chunk was written; never synced, it went with the
    // process, as a write not yet durable does (ADR-0018, amendment
    // 2026-10-20: the write-ahead log is written to its file by a sync).
    let node = test_node(&place);
    assert_matches!(
        node.read_chunk(StreamId::new(stream), 0).expect("read"),
        None,
        "a chunk no Publication made durable is not kept"
    );
    assert_matches!(
        node.read_message(MessageId::new(message)).expect("read"),
        None,
        "no Message was published, so none is kept"
    );
    drop(node);
}
