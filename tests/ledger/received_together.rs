//! A batch its far end sends again whole is published whole or not at all
//! (`message_path::carry_together`; open problem 701).

use std::io::{Cursor, Read};

use receive::ReceivedStream;
use xmip_core_runtime::budget::Ceiling;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{Carried, ReceiveCycle, carry_together};
use xmip_core_runtime::receiving::ReceiveGate;

use super::receive_cycle::on_runtime;
use super::sending::{memory, waiting};

/// A Stream whose connection breaks before it is read.
struct Broken;

impl Read for Broken {
    fn read(&mut self, _into: &mut [u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("the connection broke"))
    }
}

fn whole(text: &str) -> ReceivedStream {
    let body = Cursor::new(text.as_bytes().to_vec());
    ReceivedStream::new(body, "https://topic.example#1")
}

fn cycles(carried: &[Carried]) -> Vec<ReceiveCycle> {
    carried.iter().map(Carried::cycle).collect()
}

#[test]
fn a_batch_with_one_that_fails_publishes_none_and_each_once_when_it_returns() {
    on_runtime(&memory(), CHUNK, |runtime, pickup, gate| {
        let first = vec![
            whole("one"),
            ReceivedStream::new(Broken, "https://topic.example#2"),
            whole("three"),
        ];
        let carried = carry_together(runtime, pickup, gate, first);
        assert_eq!(cycles(&carried), [ReceiveCycle::Failed; 3]);
        assert!(carried.iter().all(|one| one.journeys.is_empty()));
        assert!(waiting(runtime).is_empty(), "nothing of it was published");

        let again = vec![whole("one"), whole("two"), whole("three")];
        let carried = carry_together(runtime, pickup, gate, again);
        assert_eq!(cycles(&carried), [ReceiveCycle::Completed; 3]);
        let opened: Vec<_> = carried
            .iter()
            .flat_map(|one| one.journeys.iter().map(journey::XmipJourney::journey_id))
            .collect();
        assert_eq!(opened.len(), 3, "a Journey each");
        assert_eq!(waiting(runtime), opened, "each once, in their order");
    });
}

#[test]
fn one_refused_is_refused_alone_and_the_others_are_published() {
    on_runtime(&memory(), CHUNK, |runtime, pickup, gate| {
        let gate = ReceiveGate {
            ceiling: Ceiling::of(8),
            ..gate.clone()
        };
        let batch = vec![whole("one"), whole("far above its ceiling"), whole("three")];
        let carried = carry_together(runtime, pickup, &gate, batch);
        assert_eq!(
            cycles(&carried),
            [
                ReceiveCycle::Completed,
                ReceiveCycle::Refused,
                ReceiveCycle::Completed
            ]
        );
        assert_eq!(waiting(runtime).len(), 2);
        let refused = vec![whole("this one is above it too")];
        let carried = carry_together(runtime, pickup, &gate, refused);
        assert_eq!(cycles(&carried), [ReceiveCycle::Refused]);
    });
}
