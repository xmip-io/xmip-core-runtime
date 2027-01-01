//! How many allocations a Message's Context costs: as a Stream arrives with
//! headers, as the next Message is made with one value more, and as a Message
//! is read back from its record (closed problem 739). A name Xmip writes and a
//! word it fixes are the program's own, and allocate nothing.

use std::hint::black_box;
use std::io::Cursor;
use std::sync::Arc;
use std::time::{Duration, Instant};

use context::Context;
use message::XmipMessage;
use receive::ReceivedStream;
use xcore::ScalarValue;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;
use xmip_core_runtime::outcome::Arrived;

use super::bounded::alone;
use super::receive_cycle::on_runtime;
use super::{directory, test_node};

/// What an HTTP client sends beside an order.
const HEADERS: [(&str, &str); 6] = [
    (codec::header::HOST, "node.example"),
    ("User-Agent", "party-x/1.0"),
    (codec::header::ACCEPT, "*/*"),
    (codec::header::CONTENT_TYPE, codec::mime::XML),
    (codec::header::CONTENT_LENGTH, "8"),
    ("X-Order", "INV-0012345"),
];

/// The most a whole arrival may allocate, from the incoming stream
/// taken to the Xmip Message routed and kept. It took 233 on 2027-01-01; an
/// operating system differs by a few.
const ARRIVAL: usize = 240;

/// How often each is done for its time.
const TIMES: u32 = 20_000;

fn arriving() -> ReceivedStream {
    HEADERS.iter().fold(
        ReceivedStream::new(Cursor::new(b"<Order/>"), "http://127.0.0.1:1/in"),
        |received, (name, value)| {
            received.with_header("http", name, ScalarValue::Text((*value).into()))
        },
    )
}

/// The allocations one `run` makes, and the median time of one.
fn cost<T>(run: impl Fn() -> T) -> (usize, Duration) {
    black_box(run());
    let before = xcore::held::made();
    let made = run();
    let count = xcore::held::made() - before;
    drop(made);
    let mut times: Vec<Duration> = (0..TIMES)
        .map(|_| {
            let begun = Instant::now();
            black_box(run());
            begun.elapsed()
        })
        .collect();
    times.sort_unstable();
    (count, times[times.len() / 2])
}

#[test]
fn a_context_allocates_only_what_arrived() {
    alone(
        "allocated::a_context_allocates_only_what_arrived",
        allocated,
    );
}

fn allocated() {
    let place = directory("allocated");
    let node = test_node(&place);
    let (arrival, message) = on_runtime(&node, CHUNK, |runtime, pickup, gate| {
        let mut fewest = usize::MAX;
        let mut kept = None;
        for _ in 0..50 {
            let received = arriving();
            let before = xcore::held::made();
            let carried = carry(runtime, pickup, gate, received);
            fewest = fewest.min(xcore::held::made() - before);
            kept = Some(carried);
        }
        let Some(Arrived::Routed { message, .. }) = kept.map(|carried| carried.arrived) else {
            panic!("routed");
        };
        (fewest, message)
    });
    let context = message.context();
    let values = context.iter().count();
    let next =
        cost(|| -> Context { context.following([("OrderNumber", ScalarValue::Integer(7))]) });
    let record = message.record();
    let length = message.sections()[0].stream().length();
    let read = cost(|| {
        XmipMessage::from_record(&record, |_| {
            Ok((length, Arc::new(Nothing) as Arc<dyn stream::Content>))
        })
        .expect("read")
    });
    // Six headers, each its name and its value, the circumstance, its address
    // and the time it arrived: what arrived. Then the values, the Sections and the Context,
    // and three for the context the Section's Xmip Stream has, whose names and
    // values are the Message's.
    assert!(arrival <= ARRIVAL, "{arrival} for an arrival");
    assert_eq!(next.0, 1, "the next Message's Context is one allocation");
    assert!(read.0 <= 2 * HEADERS.len() + 13, "{} to read back", read.0);
    eprintln!("ALLOCATED arrival {arrival}, {values} values, next {next:?}, read {read:?}");
}

/// Content nothing reads here.
struct Nothing;

impl stream::Content for Nothing {
    fn reader(&self) -> std::io::Result<Box<dyn std::io::Read + Send + '_>> {
        Ok(Box::new(std::io::empty()))
    }
}
