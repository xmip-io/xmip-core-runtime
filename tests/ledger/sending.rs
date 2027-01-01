//! A test node that sends: its Send Port `Out` to a far end in the test,
//! its policy and `[tuning]`, its send step dispatched while a test runs,
//! and what each pass of a send ended as — what `send.rs` and
//! `send_killed.rs` run their nodes with.

use std::io::Cursor;
use std::mem::DropGuard;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use configure::{DesignedSendPort, OnFailure, SendPortGroup};
use journey::{XmipJourneyEntry, XmipJourneyStanding, XmipJourneyState};
use persist::EncryptedStore;
use persist::fixture::Memory;
use persist::storage::{Embedded, HandOn, XmipStorage};
use receive::ReceivedStream;
use route::Subscriber;
use secret::{Held, KekName};
use transport::TransportError;
use xcore::lock::Locked;
use xcore::wake::Watched;
use xcore::{Clock, ExecutionId, XmipJourneyId};
use xmip_core_runtime::fixture::{Answer, Failing, FarEnd};
use xmip_core_runtime::message_path::Runtime;
use xmip_core_runtime::send_step::{Departure, Ended, dispatch};
use xmip_core_runtime::sending::{SendGuards, Sends};
use xmip_core_runtime::sequence::{Point, PointKind};
use xmip_core_runtime::tuning::Tuning;
use xmip_core_runtime::work_step::{KeyWord, ResolvedSet};

use super::receive_cycle::{Sender, subscription};

/// How long a test waits for what it expects before it fails.
pub(crate) const PATIENCE: Duration = Duration::from_secs(10);

/// A test Storage node in memory.
pub(crate) fn memory() -> Arc<dyn XmipStorage> {
    memory_node()
}

/// The Storage node [`memory_node`] opens.
pub(crate) type MemoryNode = Embedded<Memory, Memory>;

/// [`memory`] as the Storage node it is, for a test that asks it who waits
/// on a queue (`Embedded::waiting_on`).
pub(crate) fn memory_node() -> Arc<MemoryNode> {
    let keys = Held::new(secret::fixture::Memory::default());
    let kek = KekName::new("storage").expect("a name");
    Arc::new(
        Embedded::open(
            Memory::default(),
            Memory::default(),
            Memory::default(),
            &keys,
            &kek,
        )
        .expect("opened"),
    )
}

/// A clock a test moves by hand: the Storage node's, so a claim lapses
/// when the test says.
#[derive(Default)]
pub(crate) struct Pinned(Mutex<i128>);

impl Pinned {
    pub(crate) fn pass(&self, by: Duration) {
        let nanos = i128::try_from(by.as_nanos()).expect("a span");
        *self.0.locked() += nanos;
    }
}

impl Clock for Pinned {
    fn unix_timestamp_nanos(&self) -> i128 {
        *self.0.locked()
    }
}

/// A test Storage node in memory telling time by `clock`.
pub(crate) fn telling(clock: &Arc<Pinned>) -> Arc<dyn XmipStorage> {
    let keys = Held::new(secret::fixture::Memory::default());
    let kek = KekName::new("storage").expect("a name");
    let open = || EncryptedStore::open(Memory::default(), &keys, &kek).expect("opened");
    let clock = Arc::clone(clock) as Arc<dyn Clock>;
    Arc::new(Embedded::over(open(), open(), open(), clock).expect("a Storage node"))
}

/// A test Storage node in memory, and Xmip Storage over it that fails, or
/// lets another writer in, on demand.
pub(crate) fn interleaving() -> (Arc<Failing>, Arc<dyn XmipStorage>) {
    let failing = Failing::over(memory());
    let storage: Arc<dyn XmipStorage> = Arc::<Failing>::clone(&failing);
    (failing, storage)
}

/// Another node's send of the Message of the Journey `id`, written to `storage` through
/// its own claim: Completed, and out of `queue`.
pub(crate) fn sent_elsewhere(storage: &dyn XmipStorage, queue: u128, id: XmipJourneyId) {
    let other = configure::fixture::test_cluster().node_scope(1);
    let claim = storage
        .claim(id, &other, id.value() ^ 0x5eed, PATIENCE)
        .expect("asked")
        .expect("free");
    let before = journey(storage, id);
    let mut step = before.step(ExecutionId::new(1), "send", 1);
    step.outcome = format!("sent by {other}");
    step.state = XmipJourneyState::Completed;
    let hand_on = HandOn {
        claim,
        result: xmip_core_runtime::fixture::entered(&before, step).1,
        messages: Vec::new(),
        next: Vec::new(),
        leaves: vec![queue],
        queued: Vec::new(),
        requeued: Vec::new(),
        failed: None,
        cleared: Vec::new(),
        waits: None,
        kept_for_nanos: None,
        audit: None,
        hop: None,
    };
    assert!(storage.hand_on(hand_on).expect("asked").0, "written");
}

/// The Stream `order <number>`.
pub(crate) fn order(number: u32) -> ReceivedStream {
    ReceivedStream::new(
        Cursor::new(format!("order {number}").into_bytes()),
        "tcp://127.0.0.1:1",
    )
}

/// The Send Port `Out`, its policy what `shaped` makes of none.
pub(crate) fn out(shaped: impl FnOnce(&mut DesignedSendPort)) -> DesignedSendPort {
    port("Out", shaped)
}

/// The Send Port `name`, its policy what `shaped` makes of none.
pub(crate) fn port(name: &str, shaped: impl FnOnce(&mut DesignedSendPort)) -> DesignedSendPort {
    let mut port = DesignedSendPort {
        name: name.to_string(),
        contact: None,
        send_locations: Vec::new(),
        retry: None,
        failover: None,
        correlation: None,
        prepare: Vec::new(),
        transform: None,
        promote: None,
        demote: None,
        debatch: None,
        requires: Vec::new(),
        allow_large_message: false,
        party: None,
        encoding: None,
    };
    shaped(&mut port);
    port
}

/// A Send Port's policy that lets its Messages through one at a time, all
/// of them one sequence, a failure doing what `on_failure` says: the set it
/// names is `InOrder` and the failure its words.
pub(crate) fn in_order(on_failure: OnFailure) -> impl FnOnce(&mut DesignedSendPort) {
    move |port| {
        port.correlation = Some(match on_failure {
            OnFailure::Block => IN_ORDER.to_string(),
            OnFailure::Skip => format!("{IN_ORDER}Skipping"),
        });
    }
}

/// The set `in_order` names, keyed by the Send Port alone.
const IN_ORDER: &str = "InOrder";

/// The sequences of `ports` that name a set: each Port's own, one for all
/// its Messages.
pub(crate) fn points(ports: &[DesignedSendPort]) -> Vec<Point> {
    ports
        .iter()
        .filter_map(|port| {
            let set = port.correlation.clone()?;
            Some(Point {
                kind: PointKind::SendPort,
                name: port.name.clone(),
                on_failure: if set.ends_with("Skipping") {
                    OnFailure::Skip
                } else {
                    OnFailure::Block
                },
                set: ResolvedSet {
                    name: set,
                    keys: vec![KeyWord::SendPort],
                },
            })
        })
        .collect()
}

/// The `[tuning]` the tests' nodes send by: a lease and a scan short
/// enough for a test to see a claim lapse and be taken up.
pub(crate) fn quick() -> Tuning {
    Tuning {
        send_lease: Duration::from_millis(300),
        send_scan: Duration::from_millis(20),
        ..Tuning::default()
    }
}

/// The retry guard the tests' program links, as `xmip-service` links it
/// (`Linked::retry`).
pub(crate) fn retry_guard(tries: u32, backoff: Duration) -> Box<dyn resilience::Guard> {
    Box::new(retry::Retry::new(tries, backoff))
}

/// Each of `ports`' guards, as a node builds them as it starts: a Send
/// Port's `retry` the retry guard.
pub(crate) fn guards(ports: &[DesignedSendPort]) -> SendGuards {
    xmip_core_runtime::sending::guards(ports, Some(retry_guard)).expect("the retry guard linked")
}

/// The node at `node` sending `Out` to `far` by `port`.
pub(crate) fn sender(node: String, far: FarEnd, port: DesignedSendPort) -> Sender {
    senders(node, vec![(far, port)], Vec::new())
}

/// The node at `node` sending each Send Port to its far end, by its
/// policy, with the Send Port Groups `groups`.
pub(crate) fn senders(
    node: String,
    ports: Vec<(FarEnd, DesignedSendPort)>,
    groups: Vec<SendPortGroup>,
) -> Sender {
    let (locations, ports): (Vec<_>, Vec<DesignedSendPort>) = ports
        .into_iter()
        .map(|(far, port)| (far.at(&port.name), port))
        .unzip();
    Sender {
        sends: Sends {
            locations,
            points: points(&ports),
            guards: guards(&ports),
            ports,
            groups,
            steps: Vec::new(),
            encodings: std::collections::BTreeMap::new(),
        },
        tuning: quick(),
        node,
        audit: None,
    }
}

/// How each pass of a send ended, by Journey, in the order they ended.
#[derive(Default)]
pub(crate) struct Told(Mutex<Vec<(XmipJourneyId, &'static str)>>);

impl Told {
    fn tell(&self, departure: &Departure, ended: &Ended) {
        let said = match ended {
            Ended::Completed(_) => "completed",
            Ended::Waiting { .. } => "waiting",
            Ended::Failed { .. } => "failed",
            Ended::Lost(_) => "lost",
            Ended::Unwritten(_) => "unwritten",
            Ended::Untried => "untried",
            Ended::Behind => "behind",
        };
        let id = departure.work.journey.journey_id();
        self.0.locked().push((id, said));
    }

    fn has(&self, id: XmipJourneyId, said: &'static str) -> bool {
        self.0.locked().contains(&(id, said))
    }

    /// Wait, bounded, until `id`'s send ended as `said`.
    pub(crate) fn wait_for(&self, id: XmipJourneyId, said: &'static str) {
        until(|| self.has(id, said), &format!("{id} {said}"));
    }
}

/// A gate a test opens once: whatever waits on it goes on.
#[derive(Default)]
pub(crate) struct Gate(Watched<bool>);

impl Gate {
    pub(crate) fn wait(&self) {
        drop(self.0.lock().wait_while(|open| !*open));
    }

    pub(crate) fn open(&self) {
        *self.0.lock() = true;
        self.0.notify_all();
    }
}

/// Whether another node could take a claim on `id` now — given back at
/// once where it could.
pub(crate) fn free(storage: &dyn XmipStorage, id: XmipJourneyId) -> bool {
    let other = configure::fixture::test_cluster().node_scope(1);
    let taken = storage
        .claim(id, &other, id.value() ^ 0xf1ee, Duration::from_secs(30))
        .expect("asked");
    taken.is_some_and(|claim| storage.release(&claim).expect("asked"))
}

/// Wait, bounded and never a sleep, until `holds`.
pub(crate) fn until(holds: impl Fn() -> bool, what: &str) {
    let deadline = Instant::now() + PATIENCE;
    while !holds() {
        assert!(Instant::now() < deadline, "never: {what}");
        std::thread::yield_now();
    }
}

/// The send step of `runtime` dispatching while `run` runs, closed after —
/// also where `run` fails, so a failing test fails rather than waits: what
/// `run` returns, and how long the close took.
pub(crate) fn dispatching<T>(runtime: &Runtime<'_>, run: impl FnOnce(&Told) -> T) -> (T, Duration) {
    let told = Told::default();
    let tell = |departure: &Departure, ended: &Ended| told.tell(departure, ended);
    let tell = &tell;
    std::thread::scope(|scope| {
        let dispatched = scope.spawn(move || dispatch(scope, runtime, tell));
        // The send step closed however the test got past here.
        let closed = DropGuard::new(runtime, |runtime: &Runtime<'_>| runtime.send.close());
        let returned = run(&told);
        let closing = Instant::now();
        drop(closed);
        dispatched.join().expect("dispatched");
        (returned, closing.elapsed())
    })
}

/// Where the Journey `id` stands, as the Ledger keeps it.
pub(crate) fn journey(storage: &dyn XmipStorage, id: XmipJourneyId) -> XmipJourneyStanding {
    xmip_core_runtime::fixture::standing(storage, id)
}

/// Every entry of the Journey `id`, as the Ledger keeps them, in order.
pub(crate) fn entries(storage: &dyn XmipStorage, id: XmipJourneyId) -> Vec<XmipJourneyEntry> {
    let entry = |number| storage.read_journey_entry(id, number).expect("read");
    (1..)
        .map_while(entry)
        .map(|entry| XmipJourneyEntry::from_record(&entry.body).expect("an entry"))
        .collect()
}

/// The Messages waiting in `Out`'s queue, oldest first.
pub(crate) fn waiting(runtime: &Runtime<'_>) -> Vec<XmipJourneyId> {
    waiting_in(runtime, "Out")
}

/// The Messages waiting in the queue of the Send Port `port`, oldest first.
pub(crate) fn waiting_in(runtime: &Runtime<'_>, port: &str) -> Vec<XmipJourneyId> {
    let queue = runtime.send.queue(&Subscriber::SendPort(port.to_string()));
    let read = runtime.storage.read_held(queue, 0, 64).expect("read");
    read.held.iter().map(|held| held.hold.journey).collect()
}

/// What the far end took, as text.
pub(crate) fn took(taken: &Mutex<Vec<Vec<u8>>>) -> Vec<String> {
    taken
        .locked()
        .iter()
        .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        .collect()
}

pub(crate) fn refusing(why: &'static str, retryable: bool) -> Answer {
    Box::new(move |_| {
        Err(TransportError {
            message: why.to_string(),
            retryable,
        })
    })
}

pub(crate) fn taking() -> Answer {
    Box::new(|_| Ok(()))
}

pub(crate) fn onward() -> [route::Subscription; 1] {
    [subscription(
        "onward",
        "stream.transport.mechanism == \"circumstance\"",
    )]
}
