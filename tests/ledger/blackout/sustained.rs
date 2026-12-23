//! Keep a live Receive and Send path across the loss of a witnessed writer.
//! The caller owns the Storage processes. The producer owns the receipt list.
use super::super::receive_cycle::{node, on_node};
use super::super::sending::{dispatching, journey, onward, order, out, sender, taking, waiting};
use super::{Arc, Instant, STARTED, XmipStorage};
use journey::JourneyState;
use std::sync::mpsc::{TryRecvError, channel};
use xcore::lock::Locked;
use xmip_core_runtime::fixture::FarEnd;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, carry};

const WINDOW: usize = 64;

pub(super) fn verify(storage: Arc<dyn XmipStorage>, failover: impl FnOnce()) {
    let (ready, active) = channel();
    let (resume, restored) = channel();
    std::thread::scope(|scope| {
        let load = scope.spawn(move || {
            let (far, bytes) = FarEnd::answering(taking());
            let records = Arc::new(std::sync::Mutex::new(Vec::new()));
            let target = Arc::clone(&records);
            let far = far.recording(Box::new(move |key, body| {
                target.locked().push((key.to_string(), body.to_vec()));
            }));
            let sending = sender(node(), far, out(|_| {}));
            let mut ids = Vec::new();
            let mut failures = 0;
            let mut longest = std::time::Duration::ZERO;
            on_node(
                &storage,
                (CHUNK, &onward()),
                sending,
                |runtime, pickup, gate| {
                    dispatching(runtime, |_| {
                        let mut last = Instant::now();
                        let mut remaining = None;
                        loop {
                            if remaining.is_none() {
                                match restored.try_recv() {
                                    Ok(()) => remaining = Some(WINDOW),
                                    Err(TryRecvError::Disconnected) => panic!("controller stopped"),
                                    Err(TryRecvError::Empty) => (),
                                }
                            }
                            assert!(last.elapsed() < STARTED * 2, "stalled Receive");
                            let index = u32::try_from(ids.len()).expect("order number");
                            let result = carry(runtime, pickup, gate, order(index));
                            if result.cycle() == ReceiveCycle::Failed {
                                // The test sender still owns this unacknowledged order.
                                // Only the controller knows when both stores can write again.
                                assert!(
                                    ids.len() >= WINDOW && remaining.is_none(),
                                    "Receive failed outside failover: {:?}",
                                    result.arrived
                                );
                                failures += 1;
                                restored
                                    .recv_timeout((STARTED * 2).saturating_sub(last.elapsed()))
                                    .expect("controller must confirm a durable write");
                                // Replay this order, then send a full window of new orders.
                                remaining = Some(WINDOW + 1);
                                continue;
                            }
                            assert_eq!(result.cycle(), ReceiveCycle::Completed);
                            let [item] = result.journeys.as_slice() else {
                                panic!("one Journey")
                            };
                            ids.push(item.journey_id());
                            longest = longest.max(last.elapsed());
                            last = Instant::now();
                            if ids.len() == WINDOW {
                                ready.send(()).expect("controller");
                            }
                            if let Some(left) = &mut remaining {
                                *left -= 1;
                                if *left == 0 {
                                    break;
                                }
                            }
                        }
                        assert!(failures <= 1, "retried before Storage recovery");
                        eprintln!(
                            "{} acknowledged, Receive retries: {failures}, longest gap {longest:?}",
                            ids.len()
                        );
                        let drain = Instant::now();
                        loop {
                            let pending = waiting(runtime);
                            if pending.is_empty() {
                                break;
                            }
                            if drain.elapsed() > STARTED / 3 {
                                eprintln!(
                                    "{} receipts, {} waiting",
                                    bytes.locked().len(),
                                    pending.len()
                                );
                                for id in pending.iter().take(4) {
                                    let item = journey(storage.as_ref(), *id);
                                    eprintln!(
                                        "{id} {:?} {:?}",
                                        item.state,
                                        ids.iter().position(|v| v == id)
                                    );
                                }
                                panic!("Send queue did not drain");
                            }
                            std::thread::sleep(STARTED / 1000);
                        }
                    });
                    assert_eq!(waiting(runtime), [] as [xcore::JourneyId; 0]);
                },
            );
            let mut expected = Vec::new();
            for (index, id) in ids.iter().enumerate() {
                let item = journey(storage.as_ref(), *id);
                assert_eq!(item.state, JourneyState::Completed);
                assert_eq!(item.send_port.as_deref(), Some("Out"));
                expected.push((id.to_string(), format!("order {index}").into_bytes()));
            }
            let mut actual = records.locked();
            actual.sort_unstable();
            expected.sort_unstable();
            assert!(
                expected.windows(2).all(|pair| pair[0].0 != pair[1].0),
                "reused Journey ID"
            );
            let attempts = actual.len();
            let repeats = actual.windows(2).filter(|pair| pair[0] == pair[1]).count();
            let extra = actual
                .iter()
                .filter(|row| expected.binary_search(row).is_err())
                .count();
            let lost = expected
                .iter()
                .filter(|row| actual.binary_search(row).is_err())
                .count();
            eprintln!(
                "{attempts} sends, {repeats} repeat keys, {extra} unexpected, {lost} missing"
            );
            assert_eq!(lost, 0, "missing acknowledged Journeys");
            assert_eq!(extra, 0, "unexpected Journey or payload");
            assert_eq!(repeats, 0, "confirmed Stream sent again");
            assert_eq!(*actual, expected);
            eprintln!("{} receipts reconciled", ids.len());
        });
        active.recv_timeout(STARTED).expect("sustained input");
        failover();
        resume.send(()).expect("producer");
        load.join().expect("traffic");
    });
}
