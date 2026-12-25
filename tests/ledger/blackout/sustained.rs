//! Keep a live Receive and Send path across the loss of a witnessed writer.
//! The caller owns the Storage processes. The producer owns the receipt list.
use super::super::receive_cycle::{node, on_node};
use super::super::sending::{dispatching, journey, onward, order, out, sender, taking, waiting};
use super::{Arc, Instant, STARTED, XmipStorage};
use journey::JourneyState;
use std::collections::VecDeque;
use std::sync::mpsc::{RecvTimeoutError, TryRecvError, channel};
use std::time::Duration;
use xcore::lock::Locked;
use xmip_core_runtime::fixture::FarEnd;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{AttemptedPublication, ReceiveCycle, carry};

const WINDOW: usize = 64;

#[test]
fn a_lost_reply_is_distinct_from_an_absent_publication() {
    use super::super::receive_cycle::on_runtime;
    use super::super::sending::interleaving;
    use xmip_core_runtime::fixture::Operation;

    let (fault, storage) = interleaving();
    on_runtime(&storage, CHUNK, |runtime, pickup, gate| {
        fault.fail(Operation::Publish, 1);
        let absent = carry(runtime, pickup, gate, order(1));
        assert_eq!(absent.cycle(), ReceiveCycle::Failed);
        let attempt = absent.unconfirmed.expect("attempted");
        assert!(!attempt.recovered(storage.as_ref()).expect("absent"));

        fault.disconnect_after_publish();
        let lost = carry(runtime, pickup, gate, order(1));
        assert_eq!(lost.cycle(), ReceiveCycle::Failed);
        let attempt = lost.unconfirmed.expect("attempted");
        assert!(attempt.recovered(storage.as_ref()).expect("committed"));
        assert_eq!(attempt.journeys.len(), 1);
        assert_eq!(waiting(runtime), attempt.journeys);
        assert_eq!(fault.asked_times(Operation::Publish), 2);
    });
}

pub(super) fn verify(storage: Arc<dyn XmipStorage>, outage: Duration, failover: impl FnOnce()) {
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
            let mut accepted = Vec::new();
            let mut pending = VecDeque::<(usize, Option<AttemptedPublication>)>::new();
            let mut offered = 0;
            let limit = STARTED * 2 + outage;
            let cadence = outage / u32::try_from(WINDOW * 4).expect("sample count");
            let mut failures = 0;
            let mut recovered = 0;
            let mut longest = Duration::ZERO;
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
                                    Ok(()) => remaining = Some(WINDOW + pending.len()),
                                    Err(TryRecvError::Disconnected) => panic!("controller stopped"),
                                    Err(TryRecvError::Empty) => (),
                                }
                            }
                            assert!(last.elapsed() < limit, "stalled Receive");
                            // Keep new input distinct. Only retry retained orders after
                            // the controller has proved a two-copy write.
                            let retry = remaining.is_some().then(|| pending.pop_front()).flatten();
                            let number = match retry {
                                Some((number, Some(attempt)))
                                    if attempt
                                        .recovered(storage.as_ref())
                                        .expect("settle the original Publication before retry") =>
                                {
                                    let [id] = attempt.journeys.as_slice() else {
                                        panic!("one recovered Journey")
                                    };
                                    eprintln!("order {number} recovered as {id} after lost reply");
                                    accepted.push((number, *id));
                                    recovered += 1;
                                    *remaining.as_mut().expect("after recovery") -= 1;
                                    continue;
                                }
                                Some((number, _)) => number,
                                None => {
                                    offered += 1;
                                    offered - 1
                                }
                            };
                            let index = u32::try_from(number).expect("order number");
                            let result = carry(runtime, pickup, gate, order(index));
                            if result.cycle() == ReceiveCycle::Failed {
                                assert!(
                                    accepted.len() >= WINDOW && remaining.is_none(),
                                    "Receive failed outside failover: {:?}",
                                    result.arrived
                                );
                                pending.push_back((number, result.unconfirmed));
                                failures += 1;
                                let left = limit.saturating_sub(last.elapsed());
                                let wait = if outage.is_zero() {
                                    left
                                } else {
                                    cadence.min(left)
                                };
                                match restored.recv_timeout(wait) {
                                    Ok(()) => remaining = Some(WINDOW + pending.len()),
                                    Err(RecvTimeoutError::Timeout) if !outage.is_zero() => (),
                                    _ => panic!("controller did not confirm recovery"),
                                }
                                continue;
                            }
                            assert_eq!(result.cycle(), ReceiveCycle::Completed);
                            let [item] = result.journeys.as_slice() else {
                                panic!("one Journey")
                            };
                            accepted.push((number, item.journey_id()));
                            longest = longest.max(last.elapsed());
                            last = Instant::now();
                            if accepted.len() == WINDOW {
                                ready.send(()).expect("controller");
                            }
                            if let Some(left) = &mut remaining {
                                *left -= 1;
                                if *left == 0 {
                                    break;
                                }
                            }
                        }
                        assert!(pending.is_empty());
                        assert_eq!(accepted.len(), offered);
                        if outage.is_zero() {
                            assert!(failures <= 1, "retried before Storage recovery");
                        } else if outage > STARTED {
                            assert!(failures > 1, "no sustained input during outage");
                        }
                        eprintln!(
                            "{} acknowledged, {recovered} recovered after lost reply, \
                             {} Receive retries, longest gap {longest:?}",
                            accepted.len() - recovered,
                            failures - recovered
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
                                        accepted.iter().find(|(_, v)| v == id)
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
            accepted.sort_unstable_by_key(|(number, _)| *number);
            for (index, (number, id)) in accepted.iter().enumerate() {
                assert_eq!(*number, index, "missing or repeated source order");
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
            eprintln!("{} receipts reconciled", accepted.len());
        });
        active.recv_timeout(STARTED).expect("sustained input");
        failover();
        resume.send(()).expect("producer");
        load.join().expect("traffic");
    });
}
