//! Keep a live Receive and Send path across the loss of a witnessed writer.
//! The caller owns the Storage processes. The producer drops files, and the
//! Receive Location that serves them settles every claim by itself, as a
//! node's does: nothing here asks the Ledger what became of a file.
use super::super::drained::location;
use super::super::file_claims::{dropped_in, names};
use super::super::receive_cycle::{node, on_node};
use super::super::sending::{dispatching, journey, onward, out, sender, taking, until, waiting};
use super::super::stopped::Stop;
use super::{Arc, Instant, STARTED, XmipStorage, directory};
use journey::XmipJourneyState;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::time::Duration;
use xcore::lock::Locked;
use xmip_core_runtime::fixture::FarEnd;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::ReceiveCycle;
use xmip_core_runtime::stopping::Stopping;

/// Orders delivered before the writer is lost, and again after it is back.
const WINDOW: usize = 64;

/// How many files the producer keeps ahead of what was delivered, so files
/// lie in the drop directory whenever the writer goes.
const AHEAD: usize = 8;

/// Each delivery: the Journey its far end was given it under, and its body.
type Records = Mutex<Vec<(String, Vec<u8>)>>;

/// The producer, and the controller it tells once traffic is steady and
/// hears once two copies are written again.
struct Producer<'a> {
    place: &'a Path,
    records: &'a Arc<Records>,
    ready: Sender<()>,
    restored: Receiver<()>,
    limit: Duration,
}

impl Producer<'_> {
    /// Drop files until [`WINDOW`] more than were dropped at the recovery are
    /// delivered: how many, and the longest wait between two deliveries.
    fn run(self) -> (usize, Duration) {
        let (mut offered, mut target) = (0, None);
        let (mut last, mut seen, mut longest) = (Instant::now(), 0, Duration::ZERO);
        let written = self.place.join("written");
        loop {
            let delivered = self.records.locked().len();
            if delivered > seen {
                if (seen + 1..=delivered).contains(&WINDOW) {
                    self.ready.send(()).expect("controller");
                }
                longest = longest.max(last.elapsed());
                (last, seen) = (Instant::now(), delivered);
            }
            assert!(
                last.elapsed() < self.limit,
                "stalled at {seen} of {offered}"
            );
            if target.is_some_and(|target| delivered >= target) {
                return (offered, longest);
            }
            if offered < delivered + AHEAD && target.is_none_or(|target| offered < target) {
                std::fs::write(&written, format!("order {offered}")).expect("written");
                let name = self.place.join("in").join(format!("{offered:06}.txt"));
                std::fs::rename(&written, name).expect("dropped");
                offered += 1;
                continue;
            }
            match self.restored.recv_timeout(Duration::from_millis(1)) {
                Ok(()) => target = Some(offered + WINDOW),
                Err(RecvTimeoutError::Timeout) => (),
                // The controller spoke its one word and went.
                Err(RecvTimeoutError::Disconnected) => {
                    assert!(target.is_some(), "controller stopped");
                    std::thread::yield_now();
                }
            }
        }
    }
}

pub(super) fn verify(storage: &Arc<dyn XmipStorage>, outage: Duration, failover: impl FnOnce()) {
    let place = directory("sustained");
    let drop_directory = place.join("in");
    std::fs::create_dir(&drop_directory).expect("drop directory");
    let (ready, active) = channel();
    let (resume, restored) = channel();
    let records = Arc::new(Records::default());
    std::thread::scope(|scope| {
        let producer = Producer {
            place: &place,
            records: &records,
            ready,
            restored,
            limit: STARTED * 2 + outage,
        };
        let load = scope.spawn(|| served(storage, &drop_directory, producer));
        active.recv_timeout(STARTED).expect("sustained input");
        failover();
        resume.send(()).expect("producer");
        let (offered, failures) = load.join().expect("traffic");
        if outage > STARTED {
            assert!(failures > 1, "no sustained input during outage");
        }
        reconciled(storage.as_ref(), &records.locked(), offered);
    });
}

/// The Receive Location over `place` and the send step running while
/// `producer` does: how many files it dropped, and how many receives failed.
fn served(storage: &Arc<dyn XmipStorage>, place: &Path, producer: Producer<'_>) -> (usize, usize) {
    let (far, _) = FarEnd::answering(taking());
    let records = Arc::clone(producer.records);
    let far = far.recording(Box::new(move |key, body| {
        records.locked().push((key.to_string(), body.to_vec()));
    }));
    let sending = sender(node(), far, out(|_| {}));
    let (failures, stopping) = (AtomicUsize::new(0), Stopping::default());
    on_node(
        storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            let transport = Box::new(dropped_in(place, storage, 1));
            let location = location("file:///in", transport, gate);
            dispatching(runtime, |_| {
                std::thread::scope(|scope| {
                    let serving = scope.spawn(|| {
                        std::thread::scope(|pool| {
                            location.serve(pool, runtime, pickup, &stopping, |carried| {
                                if carried.cycle() == ReceiveCycle::Failed {
                                    failures.fetch_add(1, Ordering::Relaxed);
                                }
                            })
                        })
                    });
                    let stop = Stop::of(&stopping);
                    let (offered, longest) = producer.run();
                    until(|| waiting(runtime).is_empty(), "the Send queue drained");
                    until(|| names(place).is_empty(), "every claim settled");
                    drop(stop);
                    serving.join().expect("served").expect("never stopped");
                    let failures = failures.load(Ordering::Relaxed);
                    eprintln!(
                        "{offered} files, {failures} failed receives, longest gap {longest:?}"
                    );
                    (offered, failures)
                })
            })
            .0
        },
    )
}

/// Every file delivered once, under one Journey, which completed.
fn reconciled(storage: &dyn XmipStorage, records: &[(String, Vec<u8>)], offered: usize) {
    let mut delivered = BTreeMap::<&[u8], Vec<&str>>::new();
    for (key, body) in records {
        delivered.entry(body).or_default().push(key);
        let item = journey(storage, key.parse().expect("a Journey ID"));
        assert_eq!(item.state(), XmipJourneyState::Completed);
        assert_eq!(item.send_port.as_deref(), Some("Out"));
    }
    for index in 0..offered {
        let body = format!("order {index}").into_bytes();
        let keys = delivered.remove(body.as_slice()).unwrap_or_default();
        assert_eq!(keys.len(), 1, "order {index} delivered under {keys:?}");
    }
    assert!(delivered.is_empty(), "unexpected payloads: {delivered:?}");
}
