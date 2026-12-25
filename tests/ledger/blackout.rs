//! Each Storage node has its own process, disks, platform key store and TLS
//! identity. Exercise process loss and network faults without orderly handover.
mod disturbance;
pub(super) mod mixed;
pub(super) mod physical;
mod source;
pub(super) use source::{partial, record};
mod reconcile;
mod sustained;
mod witnessed;

use persist::Engine;
use persist::storage::standby::Timings;
use persist::storage::{
    StorageClient, StorageNode, StorageServer, UNWAITED, WRITER_KEPT, XmipStorage,
};
use rocksdb::RocksDb;
use secret::KekName;
use sqlite::Sqlite;
use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use xmip_core_runtime::fixture::Authority;

use super::child_process::ChildProcess;
use super::direct_recovery::{self, Route};
use super::{STARTED, directory, keys, say};

fn line() -> String {
    let mut line = String::new();
    assert_ne!(std::io::stdin().read_line(&mut line).expect("test pipe"), 0);
    line.trim_end().to_owned()
}

fn identity() -> tls::Identity {
    let pem = || line().replace('|', "\n");
    tls::Identity::from_pem(pem().as_bytes(), pem().as_bytes(), pem().as_bytes())
        .expect("test identity")
}

fn addresses() -> Vec<String> {
    line().split_whitespace().map(str::to_owned).collect()
}

fn client(listed: &[String], identity: &tls::Identity) -> Arc<dyn XmipStorage> {
    Arc::new(
        StorageClient::new(
            listed,
            identity,
            Duration::from_secs(5),
            Duration::from_millis(100),
        )
        .expect("client"),
    )
}

pub(super) fn worker(route: Route) {
    let storage = client(&addresses(), &identity());
    super::child_process::ending_with_its_test();
    direct_recovery::publish(&storage, route, route != Route::Single);
}

fn timings() -> Timings {
    Timings {
        beat: Duration::from_millis(20),
        silence: Duration::from_secs(2),
        timeout: Duration::from_secs(2),
        pass_over: Duration::from_millis(100),
        kept: 1 << 20,
        unwaited: UNWAITED,
        writer_kept: WRITER_KEPT,
    }
}

pub(super) fn storage(place: &Path, limit: Option<usize>, elapsed: i64) {
    let listener = TcpListener::bind(line()).expect("loopback");
    let bound = listener.local_addr().expect("address");
    say(&format!("bound {bound}"));
    let mut listed = addresses();
    let witness = (listed.len() == 3).then(|| listed.remove(2));
    let identity = identity();
    std::fs::create_dir_all(place).expect("node directory");
    let engines: [Arc<dyn Engine>; 3] = [
        Arc::new(RocksDb::open(&place.join("runtime")).expect("runtime")),
        Arc::new(Sqlite::open(&place.join("administration")).expect("administration")),
        Arc::new(Sqlite::open(&place.join("audit")).expect("audit")),
    ];
    let home = Arc::from(keys(&place.join("key")));
    let clock = Arc::new(disturbance::Offset::default());
    clock.set(elapsed);
    let node = StorageNode::with_clock(
        engines,
        (home, KekName::new("storage").expect("name")),
        &listed,
        &identity,
        timings(),
        Arc::<disturbance::Offset>::clone(&clock),
    )
    .expect("storage");
    if let Some(limit) = limit {
        node.configure_receipts(persist::storage::ReceiptPolicy {
            limit,
            window: None,
        });
    }
    if let Some(address) = witness {
        node.require_witness(&address, 17, &identity)
            .expect("witness");
    }
    let allowed = ["storage".into(), "node".into()];
    let _server = StorageServer::several(&node, listener, &identity, &allowed).expect("server");
    node.start(Duration::from_secs(5)).expect("started");
    for request in std::io::stdin().lines() {
        let command = request.expect("pipe");
        if let Some(seconds) = command.strip_prefix("offset ") {
            clock.set(seconds.parse().expect("signed clock offset"));
            say(&command);
            continue;
        }
        if command == "handover" {
            node.stop();
            say("stopped orderly");
            continue;
        }
        if command == "snapshot" {
            let peers = node.followers();
            assert_eq!(peers.len(), 1);
            say(&format!("entries {}", peers[0].entries));
            continue;
        }
        assert_eq!(command, "status");
        say(&witnessed::status(&node));
    }
}

fn configure(child: &mut ChildProcess, listed: &[String], authority: &Authority, name: &str) {
    child.send(&listed.join(" "));
    let (cert, key, ca) = authority.pem(name);
    for pem in [cert, key, ca] {
        child.send(&pem.replace('\n', "|"));
    }
}

struct Pair<'a> {
    root: &'a Path,
    authority: Authority,
    listed: [String; 2],
    stores: [ChildProcess; 2],
}

impl<'a> Pair<'a> {
    fn open(root: &'a Path) -> Self {
        Self::from_disks(root, [0, 1])
    }

    fn from_disks(root: &'a Path, disks: [usize; 2]) -> Self {
        Self::configured(root, disks, Authority::new(), None)
    }

    fn configured(
        root: &'a Path,
        disks: [usize; 2],
        authority: Authority,
        witness: Option<String>,
    ) -> Self {
        Self::start_stores(root, disks, authority, witness, "blackout-store")
    }

    fn start_stores(
        root: &'a Path,
        disks: [usize; 2],
        authority: Authority,
        witness: Option<String>,
        task: &str,
    ) -> Self {
        let mut stores = disks.map(|i| ChildProcess::start(task, &root.join(i.to_string())));
        let listed = stores.each_mut().map(|child| {
            child.send("127.0.0.1:0");
            child.heard("bound ", STARTED)
        });
        let mut endpoints = listed.to_vec();
        endpoints.extend(witness);
        for child in &mut stores {
            configure(child, &endpoints, &authority, "storage");
        }
        Self {
            root,
            authority,
            listed,
            stores,
        }
    }

    fn settled(&mut self) -> usize {
        let deadline = Instant::now() + STARTED;
        loop {
            let (primary, synced) = self.observe();
            if let Some(index) = primary
                && synced
            {
                return index;
            }
            assert!(Instant::now() < deadline, "no common confirmed position");
            std::thread::sleep(timings().beat);
        }
    }

    fn restart(&mut self, index: usize) {
        let mut next = ChildProcess::start("blackout-store", &self.root.join(index.to_string()));
        std::mem::swap(&mut self.stores[index], &mut next);
        next.killed();
        let child = &mut self.stores[index];
        child.send(&self.listed[index]);
        assert_eq!(child.heard("bound ", STARTED), self.listed[index]);
        configure(child, &self.listed, &self.authority, "storage");
    }

    fn spawn(&self, task: &str) -> ChildProcess {
        let mut worker = ChildProcess::start(task, self.root);
        configure(&mut worker, &self.listed, &self.authority, "node");
        worker
    }

    fn connect(&self) -> Arc<dyn XmipStorage> {
        client(&self.listed, &self.authority.identity("node"))
    }

    fn blackout(self) {
        for child in self.stores {
            child.killed();
        }
    }
}

#[test]
fn pending_group_survives_storage_restarts_and_a_complete_process_blackout() {
    let place = directory("blackout");
    let mut pair = Pair::open(&place);
    pair.settled();
    let worker = pair.spawn("blackout-worker");
    let expected = direct_recovery::interrupted_at(worker, Route::Sequenced, true);
    let primary = pair.settled();
    pair.restart(1 - primary);
    let current = pair.settled();
    assert_eq!(primary, current);
    pair.restart(primary);
    pair.settled();
    pair.blackout();
    let mut recovered = Pair::open(&place);
    recovered.settled();
    direct_recovery::finish(|| recovered.connect(), Route::Sequenced, true, expected);
    recovered.settled();
    recovered.blackout();
}

// Keep the actual Work Process and the direct route in separate worker
// processes. The direct subscription never goes through Batches.
pub(super) fn waiting() {
    let storage = client(&addresses(), &identity());
    super::child_process::ending_with_its_test();
    super::work_process::work_until_killed(&storage);
}

pub(super) fn debatch() {
    let storage = client(&addresses(), &identity());
    super::child_process::ending_with_its_test();
    super::work_debatch::turned_with(&storage, "one|two|three", true, Some(true));
    say("published");
    super::child_process::held_until_killed()
}

fn children(storage: &Arc<dyn XmipStorage>) -> Vec<xcore::JourneyId> {
    let cluster = configure::fixture::test_cluster().scope();
    let port = route::Subscriber::SendPort("Lines".into());
    let queue = xmip_core_runtime::sending::queue(&cluster, &port);
    storage
        .read_held(queue, 0, 100)
        .expect("read pending children")
        .held
        .into_iter()
        .map(|entry| entry.hold.journey)
        .collect()
}

#[test]
fn persisted_debatch_keeps_each_pending_journey_in_order_across_a_blackout() {
    use super::work_design::published_to;
    let place = directory("blackout-debatch");
    let mut pair = Pair::open(&place);
    pair.settled();
    let worker = pair.spawn("blackout-debatch");
    worker.heard("published", STARTED);
    let before = children(&pair.connect());
    assert_eq!(before.len(), 3);
    pair.settled();
    pair.blackout();
    worker.killed();

    let mut recovered = Pair::open(&place);
    recovered.settled();
    let storage = recovered.connect();
    assert_eq!(children(&storage), before);
    assert_eq!(
        published_to(&storage, "Lines"),
        vec![vec!["one"], vec!["two"], vec!["three"]]
    );
    drop(storage);
    recovered.blackout();
}

fn waiting_instance(storage: &Arc<dyn XmipStorage>) -> observe::WorkProcessInstance {
    super::work_design::working(storage, |runtime, _, _| {
        let list = runtime
            .work
            .instances("Batches", 1)
            .expect("instances")
            .instances;
        let [one] = list.as_slice() else {
            panic!("one Batch")
        };
        one.clone()
    })
}

#[test]
fn a_waiting_instance_and_a_direct_stream_survive_the_same_blackout() {
    use super::sending::until;
    use super::work_design::{carried, published, working};
    use super::work_turning::turning;
    let place = directory("blackout-waiting");
    let mut pair = Pair::open(&place);
    pair.settled();
    let work = pair.spawn("blackout-work");
    work.heard("waiting", STARTED);
    let before = waiting_instance(&pair.connect());
    assert_eq!(before.state, "waiting");
    // All remaining input is acknowledged before the outage. No arrival
    // on the restarted node can accidentally wake a stalled dispatcher.
    working(&pair.connect(), |runtime, pickup, gate| {
        for n in 2..4 {
            carried(runtime, pickup, gate, "A", n);
        }
    });
    let sender = pair.spawn("blackout-direct");
    let expected = direct_recovery::pending(&sender, Route::Single, false);
    pair.settled();
    pair.blackout();
    sender.killed();
    work.killed();

    let mut recovered = Pair::open(&place);
    recovered.settled();
    direct_recovery::finish(|| recovered.connect(), Route::Single, false, expected);
    let storage = recovered.connect();
    let after = waiting_instance(&storage);
    assert_eq!(after.instance, before.instance);
    assert_eq!(after.state, before.state);
    assert_eq!(after.correlations, before.correlations);
    assert_eq!(after.history, before.history);
    working(&storage, |runtime, pickup, _| {
        turning(runtime, pickup, || {
            until(
                || {
                    runtime
                        .work
                        .instances("Batches", 1)
                        .expect("instances")
                        .instances
                        .iter()
                        .any(|entry| {
                            entry.instance == before.instance && entry.state == "completed"
                        })
                },
                "startup dispatch finishes the persisted Batch without another arrival",
            );
        });
    });
    let done = waiting_instance(&storage);
    assert_eq!(done.instance, before.instance);
    assert_eq!(done.state, "completed");
    assert_eq!(published(&storage), vec![vec!["A 1", "A 2", "A 3"]]);
    drop(storage);
    recovered.settled();
    recovered.blackout();
}

#[test]
fn an_acknowledged_direct_stream_survives_a_blackout_while_its_standby_is_offline() {
    recover_offline_standby("blackout-lag", false);
}

#[test]
fn the_older_disk_listed_first_cannot_replace_the_acknowledged_journey() {
    recover_offline_standby("blackout-lag-reversed", true);
}

fn recover_offline_standby(name: &str, reverse: bool) {
    let place = directory(name);
    let mut pair = Pair::open(&place);
    let primary = pair.settled();
    let [one, two] = pair.stores;
    let (active, passive) = if primary == 0 { (one, two) } else { (two, one) };
    passive.killed();
    let mut sender = ChildProcess::start("blackout-direct", &place);
    configure(&mut sender, &pair.listed, &pair.authority, "node");
    let expected = direct_recovery::pending(&sender, Route::Single, false);
    active.killed();
    sender.killed();
    let disks = if reverse { [1, 0] } else { [0, 1] };
    let mut recovered = Pair::from_disks(&place, disks);
    let elected = recovered.settled();
    assert_eq!(disks[elected], primary, "recover from the writer's disk");
    direct_recovery::finish(|| recovered.connect(), Route::Single, false, expected);
    recovered.blackout();
}
