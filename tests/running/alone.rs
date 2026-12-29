//! A Storage node of several started before the others starts (ADR-0056):
//! it takes no work, since what an operator paused is not readable until a
//! primary is settled, and takes it as soon as the other has started.

use std::fmt::Write as _;
use std::path::Path;
use std::time::{Duration, Instant};

use net::fixture::unheld;
use observe::Health;
use persist::{Engine, PersistError};
use secret::{Held, KeyStore};
use tcp::TcpTransport;
use xmip_core_runtime::fixture::{Authority, started};
use xmip_core_runtime::linked::{Linked, LinkedEngine, LinkedKeyStore};
use xmip_core_runtime::running::Running;

use crate::node::{deliver, first, linked, node, path_text, written};

/// What bounds the wait for the two to settle a primary: on the test, never
/// on Xmip.
const SETTLED: Duration = Duration::from_secs(20);

#[expect(
    clippy::unnecessary_wraps,
    reason = "an engine's opener, as `LinkedEngine` takes one"
)]
fn memory(_: &Path) -> Result<Box<dyn Engine>, PersistError> {
    Ok(Box::new(persist::fixture::Memory::default()))
}

fn keys(_: &Path) -> Box<dyn KeyStore> {
    Box::new(Held::new(secret::fixture::Memory::default()))
}

/// The test cluster's node at `place` started as one of the Storage nodes
/// `listed`, with what `beneath` configures after its `[service]` keys.
fn storing(authority: &Authority, listed: &[String], place: usize, beneath: &str) -> Running {
    let cluster = configure::fixture::test_cluster();
    let own = &cluster.node(place).name;
    let directory = authority.directory.join(own);
    std::fs::create_dir_all(&directory).expect("a folder");
    let (certificate, key, anchors) = authority.pem(own);
    let mut text = format!(
        "roles = \"receiving, work-processing, sending, storage\"\n[service]\nname = \"xmip\"\n\
         cluster_name = \"{}\"\nnode_name = \"{own}\"\ndata = \"data\"\n",
        cluster.name
    );
    let every: Vec<&str> = cluster.nodes.iter().map(|one| one.name.as_str()).collect();
    writeln!(text, "nodes = {every:?}\n{beneath}").expect("written");
    text.push_str("[store]\nkey_store = \"xmip-core-secret-memory\"\n");
    text.push_str("[tuning]\nstorage_silence = \"300ms\"\nstorage_timeout = \"1s\"\n");
    writeln!(
        text,
        "[storage]\nnodes = {listed:?}\nlisten = {:?}",
        listed[place]
    )
    .expect("written");
    for (setting, pem) in [
        ("certificate", certificate),
        ("key", key),
        ("anchors", anchors),
    ] {
        let at = directory.join(setting);
        std::fs::write(&at, pem).expect("written");
        writeln!(text, "{setting} = {:?}", at.display().to_string()).expect("written");
    }
    let path = written(&directory, &text);
    let built = || Linked {
        storage: None,
        engine: Some(LinkedEngine::new("xmip-core-persist-memory", memory)),
        administration: Some(LinkedEngine::new("xmip-core-persist-memory", memory)),
        key_stores: vec![LinkedKeyStore::new("xmip-core-secret-memory", keys)],
        ..linked(&path)
    };
    started(path_text(&path), built).expect("the Storage node starts")
}

#[test]
fn a_storage_node_started_before_the_other_starts_and_takes_work_once_it_is_there() {
    let authority = Authority::new();
    let listed = [unheld(), unheld()].map(|at| at.to_string());
    let far = TcpTransport::loopback();
    let (listener, far_address) = far.bind().expect("the far end binds");
    let receive = unheld().to_string();
    let whole = node(&receive, &far_address);
    let carries = whole.find("[[applications]]").expect("its bindings");

    let one = storing(&authority, &listed, 0, &whole[carries..]);
    let taking = format!("{}/SendPort/Out", first().1);
    let stands = |running: &Running| {
        let records = running.snapshot().health(&taking);
        let own = records.into_iter().find(|record| record.scope == taking);
        own.map(|record| (record.health, record.evidence))
            .expect("its Send Port is published")
    };
    let (health, said) = stands(&one);
    assert_eq!(health, Health::Paused, "{said}");
    assert!(said.contains("until Xmip Storage has a primary"), "{said}");

    let other = storing(&authority, &listed, 1, "");
    let deadline = Instant::now() + SETTLED;
    while stands(&one).0 == Health::Paused {
        assert!(Instant::now() < deadline, "{:?}", stands(&one));
        std::thread::yield_now();
    }
    deliver(&TcpTransport::loopback(), &receive, b"once both are there");
    let arrived = far.accept_one(&listener).expect("it reaches the far end");
    assert_eq!(
        arrived.taken().expect("read whole").bytes,
        b"once both are there"
    );
    other.stop();
    one.stop();
}
