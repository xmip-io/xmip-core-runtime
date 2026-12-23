//! Step wall time in the actual witness or Storage workers only.
use super::super::super::disturbance::Offset;
use super::{
    Authority, STARTED, StorageServer, TcpListener, connect, directory, timings, unmatched, writes,
};
use crate::test_node_at;
use std::sync::Arc;
use std::thread;
use std::time::Instant;

fn placements() -> Vec<Option<usize>> {
    if std::env::var_os("XMIP_TEST_LINUX").is_some() {
        vec![Some(0), Some(1)]
    } else {
        vec![None]
    }
}

fn exercise(remote: Option<usize>, jump: Option<i64>) -> bool {
    let root = directory("clocks");
    let authority = Authority::new();
    let clock = Arc::new(Offset::default());
    let identity = authority.identity("storage");
    let serve = |address: &str| {
        StorageServer::start(
            test_node_at(&root.join("witness"), Arc::<Offset>::clone(&clock)),
            TcpListener::bind(address).expect("witness listener"),
            &identity,
            &["storage".into()],
        )
        .expect("independent witness")
    };
    let mut witness = serve("127.0.0.1:0");
    let (mut pair, paths) = connect(&root, authority, &witness, remote);
    let writer = pair.settled();
    let original = unmatched(&pair.connect(), 1)[0];
    assert_eq!(pair.settled(), writer);
    let mut overlap = false;
    if let Some(seconds) = jump {
        let exchanges = || witness.peers().iter().map(|p| p.exchanges).sum::<u64>();
        let previous = exchanges();
        let wait = Instant::now();
        while exchanges() == previous {
            assert!(wait.elapsed() < STARTED, "no renewal");
            thread::sleep(timings().beat);
        }
        let restart = std::env::var_os("XMIP_TEST_REOPEN_WITNESS").is_some();
        let start = Instant::now();
        if remote.is_some() || !restart || seconds <= 0 {
            // Both local workers dial the same relay. Reopen it once fenced.
            paths.witnesses[writer].request.block();
        }
        clock.set(seconds);
        if restart {
            let address = witness.address().to_string();
            witness.stop();
            witness = serve(&address);
            eprintln!("reopened witness after {:?}", start.elapsed());
        }
        for link in &paths.peers {
            link.request.cut();
            link.reply.cut();
        }

        let mut promoted = false;
        let mut fenced = false;
        loop {
            for store in &mut pair.stores {
                store.send("status");
            }
            let states = pair.stores.each_ref().map(|s| s.heard("state ", STARTED));
            let active = states.each_ref().map(|s| s.starts_with("primary "));
            if !active[writer] && !fenced {
                eprintln!("fenced {:?}", start.elapsed());
                fenced = true;
                if remote.is_none() {
                    paths.witnesses[writer].request.resume();
                }
            }
            if active[1 - writer] || (remote.is_none() && fenced && active[writer]) {
                promoted = true;
                eprintln!(
                    "linux={remote:?} writer={writer} jump={seconds} takeover {:?} {states:?}",
                    start.elapsed()
                );
                if active[writer] && active[1 - writer] {
                    // Confirm the earlier reply is still current after seeing the successor.
                    pair.stores[writer].send("status");
                    overlap = pair.stores[writer]
                        .heard("state ", STARTED)
                        .starts_with("primary ");
                }
                break;
            }
            let extra = if restart && seconds < 0 {
                std::time::Duration::from_secs(seconds.unsigned_abs())
            } else {
                std::time::Duration::ZERO
            };
            if start.elapsed() > timings().silence * 6 + extra {
                break;
            }
            thread::sleep(timings().beat);
        }
        writes(&pair, 2, None);
        eprintln!("overlap={overlap}, neither isolated disk acknowledged a write");
        paths.witnesses[writer].request.resume();
        assert!(promoted, "no takeover");
    } else {
        for (round, seconds) in [60, -60, 0].into_iter().enumerate() {
            for (store, offset) in pair.stores.iter_mut().zip([seconds, -seconds]) {
                store.send(&format!("offset {offset}"));
                assert_eq!(store.heard("offset ", STARTED), offset.to_string());
            }
            let start = Instant::now();
            while start.elapsed() < timings().silence {
                assert_eq!(pair.observe().0, Some(writer));
                thread::sleep(timings().beat);
            }
            writes(&pair, round as u128, Some(writer));
            assert_eq!(pair.settled(), writer);
        }
        assert!(
            pair.connect()
                .read_message(original)
                .expect("read")
                .is_some()
        );
    }
    pair.blackout();
    witness.stop();
    overlap
}

#[test]
fn opposite_storage_clock_steps_preserve_the_writer() {
    for remote in placements() {
        exercise(remote, None);
    }
}

fn partition(seconds: i64) {
    let mut overlap = false;
    for remote in placements() {
        overlap |= exercise(remote, Some(seconds));
    }
    assert!(
        !overlap,
        "concurrent primary grants after {seconds}s witness step"
    );
}

#[test]
fn stable_witness() {
    partition(0);
}

#[test]
fn backward_witness_step() {
    partition(-60);
}

#[test]
fn forward_witness_step() {
    partition(60);
}
