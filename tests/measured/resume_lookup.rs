//! Compare the original two Storage calls and the combined request for
//! identical, unreserved keys. Actual turns always enforce priority.

use std::sync::Arc;
use std::time::{Duration, Instant};

use persist::storage::{TurnRead, XmipStorage, named, statement};
use xcore::latency::spread;
use xmip_core_runtime::work_step::{Turned, turn_due};

use super::loopback::over_the_wire;
use super::say;
use super::sending::{PATIENCE, memory};
use super::work_design::{carried, working};

const PAIRS: usize = 1_024;

fn sample(store: &dyn XmipStorage, keys: &[u128], id: u128, combined: bool) -> Duration {
    let start = Instant::now();
    if combined {
        let result = store.read_turn(keys, id).expect("combined");
        let elapsed = start.elapsed();
        assert_eq!(result, TurnRead::Ready(id, None, Vec::new()));
        elapsed
    } else {
        let heads = store.read_heads(keys, 1).expect("priority");
        let (found, record) = store.read_instance_for(keys, id).expect("Instance");
        let elapsed = start.elapsed();
        assert_eq!(heads.len(), keys.len());
        assert!(heads.iter().all(|head| head.held.count == 0));
        assert_eq!(found, id);
        assert!(record.is_none());
        elapsed
    }
}

fn compare(store: &dyn XmipStorage, path: &str, width: usize) {
    let mut baseline = Vec::with_capacity(PAIRS);
    let mut checked = Vec::with_capacity(PAIRS);
    let mut deltas = Vec::with_capacity(PAIRS);
    for index in 0..PAIRS + 64 {
        let id = named(&format!("arrival/{index}"));
        let keys: Vec<_> = (0..width)
            .map(|part| named(&format!("customer/{index}/{part}")))
            .collect();
        let measure = |check| sample(store, &keys, id, check);
        // Alternate the first read to balance warm caches and host load.
        let (before, after) = if index % 2 == 0 {
            (measure(false), measure(true))
        } else {
            let second = measure(true);
            (measure(false), second)
        };
        if index >= 64 {
            baseline.push(before);
            checked.push(after);
            deltas.push(before.as_secs_f64() - after.as_secs_f64());
        }
    }
    deltas.sort_unstable_by(f64::total_cmp);
    say(&format!(
        "paired {path} keys={width} pairs={PAIRS} median_saved_us={:.3}",
        deltas[PAIRS / 2] * 1e6
    ));
    report(path, width, "separate", baseline);
    report(path, width, "combined", checked);
}

fn report(path: &str, width: usize, stage: &str, mut samples: Vec<Duration>) {
    if stage == "combined" {
        let took = spread(&format!("combined {path} keys={width}"), samples.clone());
        assert!(
            took.fastest_of_five < Duration::from_millis(1),
            "{path} {width} keys"
        );
    }
    samples.sort_unstable();
    let us = |percent: usize| samples[samples.len() * percent / 100].as_secs_f64() * 1e6;
    say(&format!(
        "summary {path} keys={width} {stage} median_us={:.3} p95_us={:.3} p99_us={:.3}",
        us(50),
        us(95),
        us(99)
    ));
}

fn measure(path: &str, storage: &Arc<dyn XmipStorage>) {
    let store = statement(storage);
    for width in [1, 4, 16] {
        compare(store.as_ref(), path, width);
    }
    working(storage, |runtime, pickup, gate| {
        let mut turns = Vec::new();
        for n in 0..272u32 {
            carried(runtime, pickup, gate, &format!("client-{}", n / 4), n % 4);
            let start = Instant::now();
            let results = turn_due(runtime, pickup);
            let elapsed = start.elapsed();
            assert!(matches!(results.as_slice(), [Turned::Done]), "{results:?}");
            if n >= 16 {
                turns.push(elapsed);
            }
        }
        report(path, 1, "turn", turns);
    });
}

#[test]
fn reservation_read_beside_the_instance_read_and_a_complete_turn() {
    measure("embedded", &memory());
    let (server, client) = over_the_wire(&memory(), PATIENCE);
    measure("tls", &client);
    drop(client);
    server.stop();
}
