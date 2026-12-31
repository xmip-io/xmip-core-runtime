//! A real worker dies in a service task. Another eligible worker opens
//! the Ledger after the lease expires, with none of the first one's memory.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use message::XmipMessage;
use persist::storage::XmipStorage;
use process::program::Call;
use xcore::{Clock, IdGenerator, SystemClock};
use xmip_core_runtime::split::Split;
use xmip_core_runtime::work_step::{Thrown, Turned, WORK_LEASE, WorkUnits, turn_due};

use super::child_process::{ChildProcess, held_until_killed};
use super::sending::until;
use super::work_design::{compiled, published_to, running_as, sending_nothing};
use super::work_in_parts::{carried, in_parts, running, working, working_as};
use super::work_instances::{history, the_instance, value};
use super::work_turning::turning;
use super::{STARTED, directory, say, test_node, test_node_at};

struct Interrupted;

impl WorkUnits for Interrupted {
    fn call(
        &self,
        _: &Call,
        _: &XmipMessage,
        _: &dyn IdGenerator,
    ) -> Result<Vec<XmipMessage>, Thrown> {
        say("inside-check");
        held_until_killed()
    }

    fn splitter(&self, _: &Call) -> Result<Box<dyn Split>, Thrown> {
        Err(Thrown {
            code: "no-split".into(),
            reason: "no split in this design".into(),
        })
    }
}

// Advance only the reopened test store's clock. Production lease durations
// and the computer's own clock are untouched.
struct AfterLease;

impl Clock for AfterLease {
    fn unix_timestamp_nanos(&self) -> i128 {
        let advance = i128::from(WORK_LEASE.as_secs() + 1) * 1_000_000_000;
        SystemClock.unix_timestamp_nanos() + advance
    }
}

fn executor(index: usize) -> String {
    let cluster = configure::fixture::test_cluster();
    let (place, _) = cluster
        .nodes
        .iter()
        .enumerate()
        .filter(|(_, node)| node.roles.iter().any(|role| role == "work-processing"))
        .nth(index)
        .expect("two Work Process nodes in the reference cluster");
    cluster.node_scope(place)
}

pub(super) fn interrupted(storage: &Arc<dyn XmipStorage>) {
    let mut sender = sending_nothing();
    sender.node = executor(0);
    let flow = running_as(
        "InParts",
        Box::new(compiled(&in_parts("PT1H"))),
        Arc::new(Interrupted),
    );
    working_as(storage, flow, sender, |(runtime, pickup, gate)| {
        let on = (runtime, pickup, gate);
        carried(on, "A-1001", 3);
        assert!(matches!(
            turn_due(runtime, pickup).as_slice(),
            [Turned::Done]
        ));
        let waiting = the_instance(runtime);
        say(&format!("instance {}", waiting.instance));
        say(&format!(
            "deadline {}",
            waiting.until_unix_nanos.expect("timer")
        ));
        carried(on, "A-1001", 1);
        let turns = turn_due(runtime, pickup);
        panic!("the worker was expected to stop inside Check: {turns:?}");
    });
}

pub(super) fn waiting(storage: &Arc<dyn XmipStorage>) {
    working(
        storage,
        running("PT0S", &Arc::new(AtomicBool::new(false))),
        |on| {
            let first = carried(on, "timer-order", 3);
            assert!(matches!(turn_due(on.0, on.1).as_slice(), [Turned::Done]));
            let waiting = the_instance(on.0);
            assert_eq!(waiting.state, "waiting");
            assert!(waiting.until_unix_nanos.is_some());
            say(&format!("timer {first}"));
            held_until_killed()
        },
    );
}

#[test]
fn the_due_timer_survives_a_crash_and_the_failure_remains_until_an_operator_acts() {
    let place = directory("work-timer");
    let child = ChildProcess::start("work-timer", &place);
    let id = child.heard("timer ", STARTED);
    child.killed();

    let broken = Arc::new(AtomicBool::new(false));
    let restarted = test_node(&place);
    working(&restarted, running("PT0S", &broken), |on| {
        assert_eq!(history(&the_instance(on.0)), ["started"]);
        turning(on.0, on.1, || {
            until(
                || the_instance(on.0).state == "failed",
                "restored deadline fires",
            );
        });
        let overdue = the_instance(on.0);
        assert_eq!(overdue.failed_by, id);
        assert_eq!(overdue.code, "overdue");
        assert_eq!(history(&overdue), ["started", "due", "failed"]);
    });
    drop(restarted);

    let reopened = test_node(&place);
    working(&reopened, running("PT0S", &broken), |on| {
        assert!(turn_due(on.0, on.1).is_empty());
        let failed = the_instance(on.0);
        assert_eq!(failed.state, "failed");
        assert_eq!(failed.failed_by, id);
        assert_eq!(history(&failed), ["started", "due", "failed"]);
        on.0.work
            .act(&id, action::Act::Resume, "operator")
            .expect("resumed");
        assert_eq!(turn_due(on.0, on.1).len(), 1);
        assert_eq!(
            history(&the_instance(on.0)),
            ["started", "due", "failed", "resumed", "due", "failed"]
        );
    });
}

#[test]
fn a_replacement_worker_finishes_an_interrupted_correlated_order_once() {
    let place = directory("work-interrupted");
    let child = ChildProcess::start("work-interrupted", &place);
    let id = child.heard("instance ", STARTED);
    let due = child
        .heard("deadline ", STARTED)
        .parse::<i64>()
        .expect("timer");
    child.heard("inside-check", STARTED);
    child.killed();

    let storage = test_node_at(&place, Arc::new(AfterLease));
    let mut sender = sending_nothing();
    sender.node = executor(1);
    assert_ne!(sender.node, executor(0));
    let flow = running("PT1H", &Arc::new(AtomicBool::new(false)));
    working_as(&storage, flow, sender, |(runtime, pickup, gate)| {
        let restored = the_instance(runtime);
        assert_eq!(restored.instance, id);
        assert_eq!(restored.until_unix_nanos, Some(due));
        assert_eq!(
            restored.correlations,
            [["PerClient".to_string(), "A-1001".to_string()]]
        );
        assert_eq!(history(&restored), ["started"]);
        assert_eq!(value(&restored, "Delivered"), Some("0"));
        assert!(
            published_to(&storage, "Out").is_empty(),
            "no uncommitted output"
        );

        // The interrupted delivery is already queued. Do not send it again.
        turning(runtime, pickup, || {
            until(
                || value(&the_instance(runtime), "Delivered") == Some("1"),
                "startup dispatch reclaims the interrupted delivery",
            );
            let after = the_instance(runtime);
            assert_eq!(after.instance, id);
            assert_eq!(history(&after), ["started", "arrived", "made"]);
            carried((runtime, pickup, gate), "A-1001", 2);
            until(
                || the_instance(runtime).state == "completed",
                "the recovered instance accepts its next delivery",
            );
        });
        let done = the_instance(runtime);
        assert_eq!(done.instance, id);
        assert_eq!(done.state, "completed");
        assert_eq!(value(&done, "Delivered"), Some("3"));
    });
    drop(storage);
    let restarted = test_node(&place);
    working(
        &restarted,
        running("PT1H", &Arc::new(AtomicBool::new(false))),
        |on| {
            assert!(turn_due(on.0, on.1).is_empty());
            let done = the_instance(on.0);
            assert_eq!(done.instance, id);
            assert_eq!(done.state, "completed");
            assert_eq!(
                history(&done)
                    .iter()
                    .filter(|what| **what == "published")
                    .count(),
                1
            );
            let life =
                on.0.work
                    .instances("InParts", 0)
                    .expect("listed")
                    .lifecycle
                    .expect("population");
            assert_eq!(life.active, 0);
            assert_eq!(life.history[0].completed, 1);
        },
    );
    assert_eq!(published_to(&restarted, "Out").len(), 1);
}

/// Start while the dead worker still owns its claim. No clock jump, fresh
/// delivery, Resume or manual turn is allowed to wake the replacement.
#[test]
fn an_early_restart_reclaims_the_work_when_the_real_lease_expires() {
    let place = directory("work-early-restart");
    let child = ChildProcess::start("work-interrupted", &place);
    let id = child.heard("instance ", STARTED);
    child.heard("inside-check", STARTED);
    child.killed();

    let storage = test_node(&place);
    let mut sender = sending_nothing();
    sender.node = executor(1);
    let flow = running("PT1H", &Arc::new(AtomicBool::new(false)));
    working_as(&storage, flow, sender, |(runtime, pickup, _)| {
        turning(runtime, pickup, || {
            until(|| runtime.work.scans() > 0, "first startup scan");
            let waiting = the_instance(runtime);
            assert_eq!(waiting.instance, id);
            assert_eq!(value(&waiting, "Delivered"), Some("0"));
            let deadline = Instant::now() + WORK_LEASE + super::sending::PATIENCE;
            loop {
                let current = the_instance(runtime);
                assert_eq!(current.instance, id);
                if value(&current, "Delivered") == Some("1") {
                    assert_eq!(history(&current), ["started", "arrived", "made"]);
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "stalled after lease: {:?}",
                    history(&current)
                );
                std::thread::sleep(WORK_LEASE / 100);
            }
        });
    });
}
