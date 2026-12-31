//! Kill the worker immediately after Resume commits, before it takes
//! another turn. Only the Ledger tells the next worker what to do.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use action::Act;
use journey::XmipJourneyState;
use persist::storage::XmipStorage;
use process::Refused;
use xcore::XmipJourneyId;
use xmip_core_runtime::work_step::{NoUnits, Turned, turn_due};

use super::child_process::{ChildProcess, held_until_killed};
use super::sending::{journey, until};
use super::work_design::running_as;
use super::work_in_parts::{carried, in_parts, running, working};
use super::work_instances::{history, the_instance, value};
use super::work_turning::{Hooked, turning};
use super::{STARTED, directory, say, test_node};

pub(super) fn resume(storage: &Arc<dyn XmipStorage>, timer: bool) {
    let refuse = Arc::new(AtomicBool::new(!timer));
    let armed = Arc::clone(&refuse);
    let design = in_parts(if timer { "PT0S" } else { "PT1H" });
    let flow = Hooked::of(
        &design,
        Box::new(move || {
            if armed.load(Ordering::Acquire) {
                return Err(Refused::Unfit("turn refused before commit".into()));
            }
            Ok(())
        }),
    );
    working(
        storage,
        running_as("InParts", flow, Arc::new(NoUnits)),
        |on| {
            let first = carried(on, "same-client", 3);
            if timer {
                assert!(matches!(turn_due(on.0, on.1).as_slice(), [Turned::Done]));
                refuse.store(true, Ordering::Release);
            }
            let turns = turn_due(on.0, on.1);
            assert!(matches!(turns.as_slice(), [Turned::Failed(_)]), "{turns:?}");
            if !timer {
                carried(on, "same-client", 1);
            }
            on.0.work
                .act(&first.to_string(), Act::Resume, "operator")
                .expect("resume");
            say(&format!("resumed {first}"));
            held_until_killed()
        },
    );
}

fn restart(case: &str, check: impl FnOnce(&Arc<dyn XmipStorage>, XmipJourneyId)) {
    let place = directory(case);
    let child = ChildProcess::start(case, &place);
    let first = child.heard("resumed ", STARTED).parse().expect("Journey");
    child.killed();
    check(&test_node(&place), first);
}

#[test]
fn a_refused_timer_resumes_as_due_after_a_crash() {
    restart("resume-due", |storage, first| {
        let resumed = journey(storage.as_ref(), first);
        assert_eq!(resumed.state(), XmipJourneyState::Waiting);
        working(
            storage,
            running("PT0S", &Arc::new(AtomicBool::new(false))),
            |on| {
                assert_eq!(history(&the_instance(on.0)), ["started"]);
                turning(on.0, on.1, || {
                    until(|| the_instance(on.0).state == "failed", "timer fired");
                });
                let overdue = the_instance(on.0);
                assert_eq!(history(&overdue), ["started", "due", "failed"]);
                assert_eq!(overdue.code, "overdue");
                assert!(turn_due(on.0, on.1).is_empty());
            },
        );
    });
}

#[test]
fn a_refused_order_still_precedes_its_delivery_after_resume_and_a_crash() {
    restart("resume-arrival", |storage, first| {
        working(
            storage,
            running("PT1H", &Arc::new(AtomicBool::new(false))),
            |on| {
                let queue = on.0.work.running()[0].queue;
                let page = storage.read_held(queue, 0, 3).expect("queue");
                assert_eq!(page.count, 2);
                assert_eq!(page.held[0].hold.journey, first);
                turning(on.0, on.1, || {
                    until(
                        || {
                            let listed = on.0.work.instances("InParts", 0).expect("listed");
                            listed
                                .instances
                                .iter()
                                .any(|instance| instance.history.len() >= 3)
                        },
                        "both turns committed",
                    );
                });
                let order = the_instance(on.0);
                assert_eq!(value(&order, "Ordered"), Some("3"));
                assert_eq!(value(&order, "Delivered"), Some("1"));
                assert_eq!(history(&order), ["started", "arrived", "made"]);
            },
        );
    });
}

#[test]
fn a_second_worker_can_only_take_the_unrelated_order_while_the_first_is_claimed() {
    restart("resume-arrival", |storage, first| {
        let cluster = configure::fixture::test_cluster();
        let lease = xmip_core_runtime::work_step::WORK_LEASE;
        let claim = storage
            .claim(first, &cluster.node_scope(1), 123, lease)
            .expect("claimed")
            .expect("first worker");
        let (server, client) = super::loopback::over_the_wire(storage, super::sending::PATIENCE);
        working(
            &client,
            running("PT1H", &Arc::new(AtomicBool::new(false))),
            |on| {
                let queue = on.0.work.running()[0].queue;
                let page = storage.read_held(queue, 0, 3).expect("pending");
                let delivery = page.held[1].hold.journey;
                let other = carried(on, "other-client", 7);
                let turns = turn_due(on.0, on.1);
                let state = |id| journey(storage.as_ref(), id).state();
                assert_eq!(state(other), XmipJourneyState::Waiting, "{turns:?}");
                assert_eq!(
                    state(delivery),
                    XmipJourneyState::Active,
                    "must wait for its order"
                );
                assert_eq!(value(&the_instance(on.0), "Ordered"), Some("7"));
                storage.release(&claim).expect("first worker releases");
                let turns = turn_due(on.0, on.1);
                assert_eq!(state(first), XmipJourneyState::Waiting, "{turns:?}");
                assert_ne!(state(delivery), XmipJourneyState::Active, "{turns:?}");
            },
        );
        // Join the connection threads before the temporary RocksDB closes.
        drop(client);
        server.stop();
    });
}
