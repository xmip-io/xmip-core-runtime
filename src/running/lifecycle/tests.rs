use super::*;
use crate::fixture::{Failing, Operation};
use persist::fixture::crowd;
use persist::storage::{InstanceLife, InstanceRecord, InstanceWrite, LifeState, Turn};
use xcore::XmipJourneyId;

fn completed(node: &crowd::Node, cluster: &str, holder: &str, id: u128) {
    crowd::published(node, id..id + 1);
    let claim = node
        .claim(XmipJourneyId::new(id), holder, id, crowd::LEASE)
        .expect("claim")
        .expect("taken");
    let definition = crate::sending::queue(cluster, &Subscriber::WorkProcess("Orders".to_string()));
    assert!(
        node.turn(&Turn {
            audit: Vec::new(),
            hand_on: crowd::hand_on(claim),
            instances: vec![InstanceWrite {
                over: 0,
                record: InstanceRecord {
                    instance: id,
                    work_process: "Orders".to_string(),
                    turns: 1,
                    ended: true,
                    body: Vec::new(),
                    updated_unix_nanos: 0
                },
                life: Some(InstanceLife {
                    definition,
                    state: LifeState::Completed,
                    started: 100,
                    stopped: None
                }),
            }],
            keys: Vec::new(),
            unkeyed: Vec::new(),
        })
        .expect("completed")
    );
}

#[test]
fn a_fresh_observer_reads_history_without_any_execution_host_and_drops_failed_reads() {
    let names = configure::fixture::test_cluster();
    let cluster = names.scope();
    let observing = names.node_scope(0);
    let (storage, clock) = crowd::node();
    completed(&storage, &cluster, &observing, 1);
    let storage = Arc::new(storage);
    let failing = Failing::over(Arc::clone(&storage) as Arc<dyn XmipStorage>);
    let observer = Populations::new(
        vec!["Orders".to_string()],
        &observing,
        Arc::clone(&failing) as Arc<dyn XmipStorage>,
        Arc::clone(&clock) as Arc<dyn Clock>,
        Duration::from_secs(1),
    );
    let first = observer.published();
    assert_eq!(
        first[0].lifecycle.as_ref().expect("facts").history[0].completed,
        1
    );
    assert_eq!(first[0].lifecycle.as_ref().expect("facts").active, 0);
    assert_eq!(first[0].node, observing, "source, not execution placement");
    observer.published();
    assert_eq!(
        failing.asked_times(Operation::ReadProcessPopulation),
        1,
        "point reads once per scan, not per rendering"
    );
    failing.fail(Operation::ReadProcessPopulation, 1);
    clock.pass(Duration::from_secs(1));
    assert!(
        observer.published()[0].lifecycle.is_none(),
        "never undated stale history"
    );
    clock.pass(Duration::from_secs(1));
    assert_eq!(
        observer.published()[0]
            .lifecycle
            .as_ref()
            .expect("recovered")
            .history[0]
            .completed,
        1
    );
    drop(observer);
    let restarted = Populations::new(
        vec!["Orders".to_string()],
        &observing,
        storage,
        clock,
        Duration::from_secs(1),
    );
    assert_eq!(
        restarted.published()[0]
            .lifecycle
            .as_ref()
            .expect("durable")
            .history[0]
            .completed,
        1
    );
}
