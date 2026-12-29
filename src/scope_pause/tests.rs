use std::assert_matches;

use action::{Act, NODE, ObjectType, Order, RECEIVE_LOCATION, SEND_PORT};
use observe::{Health, held};

use super::*;
use crate::applied::{Applied, apply};
use crate::fixture::{Failing, Operation};

/// This module's node: the test cluster's first, named apart so an act
/// applied by its node finds this test's pause and no other's.
fn node() -> String {
    format!(
        "{}-scope-pause-test",
        configure::fixture::test_cluster().node_scope(0)
    )
}

/// `node()` with a Receive Location `In`, a Send Port `Out` and a Work
/// Process `Approval`, each taking work.
fn opened(storage: &Arc<dyn XmipStorage>, node: &str) -> Arc<ScopePause> {
    let works = vec![
        format!("{node}/ReceivePort/Orders/ReceiveLocation/In"),
        format!("{node}/SendPort/Out"),
        format!("{node}/WorkProcess/Approval"),
    ];
    ScopePause::open(node, works, Arc::clone(storage), None).expect("opened")
}

/// `act` on `scope` by `who`, as the type its place says it is
/// (`observe::held`); a scope that is none of them asked as a node.
fn act(pause: &ScopePause, scope: &str, act: Act, who: &str) -> Result<String, String> {
    pause.act(held(scope).unwrap_or(&NODE), scope, act, who)
}

#[test]
fn a_paused_scope_holds_itself_and_what_is_beneath_it_until_it_is_resumed() {
    let storage = crate::ledger::in_memory();
    let node = format!("{}-held", node());
    let pause = opened(storage, &node);
    let (send, port, location) = (
        format!("{node}/SendPort"),
        format!("{node}/SendPort/Out"),
        format!("{node}/ReceivePort/Orders/ReceiveLocation/In"),
    );
    assert!(!pause.holds(&port), "nothing paused");

    let said = act(&pause, &send, Act::Pause, "alice").expect("paused");
    assert!(said.contains("takes no new work"), "{said}");
    assert!(
        pause.holds(&send) && pause.holds(&port),
        "the stage and its Port"
    );
    assert!(!pause.holds(&location), "the receive side takes work still");
    assert_eq!(
        pause.holding(&port).map(|held| held.by),
        Some("alice".into())
    );
    let again = act(&pause, &send, Act::Pause, "bob").expect("taken");
    assert!(again.contains("already paused by alice"), "{again}");

    let said = act(&pause, &send, Act::Resume, "alice").expect("resumed");
    assert!(said.contains("takes work again"), "{said}");
    assert!(!pause.holds(&port), "resumed");
    let not = act(&pause, &send, Act::Resume, "alice").expect("taken");
    assert!(not.contains("was not paused"), "{not}");
}

/// The act an operator asks at a node's door is applied here, once, by
/// each type's own action, and says it was taken (`crate::applied`).
#[test]
fn a_pause_asked_of_its_node_by_its_type_is_taken_by_the_one_apply() {
    let storage = crate::ledger::in_memory();
    let node = format!("{}-applied", node());
    let pause = opened(storage, &node);
    let order = |of: &ObjectType, target: &str, n: usize| Order {
        node: node.clone(),
        action: of.actions[n].id,
        target: target.to_string(),
        expected: String::new(),
        who: "CN=operator".to_string(),
    };
    let location = format!("{node}/ReceivePort/Orders/ReceiveLocation/In");

    let paused = apply(&order(&NODE, &node, 0));
    assert_matches!(paused, Applied::Taken(_));
    assert!(pause.holds(&location), "the whole node");
    let resumed = apply(&order(&NODE, &node, 1));
    assert_matches!(resumed, Applied::Taken(_));
    assert!(!pause.holds(&location));

    let paused = apply(&order(&RECEIVE_LOCATION, &location, 0));
    assert_matches!(paused, Applied::Taken(_));
    assert!(pause.holds(&location) && !pause.holds(&format!("{node}/SendPort/Out")));
    let resumed = apply(&order(&RECEIVE_LOCATION, &location, 1));
    assert_matches!(resumed, Applied::Taken(_));

    let mistyped = apply(&order(&SEND_PORT, &location, 0));
    let said = mistyped.said();
    assert!(
        said.contains("is a Receive Location, not a Send Port"),
        "{said}"
    );
    assert!(!pause.holds(&location), "nothing paused");
}

#[test]
fn a_pause_survives_a_restart_of_the_node() {
    let storage = crate::ledger::in_memory();
    let node = format!("{}-restart", node());
    let location = format!("{node}/ReceivePort/Orders/ReceiveLocation/In");
    let before = opened(storage, &node);
    act(&before, &location, Act::Pause, "alice").expect("paused");
    drop(before);

    let after = opened(storage, &node);
    let paused = after.paused();
    assert_eq!(paused.len(), 1, "{paused:?}");
    assert_eq!(
        (paused[0].scope.as_str(), paused[0].by.as_str()),
        (location.as_str(), "alice")
    );
    assert!(after.holds(&location), "still paused");
    act(&after, &location, Act::Resume, "alice").expect("resumed");
}

#[test]
fn a_scope_holding_no_work_another_nodes_and_an_act_its_type_does_not_take_are_refused() {
    let storage = crate::ledger::in_memory();
    let node = format!("{}-refused", node());
    let pause = opened(storage, &node);

    let leaf =
        act(&pause, &format!("{node}/certificate"), Act::Pause, "alice").expect_err("refused");
    assert!(leaf.starts_with("REFUSED: nothing at or beneath"), "{leaf}");
    let elsewhere =
        act(&pause, &crate::fixture::absent_node(), Act::Pause, "alice").expect_err("refused");
    assert!(elsewhere.contains("is not on"), "{elsewhere}");
    let replayed = act(&pause, &node, Act::Replay, "alice").expect_err("refused");
    assert!(
        replayed.contains("its actions are Pause, Resume"),
        "{replayed}"
    );
    let as_port = pause
        .act(&SEND_PORT, &node, Act::Pause, "alice")
        .expect_err("refused");
    assert!(as_port.contains("is a node, not a Send Port"), "{as_port}");

    act(&pause, &node, Act::Pause, "alice").expect("paused");
    let beneath = act(
        &pause,
        &format!("{node}/SendPort/Out"),
        Act::Resume,
        "alice",
    )
    .expect_err("refused");
    assert!(beneath.contains("resume that"), "{beneath}");
    act(&pause, &node, Act::Resume, "alice").expect("resumed");
}

/// A stage is paused where it begins, by any kind on it, and holds every
/// one of its kind on the node (`node::Scope::holds`; ADR-0027, amendment
/// 2026-12-09); a Receive Location is found by the scope its node started
/// it at, beneath its Receive Port.
#[test]
fn a_stage_paused_where_it_begins_holds_every_kind_on_it() {
    let storage = crate::ledger::in_memory();
    let node = format!("{}-stage", node());
    let pause = opened(storage, &node);
    let location = format!("{node}/ReceivePort/Orders/ReceiveLocation/In");
    assert_eq!(pause.received_at("In"), Some(location.as_str()));
    assert_eq!(pause.received_at("Out"), None);

    let receive = format!("{node}/ReceiveLocation");
    assert_eq!(
        held(&receive).map(|is| is.number),
        Some(action::STAGE.number)
    );
    act(&pause, &receive, Act::Pause, "alice").expect("paused");
    assert!(pause.holds(&location), "a Location beneath its Port");
    assert!(!pause.holds(&format!("{node}/SendPort/Out")));
    act(&pause, &receive, Act::Resume, "alice").expect("resumed");
    assert!(!pause.holds(&location));
}

#[test]
fn a_pause_storage_did_not_take_changes_nothing() {
    let failing = Failing::over(Arc::clone(crate::ledger::in_memory()));
    let storage: Arc<dyn XmipStorage> = Arc::<Failing>::clone(&failing);
    let node = format!("{}-failed", node());
    let pause = opened(&storage, &node);
    failing.fail(Operation::WriteScopePause, 1);

    let failed = act(&pause, &node, Act::Pause, "alice").expect_err("not taken");
    assert!(failed.starts_with("FAILED"), "{failed}");
    assert!(pause.paused().is_empty(), "nothing changed");
    assert!(!pause.holds(&format!("{node}/SendPort/Out")));
}

/// Paused is a mood (ADR-0052 clause 4): the scope paused, and what takes
/// work beneath it, are published Paused saying who paused what; a leaf
/// the node publishes of itself is not.
#[test]
fn a_paused_scope_and_what_it_holds_are_published_paused() {
    let storage = crate::ledger::in_memory();
    let node = format!("{}-published", node());
    let pause = opened(storage, &node);
    let fine = || (Health::Fine, "started at tcp://here".to_string());
    act(&pause, &format!("{node}/SendPort"), Act::Pause, "alice").expect("paused");

    let (port, evidence) = pause.over(&format!("{node}/SendPort/Out"), fine());
    assert_eq!(port, Health::Paused);
    assert!(evidence.starts_with("held: "), "{evidence}");
    assert!(evidence.ends_with("started at tcp://here"), "{evidence}");
    let (location, _) = pause.over(&format!("{node}/SendPort/Out/SendLocation/Primary"), fine());
    assert_eq!(location, Health::Paused, "a Send Location beneath its Port");
    assert_eq!(
        pause
            .over(
                &format!("{node}/ReceivePort/Orders/ReceiveLocation/In"),
                fine()
            )
            .0,
        Health::Fine
    );
    assert_eq!(
        pause.over(&format!("{node}/certificate"), fine()).0,
        Health::Fine
    );
    let stages = pause.stages();
    assert_eq!(stages.len(), 1, "{stages:?}");
    assert_eq!(stages[0].0, format!("{node}/SendPort"));
    assert_eq!(stages[0].1, Health::Paused);
    assert!(
        stages[0].2.starts_with("paused by alice"),
        "{:?}",
        stages[0]
    );

    act(&pause, &format!("{node}/SendPort"), Act::Resume, "alice").expect("resumed");
    assert_eq!(
        pause.over(&format!("{node}/SendPort/Out"), fine()).0,
        Health::Fine
    );
    assert_eq!(pause.stages(), Vec::new());
}

/// What is paused is not known until Xmip Storage is read: everything is
/// held, an act that cannot read it changes nothing, and once it is read
/// what was paused earlier is held and nothing else.
#[test]
fn everything_is_held_until_what_is_paused_is_read_back() {
    let failing = Failing::over(Arc::clone(crate::ledger::in_memory()));
    let storage: Arc<dyn XmipStorage> = Arc::<Failing>::clone(&failing);
    let node = format!("{}-unread", node());
    let send = format!("{node}/SendPort/Out");
    let location = format!("{node}/ReceivePort/Orders/ReceiveLocation/In");
    let orders = || {
        vec![
            crate::configured_subscription::ConfiguredSubscription::unfiled(
                crate::fixture::subscription("orders"),
            ),
        ]
    };
    let earlier = Pickup::open(&node, orders(), Arc::clone(&storage), None).expect("opened");
    earlier.act("orders", Act::Pause, "alice").expect("paused");
    act(&opened(&storage, &node), &send, Act::Pause, "alice").expect("paused");

    let pickup = Pickup::unread(
        &node,
        Some(orders()),
        Arc::clone(&storage),
        (None, Arc::new(xcore::SystemClock)),
        crate::budget::Ceiling::node(&crate::tuning::Tuning::default()),
    );
    let works = vec![send.clone(), location.clone()];
    let kept = (Arc::clone(&storage), None);
    let pause = ScopePause::unread(&node, works, kept, Some(Arc::clone(&pickup)));
    assert!(pause.holds(&send) && pause.holds(&location), "not read yet");
    let (health, said) = pause.over(&location, (Health::Fine, "started".to_string()));
    assert_eq!(health, Health::Paused);
    assert!(said.contains("until Xmip Storage has a primary"), "{said}");

    failing.fail(Operation::ReadHeld, 1);
    let failed = act(&pause, &send, Act::Resume, "bob").expect_err("not read");
    assert!(failed.starts_with("FAILED: nothing changed"), "{failed}");
    assert!(pause.holds(&location), "held still");

    pause.read_back().expect("read back");
    assert!(pause.holds(&send), "paused earlier");
    assert!(!pause.holds(&location), "taking work");
    assert_eq!(pickup.standing()[0].state, observe::PauseState::Paused);
    act(&pause, &send, Act::Resume, "bob").expect("resumed");
    assert!(!pause.holds(&send));
}
