use observe::{Act, Health, Noun, Order};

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
        format!("{node}/receive/In"),
        format!("{node}/send/Out"),
        format!("{node}/process/Approval"),
    ];
    ScopePause::open(node, works, Arc::clone(storage), None).expect("opened")
}

#[test]
fn a_paused_scope_holds_itself_and_what_is_beneath_it_until_it_is_resumed() {
    let storage = crate::ledger::in_memory();
    let node = format!("{}-held", node());
    let pause = opened(storage, &node);
    let (send, port, location) = (
        format!("{node}/send"),
        format!("{node}/send/Out"),
        format!("{node}/receive/In"),
    );
    assert!(!pause.holds(&port), "nothing paused");

    let said = pause.act(&send, Act::Pause, "alice").expect("paused");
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
    let again = pause.act(&send, Act::Pause, "bob").expect("taken");
    assert!(again.contains("already paused by alice"), "{again}");

    let said = pause.act(&send, Act::Resume, "alice").expect("resumed");
    assert!(said.contains("takes work again"), "{said}");
    assert!(!pause.holds(&port), "resumed");
    let not = pause.act(&send, Act::Resume, "alice").expect("taken");
    assert!(not.contains("was not paused"), "{not}");
}

/// The act an operator asks at a node's door is applied here, once, and
/// says it was taken (`crate::applied`).
#[test]
fn a_pause_asked_of_its_node_is_taken_by_the_one_apply() {
    let storage = crate::ledger::in_memory();
    let node = format!("{}-applied", node());
    let pause = opened(storage, &node);
    let order = |act: Act| Order {
        node: node.clone(),
        noun: Noun::Scope,
        target: node.clone(),
        act,
        who: "CN=operator".to_string(),
    };

    let paused = apply(&order(Act::Pause));
    assert!(matches!(paused, Applied::Taken(_)), "{paused:?}");
    assert!(pause.holds(&format!("{node}/receive/In")), "the whole node");
    let resumed = apply(&order(Act::Resume));
    assert!(matches!(resumed, Applied::Taken(_)), "{resumed:?}");
    assert!(!pause.holds(&format!("{node}/receive/In")));
}

#[test]
fn a_pause_survives_a_restart_of_the_node() {
    let storage = crate::ledger::in_memory();
    let node = format!("{}-restart", node());
    let location = format!("{node}/receive/In");
    let before = opened(storage, &node);
    before.act(&location, Act::Pause, "alice").expect("paused");
    drop(before);

    let after = opened(storage, &node);
    let paused = after.paused();
    assert_eq!(paused.len(), 1, "{paused:?}");
    assert_eq!(
        (paused[0].scope.as_str(), paused[0].by.as_str()),
        (location.as_str(), "alice")
    );
    assert!(after.holds(&location), "still paused");
    after.act(&location, Act::Resume, "alice").expect("resumed");
}

#[test]
fn a_scope_holding_no_work_another_nodes_and_an_act_no_scope_takes_are_refused() {
    let storage = crate::ledger::in_memory();
    let node = format!("{}-refused", node());
    let pause = opened(storage, &node);

    let leaf = pause
        .act(&format!("{node}/certificate"), Act::Pause, "alice")
        .expect_err("refused");
    assert!(leaf.starts_with("REFUSED: nothing at or beneath"), "{leaf}");
    let elsewhere = pause
        .act(&crate::fixture::absent_node(), Act::Pause, "alice")
        .expect_err("refused");
    assert!(elsewhere.contains("is not on"), "{elsewhere}");
    let retried = pause.act(&node, Act::Retry, "alice").expect_err("refused");
    assert!(retried.contains("the acts are pause, resume"), "{retried}");

    pause.act(&node, Act::Pause, "alice").expect("paused");
    let beneath = pause
        .act(&format!("{node}/send/Out"), Act::Resume, "alice")
        .expect_err("refused");
    assert!(beneath.contains("resume that"), "{beneath}");
    pause.act(&node, Act::Resume, "alice").expect("resumed");
}

#[test]
fn a_pause_storage_did_not_take_changes_nothing() {
    let failing = Failing::over(Arc::clone(crate::ledger::in_memory()));
    let storage: Arc<dyn XmipStorage> = failing.clone();
    let node = format!("{}-failed", node());
    let pause = opened(&storage, &node);
    failing.fail(Operation::WriteAdministration, 1);

    let failed = pause
        .act(&node, Act::Pause, "alice")
        .expect_err("not taken");
    assert!(failed.starts_with("FAILED"), "{failed}");
    assert!(pause.paused().is_empty(), "nothing changed");
    assert!(!pause.holds(&format!("{node}/send/Out")));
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
    pause
        .act(&format!("{node}/send"), Act::Pause, "alice")
        .expect("paused");

    let (port, evidence) = pause.over(&format!("{node}/send/Out"), fine());
    assert_eq!(port, Health::Paused);
    assert!(evidence.starts_with("held: "), "{evidence}");
    assert!(evidence.ends_with("started at tcp://here"), "{evidence}");
    let (location, _) = pause.over(&format!("{node}/send/Out/Primary"), fine());
    assert_eq!(location, Health::Paused, "a Send Location beneath its Port");
    assert_eq!(
        pause.over(&format!("{node}/receive/In"), fine()).0,
        Health::Fine
    );
    assert_eq!(
        pause.over(&format!("{node}/certificate"), fine()).0,
        Health::Fine
    );
    let stages = pause.stages();
    assert_eq!(stages.len(), 1, "{stages:?}");
    assert_eq!(stages[0].0, format!("{node}/send"));
    assert_eq!(stages[0].1, Health::Paused);
    assert!(
        stages[0].2.starts_with("paused by alice"),
        "{:?}",
        stages[0]
    );

    pause
        .act(&format!("{node}/send"), Act::Resume, "alice")
        .expect("resumed");
    assert_eq!(
        pause.over(&format!("{node}/send/Out"), fine()).0,
        Health::Fine
    );
    assert!(pause.stages().is_empty());
}
