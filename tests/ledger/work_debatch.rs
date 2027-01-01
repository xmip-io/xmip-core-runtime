//! A Work Process's Debatch run from the Ledger through the one splitting
//! implementation the receive calls too (`xmip_core_runtime::split`;
//! ADR-0031, amendment 2026-10-22):
//!
//! - a Message carried in is split a record a line, each part published back
//!   through routing as a Message of its own, in the order of its records,
//!   carrying the context the Work Process gave it;
//! - a record the unit refuses throws `record-refused`, naming the record,
//!   which the design's error boundary catches.

use std::assert_matches;
use std::sync::Arc;

use expression::Expression;
use persist::storage::XmipStorage;
use process::{Compiled, DesignFormat, NoResources};
use process_bpmn::Bpmn;
use route::{Subscriber, Subscription};
use xmip_core_runtime::fixture::LinesUnits;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, carry};
use xmip_core_runtime::work_step::{Running, Turned, turn_due};

use super::receive_cycle::on_working_node;
use super::sending::memory;
use super::work_design::{client, from_client, published_to, sending_nothing};

/// The design: a Message marked, split a record a line, each part
/// published; a refused record caught and the Message published to
/// `Refused` instead.
const SPLITS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
    xmlns:xmip="urn:xmip:process:1" id="D" targetNamespace="urn:example:orders">
  <bpmn:error id="Refused" errorCode="record-refused"/>
  <bpmn:process id="Splits" isExecutable="true">
    <bpmn:startEvent id="Arrived"/>
    <bpmn:task id="Mark">
      <bpmn:dataOutputAssociation id="Marked">
        <bpmn:assignment><bpmn:from>"split"</bpmn:from><bpmn:to>message.Status</bpmn:to></bpmn:assignment>
      </bpmn:dataOutputAssociation>
    </bpmn:task>
    <bpmn:serviceTask id="Split">
      <bpmn:extensionElements><xmip:debatch module="Units" unit="Lines"/></bpmn:extensionElements>
    </bpmn:serviceTask>
    <bpmn:boundaryEvent id="Caught" attachedToRef="Split">
      <bpmn:errorEventDefinition errorRef="Refused"/>
    </bpmn:boundaryEvent>
    <bpmn:task id="Unsplit">
      <bpmn:dataOutputAssociation id="Unmarked">
        <bpmn:assignment><bpmn:from>"refused"</bpmn:from><bpmn:to>message.Status</bpmn:to></bpmn:assignment>
      </bpmn:dataOutputAssociation>
    </bpmn:task>
    <bpmn:sendTask id="Report"/>
    <bpmn:endEvent id="Done"/>
    <bpmn:endEvent id="Reported"/>
    <bpmn:sequenceFlow id="F1" sourceRef="Arrived" targetRef="Mark"/>
    <bpmn:sequenceFlow id="F2" sourceRef="Mark" targetRef="Split"/>
    <bpmn:sequenceFlow id="F3" sourceRef="Split" targetRef="Done"/>
    <bpmn:sequenceFlow id="F4" sourceRef="Caught" targetRef="Unsplit"/>
    <bpmn:sequenceFlow id="F5" sourceRef="Unsplit" targetRef="Report"/>
    <bpmn:sequenceFlow id="F6" sourceRef="Report" targetRef="Reported"/>
  </bpmn:process>
</bpmn:definitions>"#;

pub(super) fn splits(standard: bool) -> Running {
    let source = if standard {
        SPLITS.replace(
            r#"<xmip:debatch module="Units" unit="Lines"/>"#,
            r#"<xmip:debatch module="xmip" unit="Debatch">
        <xmip:setting name="delimiter" value="|"/>
        <xmip:setting name="max_records" value="12"/>
        <xmip:setting name="max_record_bytes" value="12"/>
        </xmip:debatch>"#,
        )
    } else {
        SPLITS.to_owned()
    };
    let program = Bpmn
        .compile(&source, &NoResources)
        .expect("the design compiles");
    let flow = Compiled::new(program).expect("the unit opens");
    let cluster = configure::fixture::test_cluster().scope();
    Running::new(
        (&cluster, "Splits"),
        Box::new(flow),
        &[],
        &[],
        if standard {
            Arc::new(xmip_core_runtime::work_step::StandardUnits)
        } else {
            Arc::new(LinesUnits)
        },
    )
    .expect("it runs")
}

pub(super) fn routes() -> Vec<Subscription> {
    let route = |name: &str, to: Subscriber, filter: &str| {
        Subscription::new(name, to, Expression::parse(filter).expect("compiles"))
    };
    vec![
        route(
            "work",
            Subscriber::WorkProcess("Splits".into()),
            &format!("{}.is_some() && message.Status.is_none()", client()),
        ),
        route(
            "lines",
            Subscriber::SendPort("Lines".into()),
            "message.Status == \"split\"",
        ),
        route(
            "refused",
            Subscriber::SendPort("Refused".into()),
            "message.Status == \"refused\"",
        ),
    ]
}

/// `text` carried in and its Work Process's turns taken.
fn carried_and_turned(storage: &Arc<dyn XmipStorage>, text: &str, standard: bool) {
    turned_with(storage, text, standard, None);
}

pub(super) fn turned_with(
    storage: &Arc<dyn XmipStorage>,
    text: &str,
    standard: bool,
    mode: Option<bool>,
) {
    let mut sender = sending_nothing();
    sender.tuning.debatch_persist = mode;
    on_working_node(
        storage,
        (CHUNK, &routes()),
        (sender, vec![splits(standard)]),
        |runtime, pickup, gate| {
            let carried = carry(runtime, pickup, gate, from_client("A", text));
            assert_eq!(
                carried.cycle(),
                ReceiveCycle::Completed,
                "{:?}",
                carried.arrived
            );
            let turned = turn_due(runtime, pickup);
            assert!(
                turned.iter().all(|turned| matches!(turned, Turned::Done)),
                "{turned:?}"
            );
        },
    );
}

#[test]
fn the_standard_debatch_runs_in_a_compiled_work_process() {
    for mode in [None, Some(false), Some(true)] {
        let storage = memory();
        turned_with(&storage, "one|two|three", true, mode);
        assert_eq!(
            published_to(&storage, "Lines"),
            vec![vec!["one"], vec!["two"], vec!["three"]]
        );
    }
}

#[test]
fn a_message_is_split_a_record_a_message_each_published_in_the_order_of_its_records() {
    let storage = memory();
    carried_and_turned(&storage, "one\ntwo\nthree\n", false);
    assert_eq!(
        published_to(&storage, "Lines"),
        vec![vec!["one"], vec!["two"], vec!["three"]]
    );
    assert_matches!(
        published_to(&storage, "Refused").as_slice(),
        [],
        "none refused"
    );
}

#[test]
fn an_unroutable_last_child_leaves_no_publishable_prefix() {
    for persist in [false, true] {
        let storage = memory();
        let mut sender = sending_nothing();
        sender.tuning.debatch_persist = Some(persist);
        let mut subscriptions = routes();
        subscriptions[1] = Subscription::new(
            "lines",
            Subscriber::SendPort("Lines".into()),
            Expression::parse("message.Status == \"split\" && message.debatch.position < 3")
                .expect("filter"),
        );
        on_working_node(
            &storage,
            (CHUNK, &subscriptions),
            (sender, vec![splits(true)]),
            |runtime, pickup, gate| {
                for (text, succeeds) in [("one|two|long", false), ("one|two", true)] {
                    let carried = carry(runtime, pickup, gate, from_client("A", text));
                    assert_eq!(
                        carried.cycle(),
                        ReceiveCycle::Completed,
                        "{:?}",
                        carried.arrived
                    );
                    let turns = turn_due(runtime, pickup);
                    if succeeds {
                        assert_matches!(turns.as_slice(), [Turned::Done]);
                    } else {
                        assert_matches!(
                            turns.as_slice(),
                            [Turned::Failed(why)] if why.contains("matched no Subscription")
                        );
                        assert_eq!(published_to(&storage, "Lines"), Vec::<Vec<String>>::new());
                        // Dismiss the failed Journey to release ordered input.
                        let failed = carried.journeys[0].journey_id().to_string();
                        assert!(runtime.work.holds(&failed));
                        runtime
                            .work
                            .act(&failed, action::Act::Dismiss, "operator")
                            .expect("dismiss failed input");
                    }
                    let lines = pickup
                        .standing()
                        .into_iter()
                        .find(|row| row.name == "lines")
                        .expect("lines");
                    assert_eq!(
                        (lines.picked_up, lines.payload_bytes),
                        if succeeds { (2, Some(6)) } else { (0, Some(0)) }
                    );
                }
            },
        );
        assert_eq!(
            published_to(&storage, "Lines"),
            vec![vec!["one"], vec!["two"]]
        );
    }
}

#[test]
fn one_debatch_larger_than_the_loop_guard_publishes_all_children() {
    let storage = memory();
    let text = "a\n".repeat(10_001);
    turned_with(&storage, &text, false, Some(true));
    let cluster = configure::fixture::test_cluster().scope();
    let queue = xmip_core_runtime::sending::queue(&cluster, &Subscriber::SendPort("Lines".into()));
    let output = storage.read_held(queue, 0, 1).expect("output count");
    assert_eq!(output.count, 10_001);
    assert_eq!(output.held.len(), 1);
    assert_eq!(published_to(&storage, "Refused"), Vec::<Vec<String>>::new());
}

#[test]
fn more_children_than_the_history_window_are_ordered_or_all_refused() {
    let children: Vec<_> = (0..96).map(|id| id.to_string()).collect();
    let text = children.join("\n");
    for persist in [false, true] {
        let storage = memory();
        turned_with(&storage, &text, false, Some(persist));
        assert_eq!(
            published_to(&storage, "Lines"),
            children
                .iter()
                .map(|line| vec![line.clone()])
                .collect::<Vec<_>>()
        );

        let storage = memory();
        let bad = format!("{text}\nbad!");
        turned_with(&storage, &bad, false, Some(persist));
        assert_eq!(published_to(&storage, "Lines"), Vec::<Vec<String>>::new());
        assert_eq!(published_to(&storage, "Refused"), vec![vec![bad]]);
    }
}

#[test]
fn refusals_before_and_between_valid_records_leave_no_child_in_either_mode() {
    let text = "bad!\none\nbad!\ntwo\n";
    for persist in [false, true] {
        let storage = memory();
        turned_with(&storage, text, false, Some(persist));
        assert_eq!(published_to(&storage, "Lines"), Vec::<Vec<String>>::new());
        assert_eq!(published_to(&storage, "Refused"), vec![vec![text]]);
    }
}

#[test]
fn a_record_the_unit_refuses_throws_record_refused_which_the_design_catches() {
    let storage = memory();
    carried_and_turned(&storage, "one\nbad!\nthree\n", false);
    assert!(
        published_to(&storage, "Lines").is_empty(),
        "no part is published once a record is refused"
    );
    assert_eq!(
        published_to(&storage, "Refused"),
        vec![vec!["one\nbad!\nthree\n"]]
    );
}
