//! An acknowledged Stream goes straight to Send. Kill the process with
//! its Journey queued or mid-send and reopen its encrypted Ledger elsewhere.
use configure::{OnFailure, SendPortGroup};
use journey::{XmipJourney, XmipJourneyState};
use persist::storage::XmipStorage;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use xcore::XmipJourneyId;
use xcore::lock::Locked;
use xmip_core_runtime::fixture::{Answer, FarEnd};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{ReceiveCycle, carry};
use xmip_core_runtime::sequence::{Point, PointKind};
use xmip_core_runtime::work_step::{KeyWord, ResolvedSet};

use super::child_process::{ChildProcess, held_until_killed};
use super::receive_cycle::{Sender, node, on_node};
use super::send_group::to_both;
use super::sending::{
    dispatching, journey, onward, order, out, port, sender, senders, taking, waiting_in,
};
use super::{STARTED, directory, say, test_node};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Route {
    Single,
    Group,
    Sequenced,
}

impl Route {
    fn rules(self) -> [route::Subscription; 1] {
        if self == Self::Single {
            onward()
        } else {
            to_both()
        }
    }

    pub(super) fn sending(self, at: String, first: FarEnd, second: FarEnd) -> Sender {
        if self == Self::Single {
            return sender(at, first, out(|_| {}));
        }
        let group = SendPortGroup {
            name: "Both".into(),
            send_ports: vec!["Out".into(), "Archive".into()],
            correlation: (self == Self::Sequenced).then(|| "PerGroup".into()),
            party: None,
            encoding: None,
        };
        let mut sending = senders(
            at,
            vec![(first, out(|_| {})), (second, port("Archive", |_| {}))],
            vec![group],
        );
        if self == Self::Sequenced {
            sending.sends.points.push(Point {
                kind: PointKind::SendPortGroup,
                name: "Both".into(),
                set: ResolvedSet {
                    name: "PerGroup".into(),
                    keys: vec![KeyWord::SendPortGroup],
                },
                on_failure: OnFailure::Block,
            });
        }
        sending
    }
}

fn interrupted(reached: &Arc<AtomicBool>) -> Answer {
    let reached = Arc::clone(reached);
    Box::new(move |stream| {
        if stream == b"order 7" {
            reached.store(true, Ordering::Release);
        }
        held_until_killed()
    })
}

pub(super) fn publish(storage: &Arc<dyn XmipStorage>, route: Route, mid_send: bool) {
    let single = route == Route::Single;
    let reached = Arc::new(AtomicBool::new(false));
    let (first, received) = FarEnd::answering(if single {
        interrupted(&reached)
    } else {
        taking()
    });
    let (second, _) = FarEnd::answering(interrupted(&reached));
    let keys = if single { first.keys() } else { second.keys() };
    let sending = route.sending(node(), first, second);
    on_node(
        storage,
        (CHUNK, &route.rules()),
        sending,
        |runtime, pickup, gate| {
            let result = carry(runtime, pickup, gate, order(7));
            assert_eq!(result.cycle(), ReceiveCycle::Completed);
            assert_eq!(result.journeys.len(), if single { 1 } else { 2 });
            for item in &result.journeys {
                let id = item.journey_id();
                let port = item.send_port.as_deref().expect("destination");
                assert_eq!(waiting_in(runtime, port), [id]);
                say(&format!("{port} {}", id.value()));
            }
            say(&format!("references {}", references(&result.journeys[0])));
            if !mid_send {
                held_until_killed()
            }
            dispatching(runtime, |told| {
                if !single {
                    told.wait_for(result.journeys[0].journey_id(), "completed");
                    assert_eq!(*received.locked(), [b"order 7".to_vec()]);
                }
                super::sending::until(|| reached.load(Ordering::Acquire), "Stream bytes at peer");
                say(&format!("key {}", keys.locked()[0]));
                held_until_killed()
            });
        },
    );
}

fn references(item: &XmipJourney) -> String {
    let [held] = item.messages() else {
        panic!("one generation")
    };
    format!("{} {}", held.message_id, held.stream_id)
}

fn sending_node() -> String {
    let cluster = configure::fixture::test_cluster();
    format!(
        "{}/node/{}",
        cluster.scope(),
        cluster.with_role("sending").name
    )
}

fn verify(scenario: &str, route: Route, mid_send: bool) {
    let place = directory(scenario);
    let child = ChildProcess::start(scenario, &place);
    let expected = interrupted_at(child, route, mid_send);
    finish(|| test_node(&place), route, mid_send, expected);
}

pub(super) struct Expected {
    members: Vec<(&'static str, XmipJourneyId)>,
    links: String,
}

pub(super) fn interrupted_at(child: ChildProcess, route: Route, mid_send: bool) -> Expected {
    let expected = pending(&child, route, mid_send);
    child.killed();
    expected
}

pub(super) fn pending(child: &ChildProcess, route: Route, mid_send: bool) -> Expected {
    let read = |port| XmipJourneyId::new(child.heard(port, STARTED).parse().expect("Journey ID"));
    let first = read("Out ");
    let mut members = vec![("Out", first)];
    if route != Route::Single {
        let second = read("Archive ");
        assert_ne!(first, second);
        members.push(("Archive", second));
    }
    let links = child.heard("references ", STARTED);
    if mid_send {
        let expected = members.last().expect("pending port").1.to_string();
        let key = child.heard("key ", STARTED);
        assert_eq!(key, expected);
    }
    Expected { members, links }
}

pub(super) fn finish(
    connect: impl Fn() -> Arc<dyn XmipStorage>,
    route: Route,
    mid_send: bool,
    expected: Expected,
) {
    let Expected { members, links } = expected;
    let first = members[0].1;
    let storage = connect();
    let completed = mid_send && route != Route::Single;
    let (primary, out_bytes) = FarEnd::answering(taking());
    let (archive, archive_bytes) = FarEnd::answering(taking());
    let keys = [primary.keys(), archive.keys()];
    let at = sending_node();
    assert_ne!(at, node());
    let sending = route.sending(at, primary, archive);
    let pending = &members[usize::from(completed)..];
    on_node(
        &storage,
        (CHUNK, &route.rules()),
        sending,
        |runtime, _, _| {
            if completed {
                assert_eq!(
                    journey(storage.as_ref(), first).state,
                    XmipJourneyState::Completed
                );
                assert_eq!(waiting_in(runtime, "Out"), [] as [XmipJourneyId; 0]);
            }
            for &(port, id) in pending {
                assert_eq!(waiting_in(runtime, port), [id]);
            }
            dispatching(runtime, |told| {
                for &(_, id) in pending {
                    told.wait_for(id, "completed");
                }
            });
            for &(port, _) in &members {
                assert_eq!(waiting_in(runtime, port), [] as [XmipJourneyId; 0]);
            }
        },
    );
    drop(storage);
    let reopened = connect();
    for (index, (&(port, id), bytes)) in members.iter().zip([out_bytes, archive_bytes]).enumerate()
    {
        if index == 0 && completed {
            assert_eq!(*keys[index].locked(), Vec::<String>::new());
            assert_eq!(*bytes.locked(), Vec::<Vec<u8>>::new());
        } else {
            assert_eq!(*keys[index].locked(), [id.to_string()]);
            assert_eq!(*bytes.locked(), [b"order 7".to_vec()]);
        }
        let item = journey(reopened.as_ref(), id);
        assert_eq!(item.state, XmipJourneyState::Completed);
        assert_eq!(item.send_port.as_deref(), Some(port));
        assert_eq!(references(&item), links);
        assert!(item.previous_journey_id().is_none());
        assert!(item.current_work_process.is_none());
        let cause = item.cause().expect("direct subscription");
        assert!(cause.work_process.is_none());
        assert_eq!(
            cause.subscription_id,
            if route == Route::Single {
                "onward"
            } else {
                "both"
            }
        );
        if route == Route::Sequenced {
            let group = item.group.expect("delivery");
            assert_eq!(group.name, "Both");
            assert_eq!(group.members, [first.value(), members[1].1.value()]);
        }
    }
}

#[test]
fn direct_port_recovers_before_send() {
    verify("direct-queued", Route::Single, false);
}
#[test]
fn direct_port_retries_an_unacknowledged_stream() {
    verify("direct-interrupted", Route::Single, true);
}
#[test]
fn group_recovers_every_queued_member() {
    verify("group-queued", Route::Group, false);
}
#[test]
fn group_recovers_only_the_unfinished_member() {
    verify("group-interrupted", Route::Group, true);
}
#[test]
fn correlated_group_recovers_only_the_unfinished_member() {
    verify("group-sequenced", Route::Sequenced, true);
}
