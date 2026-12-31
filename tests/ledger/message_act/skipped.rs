//! Resume after Skip must work with and without the first sender's memory.

use std::path::Path;

use super::*;

fn fail(place: &Path) -> XmipJourneyId {
    let storage = crate::test_node(place);
    let (far, _) = FarEnd::answering(broken_for(1, &Arc::new(AtomicBool::new(false))));
    let sending = sender(node(), far, out(in_order(OnFailure::Skip)));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                told.wait_for(id, "failed");
                id
            })
            .0
        },
    )
}

pub(crate) fn fail_in_child(place: &Path) -> ! {
    let id = fail(place);
    crate::say(&format!("skipped {id}"));
    crate::child_process::held_until_killed()
}

#[test]
fn resume_rejoins_the_sequence_on_the_original_node() {
    let place = directory("skip-local");
    resume(&place, fail(&place), node());
}

#[test]
fn resume_rejoins_the_sequence_on_another_node() {
    let place = directory("skip-other");
    let child = crate::child_process::ChildProcess::start("skipped", &place);
    let id = child
        .heard("skipped ", crate::STARTED)
        .parse()
        .expect("Journey");
    child.killed();
    let cluster = configure::fixture::test_cluster();
    let other = if cluster.node_scope(1) == node() {
        cluster.node_scope(0)
    } else {
        cluster.node_scope(1)
    };
    assert_ne!(other, node());
    resume(&place, id, other);
}

fn resume(place: &Path, id: XmipJourneyId, name: String) {
    let storage = crate::test_node(place);
    let (entered, sending) = mpsc::channel();
    let (release, proceed) = mpsc::channel();
    let proceed = std::sync::Mutex::new(proceed);
    let (far, taken) = FarEnd::answering(Box::new(move |bytes| {
        if bytes == b"order 2" {
            entered.send(()).expect("entered");
            proceed
                .lock()
                .expect("gate")
                .recv_timeout(PATIENCE)
                .expect("released");
        }
        Ok(())
    }));
    let sender = sender(name, far, out(in_order(OnFailure::Skip)));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender,
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let second = carry(runtime, pickup, gate, order(2)).journeys[0].journey_id();
                sending.recv_timeout(PATIENCE).expect("second sending");
                runtime
                    .send
                    .act(&id.to_string(), Act::Resume, "alice")
                    .expect("resumed");
                let third = carry(runtime, pickup, gate, order(3)).journeys[0].journey_id();
                let resumed = journey(storage.as_ref(), id);
                let queue = resumed.sequences()[0].queue;
                let read = storage.read_held(queue, 0, 4).expect("sequence");
                let places: Vec<_> = read.held.iter().map(|held| held.hold.journey).collect();
                let ready = xmip_core_runtime::sequence::may_go(storage.as_ref(), &resumed);
                release.send(()).expect("released");
                assert_eq!(places, [second, id, third]);
                assert!(ready.expect("standing").is_none());
                told.wait_for(third, "completed");
                assert_eq!(took(&taken), ["order 2", "order 1", "order 3"]);
                assert_eq!(storage.read_held(queue, 0, 4).expect("empty").count, 0);
            });
        },
    );
}

#[test]
fn a_changed_sequence_cannot_silently_move_the_message() {
    let place = directory("skip-changed");
    let id = fail(&place);
    let storage = crate::test_node(&place);
    let (far, taken) = FarEnd::answering(Box::new(|_| Ok(())));
    let port = out(|port| port.correlation = Some("OtherSkipping".to_string()));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, port),
        |runtime, _, _| {
            dispatching(runtime, |_| {
                until(
                    || runtime.send.figures().contains_key("Out"),
                    "port registered",
                );
                let why = runtime
                    .send
                    .act(&id.to_string(), Act::Resume, "alice")
                    .expect_err("changed");
                assert!(why.contains("sequences"), "{why}");
                assert_eq!(
                    journey(storage.as_ref(), id).state(),
                    XmipJourneyState::Failed
                );
                runtime
                    .send
                    .act(&id.to_string(), Act::Dismiss, "alice")
                    .expect("dismissed");
                assert_eq!(waiting(runtime), [] as [XmipJourneyId; 0]);
                assert_eq!(took(&taken), [] as [String; 0]);
            });
        },
    );
}
