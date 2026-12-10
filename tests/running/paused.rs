//! A scope an operator paused on a running node takes no new work until it
//! is resumed (ADR-0027 clause 5; ADR-0014, amendment 2026-12-09): its send
//! stage paused, what arrives is taken and kept in its Send Port's queue,
//! sent nowhere, and the stage is published Paused saying who paused it;
//! resumed, what waited is sent at once.

use std::time::Duration;

use action::{Act, STAGE};
use file::temporary::Folder;
use net::fixture::unheld;
use observe::Health;
use tcp::TcpTransport;
use transport::Configured;
use xmip_core_runtime::fixture::started;

use crate::node::{deliver, first, linked, node, path_text, written};

/// How long the far end is watched for what a paused Send Port must not
/// send: many times one send on this machine, so a send the pause let
/// through is seen.
const WATCHED: Duration = Duration::from_millis(300);

#[test]
fn a_paused_send_stage_takes_no_new_work_and_its_resume_sends_what_waited() {
    let far = TcpTransport::loopback();
    let (listener, far_address) = far.bind().expect("the far end binds");
    let receive = unheld().to_string();
    let folder = Folder::new("runtime-running-scope-paused");
    let path = written(&folder, &node(&receive, &far_address));
    let running = started(path_text(&path), || linked(&path)).expect("the node starts");
    let (_, scope) = first();
    let (send, port) = (format!("{scope}/SendPort"), format!("{scope}/SendPort/Out"));

    let said = running
        .pause()
        .act(&STAGE, &send, Act::Pause, "alice")
        .expect("paused");
    assert!(said.contains("takes no new work"), "{said}");
    deliver(&TcpTransport::loopback(), &receive, b"while paused");
    let watched = TcpTransport::new("127.0.0.1:0").timing_out_after(WATCHED);
    assert!(
        watched.accept_one(&listener).is_err(),
        "a paused Send Port sent"
    );
    let published = running.snapshot().health(&send);
    let paused = |at: &dyn Fn(&str) -> bool| {
        published.iter().any(|record| {
            at(&record.scope)
                && record.health == Health::Paused
                && record.evidence.contains("alice")
        })
    };
    assert!(paused(&|at| at == send), "the stage: {published:?}");
    assert!(
        paused(&|at| at.starts_with(&port)),
        "its Send Port: {published:?}"
    );

    let said = running
        .pause()
        .act(&STAGE, &send, Act::Resume, "alice")
        .expect("resumed");
    assert!(said.contains("takes work again"), "{said}");
    let arrived = far
        .accept_one(&listener)
        .expect("it reaches the far end")
        .taken()
        .expect("read whole");
    assert_eq!(arrived.bytes, b"while paused");
    let outcomes = running.stop();
    assert_eq!(outcomes.sent, 1, "{outcomes:?}");
}
