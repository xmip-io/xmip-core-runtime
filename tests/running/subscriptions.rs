//! Confirm a paused Subscription holds work until a running node resumes it.
use super::*;

#[test]
fn a_paused_subscription_holds_at_the_node_and_its_resume_sends_what_it_held_in_order() {
    let far = TcpTransport::loopback();
    let (listener, far_address) = far.bind().expect("the far end binds");
    let receive = unheld().to_string();
    // In order: a Send Port naming a set keyed by itself keeps it, one
    // Message at a time (`xmip_core_runtime::sequence`).
    let sequential = "correlation = \"InOrder\"";
    let configured = format!(
        "{}\n[[correlations]]\nname = \"InOrder\"\nkeys = [\"send-port\"]\n",
        node_sending(&receive, &far_address, sequential)
    );
    let folder = Folder::new("runtime-running-paused");
    let path = written(&folder, &configured);
    let running = started(path_text(&path), || linked(&path)).expect("the node starts");
    deliver(&TcpTransport::loopback(), &receive, b"before the pause");
    far.accept_one(&listener)
        .expect("it reaches the far end")
        .taken()
        .expect("read whole");

    let pickup = running.pickup();
    assert_eq!(pickup.node(), first().1);
    let standing = &pickup.standing()[0];
    assert_eq!(standing.name, "onward");
    assert_eq!(standing.application, "Loopback");
    assert!(standing.file.ends_with("node.xmip"));
    assert!(
        standing
            .configuration
            .starts_with("[[xmip_applications.subscriptions]]")
    );
    pickup
        .act("onward", action::Act::Pause, "alice")
        .expect("paused");
    // Each held before the next is sent: TCP's connections arrive in no
    // order of their own (`Arrivals::Unordered`), so the order held is
    // the order the receive cycles finished.
    for n in 1..=3 {
        deliver(
            &TcpTransport::loopback(),
            &receive,
            format!("held {n}").as_bytes(),
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while pickup.standing()[0].held < n && Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert_eq!(pickup.standing()[0].held, n, "held, not sent");
    }

    pickup
        .act("onward", action::Act::Resume, "alice")
        .expect("resumed");
    for n in 1..=3 {
        let arrived = far
            .accept_one(&listener)
            .expect("it reaches the far end")
            .taken()
            .expect("read whole");
        assert_eq!(
            arrived.bytes,
            format!("held {n}").as_bytes(),
            "oldest first"
        );
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while pickup.standing()[0].held > 0 && Instant::now() < deadline {
        std::thread::yield_now();
    }
    let outcomes = running.stop();
    assert_eq!((outcomes.held, outcomes.sent), (3, 4), "{outcomes:?}");
}
