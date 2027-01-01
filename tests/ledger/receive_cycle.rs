//! The receive path the tests carry Streams through, into the Ledger: the
//! one a child runs until it is killed, one Stream after another, each
//! whose receive cycle completed said, and the one a Stream far larger than
//! a chunk is carried through.

use std::io::Cursor;
use std::sync::Arc;

use context::{Minimum, Required};
use expression::Expression;
use identity::authenticate::mechanism;
use identity::authenticate::{Acceptance, Authenticator};
use identity::authorize::Authorizer;
use message::XmipMessageTreatment;
use persist::storage::XmipStorage;
use receive::ReceivedStream;
use route::{Gathering, Subscriber, Subscription};
use xaudit::program_audit::ProgramAudit;
use xcore::{SystemClock, UuidV7Generator};
use xmip_core_runtime::budget::{Lane, NodeBudget};
use xmip_core_runtime::configured_subscription::ConfiguredSubscription;
use xmip_core_runtime::fixture::{Always, Open};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::{Carried, ReceiveCycle, Runtime, carry};
use xmip_core_runtime::outcome::Arrived;
use xmip_core_runtime::parties::Parties;
use xmip_core_runtime::pickup::Pickup;
use xmip_core_runtime::receiving::ReceiveGate;
use xmip_core_runtime::send_step::SendStep;
use xmip_core_runtime::sending::Sends;
use xmip_core_runtime::tuning::Tuning;
use xmip_core_runtime::work_step::{Running, WorkStep};

use super::say;

/// The node the receive path runs on: the test cluster's receiving node,
/// `xmip:///<cluster>/node/<node>`.
pub(crate) fn node() -> String {
    let cluster = configure::fixture::test_cluster();
    format!(
        "{}/node/{}",
        cluster.scope(),
        cluster.with_role("receiving").name
    )
}

/// A receive path over `storage`, writing Streams in chunks of `chunk`,
/// with one Subscription, `onward`, matching everything to a Send Port this
/// node has no Location for — so nothing departs — its Runtime, its pickup
/// and its Receive Location's gate handed to `run`.
pub(crate) fn on_runtime<T>(
    storage: &Arc<dyn XmipStorage>,
    chunk: usize,
    run: impl FnOnce(&Runtime<'_>, &Pickup, &ReceiveGate) -> T,
) -> T {
    let subscriptions = [subscription(
        "onward",
        "stream.transport.mechanism == \"circumstance\"",
    )];
    on_runtime_with(storage, chunk, &subscriptions, run)
}

/// A Subscription called `name`, by `filter`, leading to a Send Port this
/// node has no Location for.
pub(crate) fn subscription(name: &str, filter: &str) -> Subscription {
    Subscription::new(
        name,
        Subscriber::SendPort("Out".to_string()),
        Expression::parse(filter).expect("compiles"),
    )
}

/// [`on_runtime`]'s receive path, routing by `subscriptions` instead.
pub(crate) fn on_runtime_with<T>(
    storage: &Arc<dyn XmipStorage>,
    chunk: usize,
    subscriptions: &[Subscription],
    run: impl FnOnce(&Runtime<'_>, &Pickup, &ReceiveGate) -> T,
) -> T {
    let sender = Sender {
        sends: Sends::default(),
        tuning: Tuning::default(),
        node: node(),
        audit: None,
    };
    on_node(storage, (chunk, subscriptions), sender, run)
}

/// What a test node sends with: its Send Locations, Send Ports and Send
/// Port Groups, its `[tuning]`, the node it is, and where its send step
/// audits.
pub(crate) struct Sender {
    pub sends: Sends,
    pub tuning: Tuning,
    pub node: String,
    pub audit: Option<ProgramAudit>,
}

/// [`on_runtime_with`]'s receive path, on a node sending as `sender`
/// says: what it publishes for its Send Ports it claims and hands to its
/// send step, which sends where the test dispatches it.
pub(crate) fn on_node<T>(
    storage: &Arc<dyn XmipStorage>,
    (chunk, subscriptions): (usize, &[Subscription]),
    sender: Sender,
    run: impl FnOnce(&Runtime<'_>, &Pickup, &ReceiveGate) -> T,
) -> T {
    // The send side's tests carry Streams side by side, as a Location whose
    // Correlation gives every Stream a key of its own does: its gate
    // holds no sequence. A Location's own sequence is `work_process.rs`'s.
    on_working_node(
        storage,
        (chunk, subscriptions),
        (sender, Vec::new()),
        |r, p, g| {
            let mut opened = g.clone();
            opened.points.clear();
            run(r, p, &opened)
        },
    )
}

/// [`on_node`]'s receive path, on a node that also runs `running`, the
/// Work Processes its work step takes turns of.
pub(crate) fn on_working_node<T>(
    storage: &Arc<dyn XmipStorage>,
    (chunk, subscriptions): (usize, &[Subscription]),
    (sender, running): (Sender, Vec<Running>),
    run: impl FnOnce(&Runtime<'_>, &Pickup, &ReceiveGate) -> T,
) -> T {
    let circumstance = Always::circumstance();
    let authenticators: [&dyn Authenticator; 1] = [&circumstance];
    let policies: [&dyn Authorizer; 1] = [&Open];
    let gathering = Gathering::of(&[], subscriptions);
    let parties = Parties::default();
    let Sender {
        sends,
        tuning,
        node,
        audit,
    } = sender;
    let step = SendStep::new(
        (&configure::fixture::test_cluster().scope(), &node),
        Arc::clone(storage),
        &tuning,
        (audit.clone(), Arc::new(SystemClock)),
    );
    let work = WorkStep::new(
        (&configure::fixture::test_cluster().scope(), &node),
        Arc::clone(storage),
        tuning.work(),
        None,
        running,
    );
    let origin = xaudit::origin::Origin::here("ledger-test");
    let runtime = Runtime {
        ids: &UuidV7Generator,
        authenticators: &authenticators,
        parties: &parties,
        subscriptions,
        gathering: &gathering,
        treatment: XmipMessageTreatment::default(),
        sends: &sends,
        send: &step,
        work: &work,
        budget: &NodeBudget::of(&tuning),
        transport_identifiers: &[],
        stream_identifiers: &[],
        policies: &policies,
        clock: &SystemClock,
        storage,
        chunk,
        origin: &origin,
    };
    // A Subscription to a Send Port Group reaches the Ports the node's
    // Group declares, as one drawn in an Application does.
    let configured = subscriptions
        .iter()
        .cloned()
        .map(|subscription| {
            let mut configured = ConfiguredSubscription::unfiled(subscription);
            if let Subscriber::SendGroup(group) = &configured.subscription.destination {
                configured.ports = sends
                    .groups
                    .iter()
                    .find(|declared| &declared.name == group)
                    .map_or_default(|declared| declared.send_ports.clone());
            }
            configured
        })
        .collect();
    let pickup = Pickup::open(&node, configured, Arc::clone(storage), audit).expect("opened");
    // A drop folder's circumstance is claimed, so the Location takes claimed
    // at the transport, as a configured one writes `accept.transport`; its
    // ceiling the node's, as the node's start gives it.
    let gate = ReceiveGate {
        ceiling: runtime.budget.ceiling,
        ..ReceiveGate::new(
            "In",
            Acceptance::closed().accepting(&mechanism::circumstance()),
        )
        .taking(Minimum {
            transport: Required::Claimed,
            ..Minimum::default()
        })
    };
    run(&runtime, &pickup, &gate)
}

/// [`receiving`]'s receive path at a Location that takes large Messages,
/// routing everything to a Send Port that takes them too and that this
/// node has no Location for (`allow_large_message`; open problem 256).
pub(crate) fn receiving_large<T>(
    storage: &Arc<dyn XmipStorage>,
    chunk: usize,
    run: impl FnOnce(&dyn Fn(ReceivedStream) -> Carried) -> T,
) -> T {
    let subscriptions = [subscription(
        "onward",
        "stream.transport.mechanism == \"circumstance\"",
    )];
    let sender = Sender {
        sends: Sends {
            ports: vec![super::sending::port("Out", |port| {
                port.allow_large_message = true;
            })],
            ..Sends::default()
        },
        tuning: Tuning::default(),
        node: node(),
        audit: None,
    };
    on_node(
        storage,
        (chunk, &subscriptions),
        sender,
        |runtime, pickup, gate| {
            let gate = ReceiveGate {
                lane: Lane::Large,
                ..gate.clone()
            };
            run(&|received| carry(runtime, pickup, &gate, received))
        },
    )
}

/// [`on_runtime`]'s receive path, as one call a Stream is carried by.
pub(crate) fn receiving<T>(
    storage: &Arc<dyn XmipStorage>,
    chunk: usize,
    run: impl FnOnce(&dyn Fn(ReceivedStream) -> Carried) -> T,
) -> T {
    on_runtime(storage, chunk, |runtime, pickup, gate| {
        run(&|received| carry(runtime, pickup, gate, received))
    })
}

/// Carry Streams through the receive path into `storage`, one after
/// another, saying each whose receive cycle completed: what a Receive
/// Location acknowledges.
pub(crate) fn receive_until_killed(storage: &Arc<dyn XmipStorage>) {
    receiving(storage, CHUNK, |carry| {
        for number in 0..1_000_000u64 {
            let body = Cursor::new(format!("order {number}").into_bytes());
            let carried = carry(ReceivedStream::new(body, "tcp://127.0.0.1:1"));
            assert_eq!(
                carried.cycle(),
                ReceiveCycle::Completed,
                "{:?}",
                carried.arrived
            );
            let Arrived::Routed { message, .. } = &carried.arrived else {
                panic!("routed: {:?}", carried.arrived);
            };
            let journeys: Vec<String> = carried
                .journeys
                .iter()
                .map(|journey| journey.journey_id().value().to_string())
                .collect();
            say(&format!(
                "received {number} {} {}",
                message.message_id().value(),
                journeys.join(",")
            ));
        }
    });
}
