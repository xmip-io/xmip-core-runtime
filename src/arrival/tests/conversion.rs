//! Only accountable originals and published outputs survive conversion.
use super::*;
use crate::message_path::{ReceiveCycle, carry, carry_record};

#[test]
fn conversion_preserves_accountable_originals_and_releases_intermediates_and_replays() {
    let ids = Counter::default();
    let proves = Always(mechanism::mutual_tls(), Verified::Proven);
    let auth: [&dyn Authenticator; 1] = [&proves];
    let parties = registry();
    let allow: [&dyn Authorizer; 1] = [&Open];
    let clock = Fixed(NOW);
    let subscriptions = subscribed_to_party_x();
    let sends = sends(Recording::ok());
    let mut engine = runtime(
        &ids,
        &auth,
        &parties,
        &subscriptions,
        &sends,
        &allow,
        &clock,
    );
    engine.chunk = 2;
    let doc = configure::parse_toml(CONTRACT_NODE).expect("node");
    let app = configure::parse_application(
        r#"
name="Shop"
[[receive_ports]]
name="Orders"
[[receive_locations]]
name="party-x"
receive_port="Orders"
depth="context"
prepare=["Decode"]
transform="ToJson"
[[preparation_steps]]
name="Decode"
module="xmip"
unit="TransferEncoding"
[[transformations]]
name="ToJson"
module="xmip"
unit="Convert"
settings={from="xml",to="json"}
"#,
    )
    .expect("design");
    let mut gate = location();
    gate.contracts = crate::receiving::Contracts::open(
        (&doc.receive_locations[0], configure::step::Steps::default()),
        app.receive_levels("party-x")
            .map(|levels| (levels, configure::step::Steps::of_application(&app))),
        gate.lane,
        &crate::linked::Linked::default(),
    )
    .expect("opened");
    let configured = subscriptions
        .iter()
        .cloned()
        .map(crate::configured_subscription::ConfiguredSubscription::unfiled)
        .collect();
    let pickup = crate::pickup::Pickup::open(
        "RX",
        configured,
        std::sync::Arc::clone(engine.storage),
        None,
    )
    .expect("opened");
    let good = "PE9yZGVyPjxDdXN0b21lcj5BPC9DdXN0b21lcj48Q29weT5YPC9Db3B5PjwvT3JkZXI+";
    let mut survivors = Vec::new();
    for (text, identified, expected) in [
        (good, true, 1),
        (good, true, 0),
        ("YWJjZA==", true, 0),
        (good, false, 1),
    ] {
        let original = XmipStreamId::new(u128::from(ids.0.load(Ordering::Relaxed)) + 1);
        let body = ReceivedStream::new(
            std::io::Cursor::new(text.as_bytes().to_vec()),
            "https://xmip.example/in/party-x",
        )
        .presenting(Presented::passed(
            mechanism::mutual_tls(),
            "CN=party-x.example",
        ));
        let result = if identified {
            carry_record(&engine, &pickup, &gate, body, [12; 32])
        } else {
            carry(&engine, &pickup, &gate, body)
        };
        if text == good {
            assert_eq!(
                result.cycle(),
                ReceiveCycle::Completed,
                "{:?}",
                result.arrived
            );
        } else {
            assert!(matches!(result.arrived, Arrived::Refused { .. }));
        }
        assert_eq!(result.journeys.len(), expected);
        // The authorized original is retained even on validation failure.
        // A replay of an already accepted input gets no second copy.
        if expected > 0 || text != good {
            survivors.push(original);
        }
        if expected > 0 {
            let Arrived::Routed { work, .. } = result.arrived else {
                panic!("missing route")
            };
            survivors.push(work.message.sections()[0].stream.id());
        }
        for number in 1..=ids.0.load(Ordering::Relaxed) {
            let id = XmipStreamId::new(u128::from(number));
            assert_eq!(
                engine.storage.read_stream(id).expect("stream").is_some(),
                survivors.contains(&id)
            );
            assert_eq!(
                engine.storage.read_chunk(id, 0).expect("chunk").is_some(),
                survivors.contains(&id)
            );
        }
    }
}
