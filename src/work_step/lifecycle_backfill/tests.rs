use super::ownership;
use persist::storage::{HopRecord, Step};

#[test]
fn a_shared_node_name_cannot_move_a_legacy_instance_into_another_configuration() {
    let fixture = configure::fixture::test_cluster();
    let first = fixture.scope();
    let second = format!("xmip:///{}", fixture.other());
    let mut hop = HopRecord {
        hop: 1,
        message: 2,
        journey: Some(3),
        step: Step::WorkProcessed,
        node: fixture.node_scope(0),
        definition: "Orders".to_string(),
        port: String::new(),
        at_unix_nanos: 4,
    };
    assert_eq!(ownership(&hop, 3, &first, "Orders"), Some(true));
    assert_eq!(ownership(&hop, 3, &second, "Orders"), Some(false));
    assert_eq!(ownership(&hop, 99, &first, "Orders"), None);
    assert_eq!(ownership(&hop, 3, &first, "Other"), None);
    hop.step = Step::Sent;
    assert_eq!(ownership(&hop, 3, &first, "Orders"), None);
    hop.step = Step::WorkProcessed;
    hop.node = first.clone();
    assert_eq!(ownership(&hop, 3, &first, "Orders"), None);
}
