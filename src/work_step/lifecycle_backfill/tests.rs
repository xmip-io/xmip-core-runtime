use super::ownership;
use persist::storage::{HopRecord, Step};

#[test]
fn a_shared_node_name_cannot_move_a_legacy_instance_into_another_configuration() {
    let mut hop = HopRecord {
        hop: 1,
        message: 2,
        journey: Some(3),
        step: Step::WorkProcessed,
        node: "xmip:///first/node/shared".to_string(),
        definition: "Orders".to_string(),
        port: String::new(),
        at_unix_nanos: 4,
    };
    assert_eq!(ownership(&hop, 3, "xmip:///first", "Orders"), Some(true));
    assert_eq!(ownership(&hop, 3, "xmip:///second", "Orders"), Some(false));
    assert_eq!(ownership(&hop, 99, "xmip:///first", "Orders"), None);
    assert_eq!(ownership(&hop, 3, "xmip:///first", "Other"), None);
    hop.step = Step::Sent;
    assert_eq!(ownership(&hop, 3, "xmip:///first", "Orders"), None);
    hop.step = Step::WorkProcessed;
    hop.node = "xmip:///first".to_string();
    assert_eq!(ownership(&hop, 3, "xmip:///first", "Orders"), None);
}
