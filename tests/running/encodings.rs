//! The encoding a Message's text arrives in and leaves in, on a running
//! node (ADR-0038, amendment 2026-12-29): what no step reads leaves byte for
//! byte as it came, a step reads UTF-8 whatever came, and the far end is
//! sent the encoding its Send Location says, else the one that arrived.

use file::temporary::Folder;
use net::fixture::unheld;
use tcp::TcpTransport;
use xmip_core_runtime::fixture::started;
use xmip_core_runtime::outcome::Outcomes;

use super::node::{deliver, linked, node, node_sending, path_text, written};

/// The Application's lists its Ports and Locations attach of.
const STEPS: &str = r#"
[[xmip_applications.transformations]]
name = "ToJson"
module = "xmip"
unit = "Convert"
settings = { from = "xml", to = "json" }

[[xmip_applications.debatches]]
name = "Orders"
module = "xmip"
unit = "Debatch"
settings = { delimiter = "|", max_records = 8, max_record_bytes = 512 }
"#;

/// `design` with `keys` added to the binding of the Location at `address`.
fn bound(design: &str, address: &str, keys: &str) -> String {
    let own = format!("address = \"tcp://{address}\"\n");
    assert!(design.contains(&own), "{design}");
    design.replace(&own, &format!("{own}{keys}\n"))
}

/// What reaches the far end of each of `sent`, and how it went, on a node
/// whose design is `design` of its receiving and its far address.
fn carried(
    name: &str,
    design: impl Fn(&str, &str) -> String,
    sent: &[&[u8]],
    arriving: usize,
) -> (Vec<Vec<u8>>, Outcomes) {
    let folder = Folder::new(name);
    let far = TcpTransport::loopback();
    let (listener, target) = far.bind().expect("destination");
    let receive = unheld().to_string();
    let path = written(&folder, &design(&receive, &target));
    let running = started(path_text(&path), || linked(&path)).expect("start");
    let sender = TcpTransport::loopback();
    for payload in sent {
        deliver(&sender, &receive, payload);
    }
    let mut arrived = Vec::new();
    while arrived.len() < arriving {
        // What did not come is told by how it went, which the test compares.
        let Ok(one) = far.accept_one(&listener) else {
            break;
        };
        arrived.push(one.taken().expect("read").bytes);
    }
    (arrived, running.stop())
}

/// A declaration that calls its encoding by a label a translation would
/// have written anew.
const LATIN: &[u8] = b"<?xml version='1.0'  encoding = 'latin1' ?><a><b>caf\xe9</b></a>";

#[test]
fn what_no_step_reads_leaves_byte_for_byte_as_it_came() {
    let sixteen = b"\xFE\xFF\0<\0a\0>\0\xe9\0<\0/\0a\0>";
    let binary: Vec<u8> = (0..=u8::MAX).rev().collect();
    let sent: [&[u8]; 4] = [LATIN, sixteen, &binary, "caf\u{e9}".as_bytes()];
    for (at, payload) in sent.into_iter().enumerate() {
        let name = format!("runtime-encodings-through-{at}");
        let (arrived, outcomes) = carried(&name, node, &[payload], 1);
        assert_eq!(arrived, [payload], "{outcomes:?}");
    }
}

#[test]
fn a_send_location_says_the_encoding_text_leaves_in() {
    let design =
        |receive: &str, far: &str| bound(&node(receive, far), far, "encoding = \"UTF-16LE\"");
    let (arrived, _) = carried("runtime-encodings-said", design, &[LATIN], 1);
    let text = "\u{feff}<?xml version='1.0'  encoding = 'UTF-16' ?><a><b>caf\u{e9}</b></a>";
    let expected: Vec<u8> = text.encode_utf16().flat_map(u16::to_le_bytes).collect();
    assert_eq!(arrived, [expected]);
}

#[test]
fn a_send_port_and_its_group_say_it_where_the_send_location_does_not() {
    /// `Out` reached through the Group `Everyone`, `port` on the one and
    /// `group` on the other.
    fn design(receive: &str, far: &str, port: &str, group: &str) -> String {
        let group = format!(
            "\n[[xmip_applications.send_port_groups]]\nname = \"Everyone\"\n\
             send_ports = [\"Out\"]\n{group}\n"
        );
        let to = "destination = { send-port = \"Out\" }";
        let design = node_sending(receive, far, port) + &group;
        assert!(design.contains(to), "{design}");
        design.replace(to, "destination = { send-group = \"Everyone\" }")
    }
    let latin = "encoding = \"ISO-8859-1\"";
    let utf16 = "encoding = \"UTF-16LE\"";
    let text = "caf\u{e9}".as_bytes();
    let grouped = |receive: &str, far: &str| design(receive, far, "", latin);
    let (arrived, _) = carried("runtime-encodings-group", grouped, &[text], 1);
    assert_eq!(arrived, [b"caf\xe9"]);
    let ported = |receive: &str, far: &str| design(receive, far, latin, utf16);
    let (arrived, _) = carried("runtime-encodings-port", ported, &[text], 1);
    assert_eq!(arrived, [b"caf\xe9"]);
}

#[test]
fn a_receive_location_says_the_encoding_of_text_that_says_none() {
    let design = |receive: &str, far: &str| {
        let said = bound(&node(receive, far), receive, "encoding = \"windows-1252\"");
        bound(&said, far, "encoding = \"UTF-8\"")
    };
    let (arrived, _) = carried("runtime-encodings-flat", design, &[b"5 \x80"], 1);
    assert_eq!(arrived, ["5 \u{20ac}".as_bytes()]);
}

#[test]
fn a_step_reads_what_came_and_the_far_end_is_sent_the_encoding_that_came() {
    let design = |receive: &str, far: &str| {
        let steps = node_sending(receive, far, "transform = \"ToJson\"");
        steps.replace("depth = \"light\"", "depth = \"context\"") + STEPS
    };
    let (arrived, outcomes) = carried("runtime-encodings-step", design, &[LATIN], 1);
    let text = String::from_utf8(arrived[0].clone()).expect_err("not UTF-8");
    assert!(
        text.as_bytes().windows(4).any(|word| word == b"caf\xe9"),
        "{text:?} {outcomes:?}"
    );
}

#[test]
fn the_records_of_a_batch_leave_in_the_encoding_the_batch_came_in() {
    let design = |receive: &str, far: &str| {
        let depths = node(receive, far).replace(
            "depth = \"light\"",
            "depth = \"context\"\ndebatch = \"Orders\"",
        );
        bound(&depths, receive, "encoding = \"UTF-16BE\"") + STEPS
    };
    let text = "caf\u{e9}|th\u{e9}";
    let batch: Vec<u8> = text.encode_utf16().flat_map(u16::to_be_bytes).collect();
    let (arrived, outcomes) = carried("runtime-encodings-batch", design, &[&batch], 2);
    let mut arrived: Vec<_> = arrived.iter().map(|one| unmarked(one).to_vec()).collect();
    let expected = ["caf\u{e9}", "th\u{e9}"].map(|record| {
        let written: Vec<u8> = record.encode_utf16().flat_map(u16::to_be_bytes).collect();
        written
    });
    arrived.sort();
    assert_eq!(arrived, expected, "{outcomes:?}");
}

/// `bytes` past the byte order mark a translation into UTF-16 writes.
fn unmarked(bytes: &[u8]) -> &[u8] {
    bytes.strip_prefix(b"\xFE\xFF").unwrap_or(bytes)
}

#[test]
fn a_character_the_far_end_cannot_be_sent_fails_the_send_before_a_byte_leaves() {
    let design =
        |receive: &str, far: &str| bound(&node(receive, far), far, "encoding = \"ISO-8859-1\"");
    let euro = "5 \u{20ac}".as_bytes();
    let (_, outcomes) = carried("runtime-encodings-unwritable", design, &[euro], 0);
    assert_eq!((outcomes.sent, outcomes.not_sent), (0, 1), "{outcomes:?}");
}
#[test]
fn an_encoding_nobody_knows_or_said_twice_is_refused_before_listening() {
    const CODED: &str = r#"
[[preparation_steps]]
name = "Charset"
module = "xmip"
unit = "CharacterEncoding"
settings = { encoding = "ISO-8859-1" }
"#;
    let (receive, far) = (unheld().to_string(), unheld().to_string());
    let sound = node(&receive, &far) + CODED;
    let twice = "encoding = \"UTF-8\"\nprepare = [\"Charset\"]";
    for (address, keys, why) in [
        (&receive, "encoding = \"klingon\"", "klingon"),
        (&far, "encoding = \"klingon\"", "klingon"),
        (&receive, twice, "give only one of them"),
        (&far, twice, "give only one of them"),
    ] {
        let folder = Folder::new("runtime-encodings-refused");
        let path = written(&folder, &bound(&sound, address, keys));
        let refused = started(path_text(&path), || linked(&path)).expect_err("must refuse");
        assert!(
            refused.problems.iter().any(|told| told.contains(why)),
            "{keys}: {refused:?}"
        );
    }
}
