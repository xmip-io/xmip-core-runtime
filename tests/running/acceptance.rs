//! Signed HTTP Receive Locations feeding a real TCP destination. Inspect
//! both the caller's result and the bytes delivered, then read Xmip Audit.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;

use audit_file::FileSink;
use file::temporary::Folder;
use net::fixture::unheld;
use tcp::TcpTransport;
use xaudit::program_audit::ProgramAudit;
use xmip_core_runtime::fixture::started;

use super::node::{linked, node, path_text, written};

fn post(address: &str, headers: &str, body: &[u8]) -> u16 {
    let mut client = TcpStream::connect(address).expect("connect");
    client
        .set_read_timeout(Some(transport::LOOPBACK_TIMEOUT))
        .expect("timeout");
    let length = body.len();
    write!(
        client,
        "POST /orders HTTP/1.1\r\nHost: localhost\r\n{headers}\
        Content-Length: {length}\r\nConnection: close\r\n\r\n"
    )
    .expect("post");
    client.write_all(body).expect("body");
    let mut status = String::new();
    BufReader::new(client)
        .read_line(&mut status)
        .expect("response");
    status
        .split_whitespace()
        .nth(1)
        .expect("status")
        .parse()
        .expect("code")
}

fn run(depth: &str, level: Option<&str>, invalid: &[(&str, &[u8])], valid: &[(&str, &[u8])]) {
    let folder = Folder::new("runtime-receive-acceptance");
    let far = TcpTransport::loopback();
    let (listener, target) = far.bind().expect("destination");
    let receive = unheld().to_string();
    let mut design = node(&receive, &target)
        .replacen("tcp://", "http://", 1)
        .replace("depth = \"light\"", &format!("depth = \"{depth}\""));
    if let Some(level) = level {
        let header = format!("[[xmip_applications.receive_{level}]]");
        design = design.replace(&header, &format!(
            "{header}\ncontract = \"regex\"\ncontract_settings = {{ reference = '^ORD-[0-9]+$' }}"
        ));
    }
    let path = written(&folder, &design);
    let audited = folder.join("audit-capture");
    let running = started(path_text(&path), || {
        let mut built = linked(&path);
        built.contracts = standard_units::validate::FACTORIES;
        built.audit = Some(ProgramAudit::new(
            "receive acceptance",
            Some(FileSink::new(&audited)),
        ));
        built
    })
    .expect("start");
    for &(headers, body) in invalid {
        assert_eq!(post(&receive, headers, body), 422, "{depth} {headers}");
    }
    for &(headers, body) in valid {
        assert_eq!(post(&receive, headers, body), 202, "{depth} {headers}");
        let bytes = far
            .accept_one(&listener)
            .expect("delivered")
            .taken()
            .expect("read")
            .bytes;
        assert_eq!(bytes.as_slice(), body);
    }
    let outcomes = running.stop();
    assert_eq!(outcomes.refused, invalid.len() as u64);
    assert_eq!(outcomes.sent, valid.len() as u64);
    xaudit::keeper::settle();
    let audit =
        std::fs::read_to_string(audited.join(xaudit::audit_store::FILE_NAME)).expect("audit file");
    assert_eq!(
        audit
            .matches("Receive Location 'In' refused a Stream")
            .count(),
        invalid.len(),
        "{audit}"
    );
    assert!(!audit.contains("private-input"));
}

const RAW: &str = "Content-Type: application/octet-stream\r\n";
const JSON: &str = "Content-Type: application/json\r\n";
const XML: &str = "Content-Type: application/xml\r\n";
const TEXT: &str = "Content-Type: text/plain\r\n";

#[test]
fn raw_is_allowed_but_a_declared_format_must_hold_at_every_depth() {
    for depth in ["transfer", "light", "context"] {
        run(
            depth,
            None,
            &[
                (JSON, b"{"),
                ("Content-Type: application/json; broken\r\n", b"{}"),
                (XML, b"<order>"),
                (TEXT, b"\xff"),
                ("Content-Type: ???\r\n", b"private-input"),
                ("Content-Type: application/unknown\r\n", b"private-input"),
                (
                    "Content-Type: text/plain\r\nContent-Type: application/json\r\n",
                    b"{}",
                ),
            ],
            &[
                ("", b"\0\xff"),
                (RAW, b"\0\xff"),
                (JSON, b"{}"),
                (XML, b"<order/>"),
                (
                    "Content-Type: application/problem+json; charset=UTF-8\r\n",
                    b"{}",
                ),
                (TEXT, b"hello"),
            ],
        );
    }
}

#[test]
fn a_raw_stream_must_still_satisfy_each_assigned_contract() {
    for level in ["locations", "ports"] {
        run(
            "context",
            Some(level),
            &[("", b"private-input"), (RAW, b"no"), (TEXT, b"wrong")],
            &[("", b"ORD-123"), (RAW, b"ORD-456"), (TEXT, b"ORD-7")],
        );
    }
}
