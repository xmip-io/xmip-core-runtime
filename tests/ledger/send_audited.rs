//! A send audited in its hand-on's one write (`runtime-model.md` section
//! 16; ADR-0070, amendment 2026-12-27): sent, tried again or failed, each
//! pass is one audit record naming its Message, its Journey, its Send Port
//! and its Send Location, and no Message is delivered without one.

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use configure::Retry;
use persist::storage::{Ask, AuditEntry, Query, Span, XmipStorage};
use transport::TransportError;
use xaudit::audit_record::AuditRecord;
use xaudit::program_audit::ProgramAudit;
use xaudit::{AuditError, AuditSink};
use xcore::lock::Locked;
use xcore::{AuditId, Severity};
use xmip_core_runtime::fixture::FarEnd;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::message_path::carry;

use super::receive_cycle::{node, on_node};
use super::sending::{dispatching, journey, memory, onward, order, out, refusing, sender, taking};

/// The audit records of the sends `storage` keeps, as they happened, once
/// the keeper moved them.
fn sends(storage: &Arc<dyn XmipStorage>) -> Vec<AuditEntry> {
    storage.keep_audit(100, CHUNK).expect("kept");
    let occurred = Query {
        ask: Ask::AuditOccurred {
            occurred: Span::ALL,
        },
        most: 100,
        newest_first: false,
    };
    let kept = storage.query(&occurred).expect("asked").into_iter();
    kept.map(|id| {
        persist::fixture::kept_as_written(storage.as_ref(), AuditId::new(id)).expect("kept")
    })
    .filter(|entry| entry.facts.action == "send")
    .collect()
}

/// Order 1 sent to `far` by `port` until its send ended as `ended`, and
/// what the audit keeps of it.
fn sent(far: FarEnd, port: configure::DesignedSendPort, ended: &'static str) -> Vec<AuditEntry> {
    let storage = memory();
    let mut expected = None;
    on_node(
        &storage,
        (CHUNK, &onward()),
        sender(node(), far, port),
        |runtime, pickup, gate| {
            dispatching(runtime, |told| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                told.wait_for(id, ended);
                let after = journey(storage.as_ref(), id);
                expected = Some((id.value(), after.messages()[0].message_id.value()));
            });
        },
    );
    let kept = sends(&storage);
    let (journey, message) = expected.expect("sent");
    for entry in &kept {
        assert_eq!(entry.facts.journey, Some(journey));
        assert_eq!(entry.facts.message, Some(message), "found by its Message");
        assert_eq!(entry.facts.artifact_name.as_deref(), Some("Out"));
        assert_eq!(entry.audited, None, "its Publication's record holds it");
    }
    kept
}

/// An audit that says it is writing a failure and writes on only once it is
/// told to, or, untold, once `BOUND` passed.
struct Slow {
    writing: SyncSender<()>,
    go: Mutex<Receiver<()>>,
    told: Arc<AtomicBool>,
}

/// How long a test waits for what takes microseconds before it calls it a
/// defect: so one fails, never hangs.
const BOUND: Duration = Duration::from_secs(5);

impl AuditSink for Slow {
    fn write(&self, record: &AuditRecord) -> Result<(), AuditError> {
        if record.severity == Severity::Error && self.writing.send(()).is_ok() {
            let told = self.go.locked().recv_timeout(BOUND).is_ok();
            self.told.store(told, Ordering::Release);
        }
        Ok(())
    }
}

#[test]
fn a_failure_written_to_a_slow_audit_holds_nothing_else_the_send_step_does() {
    let storage = memory();
    let (writing, wrote) = sync_channel(0);
    let (go, let_go) = sync_channel(1);
    let told = Arc::new(AtomicBool::new(false));
    let slow = Slow {
        writing,
        go: Mutex::new(let_go),
        told: Arc::clone(&told),
    };
    let (far, _) = FarEnd::answering(refusing("the far end refused it", false));
    let mut sending = sender(node(), far, out(|_| {}));
    sending.audit = Some(ProgramAudit::new("ledger-test", Some(slow)));
    on_node(
        &storage,
        (CHUNK, &onward()),
        sending,
        |runtime, pickup, gate| {
            dispatching(runtime, |ended| {
                let id = carry(runtime, pickup, gate, order(1)).journeys[0].journey_id();
                wrote.recv_timeout(BOUND).expect("the failure's record");
                // What every hand-on, claim and renewal takes the state for.
                assert_eq!(runtime.send.figures()["Out"].failed, 1);
                runtime.send.ask(1);
                go.send(()).expect("told");
                // Nothing more of this test's is held up.
                drop(wrote);
                ended.wait_for(id, "failed");
            });
        },
    );
    assert!(
        told.load(Ordering::Acquire),
        "answered while it was written"
    );
}

fn phases(kept: &[AuditEntry]) -> Vec<(&str, bool)> {
    kept.iter()
        .map(|entry| (entry.facts.phase.as_str(), entry.facts.failed))
        .collect()
}

#[test]
fn a_delivery_is_audited_with_its_message_and_where_it_went() {
    let (far, _) = FarEnd::answering(taking());
    let kept = sent(far, out(|_| {}), "completed");
    assert_eq!(phases(&kept), [("Finished", false)]);
    let said = xaudit::audit_entry::parse(&kept[0].body).entries.remove(0);
    assert_eq!(said.properties["send_location"], "Out");
    assert_eq!(said.properties["state"], "Completed");
    assert_eq!(said.properties["length"], "7", "order 1");
    assert_eq!(said.properties["attempts"], "1");
}

#[test]
fn a_send_that_fails_is_audited_as_a_failure_with_why() {
    let (far, _) = FarEnd::answering(refusing("the far end refused it", false));
    let kept = sent(far, out(|_| {}), "failed");
    assert_eq!(phases(&kept), [("Failure", true)]);
    let why = kept[0].facts.text.clone().unwrap_or_default();
    assert!(why.contains("the far end refused it"), "{why}");
}

#[test]
fn each_try_of_a_send_is_audited_until_the_one_that_delivers() {
    let tries = AtomicU32::new(0);
    let (far, _) = FarEnd::answering(Box::new(move |_| {
        if tries.fetch_add(1, Ordering::Relaxed) > 0 {
            return Ok(());
        }
        Err(TransportError {
            message: "the far end is down".to_string(),
            retryable: true,
        })
    }));
    let port = out(|port| {
        port.retry = Some(Retry {
            attempts: 3,
            backoff: "1ms".to_string(),
        });
    });
    let kept = sent(far, port, "completed");
    assert_eq!(phases(&kept), [("Execute", false), ("Finished", false)]);
}
