//! Stop a real BPMN worker inside its program sink. Only the transaction
//! in the on-disk Ledger can account for the summary after the restart.

use persist::storage::XmipStorage;
use std::sync::Arc;
use xaudit::audit_record::AuditRecord;
use xaudit::program_audit::ProgramAudit;
use xcore::AuditId;
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::work_step::{Turned, turn_due};

use super::child_process::{ChildProcess, held_until_killed};
use super::work_design::{carried, published, routing, sending_nothing};
use super::{STARTED, directory, say, test_node};

struct Interrupted;

impl xaudit::AuditSink for Interrupted {
    fn write(&self, record: &AuditRecord) -> Result<(), xaudit::AuditError> {
        if record.action == "subscription.routed" {
            say(&format!("pending {}", record.audit_id.value()));
            held_until_killed();
        }
        Ok(())
    }
}

pub(super) fn commit_until_killed(storage: &Arc<dyn XmipStorage>) {
    let mut sender = sending_nothing();
    let audit = ProgramAudit::new("turn-crash", Some(Interrupted));
    audit.locate(&sender.node);
    sender.audit = Some(audit);
    routing(storage, (true, sender), |runtime, pickup, gate| {
        for number in 0..4 {
            carried(runtime, pickup, gate, "A", number);
            let turns = turn_due(runtime, pickup);
            assert!(matches!(turns.as_slice(), [Turned::Done]), "{turns:?}");
        }
        held_until_killed()
    });
}

#[test]
fn the_turn_summary_survives_a_crash_before_the_program_sink_writes_it() {
    let place = directory("turn-audit-crash");
    let child = ChildProcess::start("turn-audit", &place);
    let id = child
        .heard("pending ", STARTED)
        .parse()
        .expect("audit identifier");
    child.killed();
    let storage = test_node(&place);
    assert_eq!(published(&storage), vec![vec!["A 1", "A 2", "A 3"]]);
    assert_eq!(storage.keep_audit(16, CHUNK).expect("recover"), 5);
    assert_eq!(storage.keep_audit(16, CHUNK).expect("retry"), 0);
    let kept = persist::fixture::kept_as_written(storage.as_ref(), AuditId::new(id))
        .expect("the original summary");
    let entry = xaudit::audit_entry::parse(&kept.body).entries.remove(0);
    assert_eq!(entry.action, "subscription.routed");
    assert_eq!(entry.properties["subscription"], "out");
    assert_eq!(entry.properties["picked_up"], "1");
    assert!(entry.properties["subscription_version"].starts_with("sha256:"));
    let instance = entry.properties["instance"].parse().expect("instance id");
    assert!(storage.read_instance(instance).expect("read").is_some());
}
