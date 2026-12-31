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
use super::work_turning::turning;
use super::{STARTED, directory, say, test_node};

use super::sending::{dispatching, journey, out, sender, taking, took, waiting};
use audit_file::FileSink;
use xcore::XmipJourneyId;
use xmip_core_runtime::fixture::{Failing, FarEnd, Operation};

struct Interrupted(Option<FileSink>, Arc<dyn XmipStorage>);

fn links(storage: &Arc<dyn XmipStorage>, id: XmipJourneyId) -> String {
    let route = journey(storage.as_ref(), id);
    let previous = route.previous_journey_id().expect("publishing Journey");
    let source = journey(storage.as_ref(), previous);
    let message = route
        .messages()
        .last()
        .expect("published Message")
        .message_id;
    let batch = xmip_core_runtime::ledger::read_message(storage, message)
        .expect("read")
        .expect("Batch");
    let streams: Vec<_> = batch
        .sections()
        .iter()
        .map(|section| section.stream.id())
        .collect();
    assert_eq!(streams.len(), 3);
    format!(
        "{previous} {:?} {:?} {message} {streams:?}",
        source.current_work_process,
        route.cause()
    )
}

fn pending(storage: &Arc<dyn XmipStorage>) {
    let cluster = configure::fixture::test_cluster().scope();
    let port = route::Subscriber::SendPort("Out".into());
    let queue = xmip_core_runtime::sending::queue(&cluster, &port);
    let held = storage.read_held(queue, 0, 2).expect("outbound").held;
    assert_eq!(held.len(), 1);
    let id = held[0].hold.journey;
    say(&format!("journey {}", id.value()));
    say(&format!("links {}", links(storage, id)));
}

impl xaudit::AuditSink for Interrupted {
    fn write(&self, record: &AuditRecord) -> Result<(), xaudit::AuditError> {
        if record.action == "subscription.routed" {
            if let Some(file) = &self.0 {
                file.write(record)?;
            }
            pending(&self.1);
            say(&format!("pending {}", record.audit_id.value()));
            held_until_killed();
        }
        Ok(())
    }
}

pub(super) fn commit_until_killed(
    storage: &Arc<dyn XmipStorage>,
    output: Option<std::path::PathBuf>,
) {
    let mut sender = sending_nothing();
    let audit = ProgramAudit::new(
        "turn-crash",
        Some(Interrupted(output.map(FileSink::new), Arc::clone(storage))),
    );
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
    recovered("turn-audit");
}

#[test]
fn the_turn_summary_is_not_appended_twice_after_a_crash_before_acknowledgement() {
    recovered("turn-written");
}

/// A program's audit output that keeps nothing while it is offline.
struct Output {
    offline: Arc<std::sync::atomic::AtomicBool>,
    wrote: std::sync::mpsc::Sender<u128>,
}

impl Output {
    fn answers(&self) -> Result<(), xaudit::AuditError> {
        if self.offline.load(std::sync::atomic::Ordering::Acquire) {
            Err(xaudit::AuditError::new("test output offline"))
        } else {
            Ok(())
        }
    }
}

impl xaudit::AuditSink for Output {
    fn write(&self, record: &AuditRecord) -> Result<(), xaudit::AuditError> {
        self.answers()?;
        if record.action == "subscription.routed" {
            self.wrote
                .send(record.audit_id.value())
                .map_err(|why| xaudit::AuditError::new(why.to_string()))?;
        }
        Ok(())
    }

    fn kept(
        &self,
        _id: &str,
        _made: i128,
    ) -> Option<Result<Option<xaudit::audit_entry::AuditEntry>, xaudit::AuditError>> {
        Some(self.answers().map(|()| None))
    }
}

#[test]
fn unavailable_output_is_retried_without_another_turn_or_restart() {
    let place = directory("turn-offline");
    let child = ChildProcess::start("turn-audit", &place);
    let id = child
        .heard("pending ", STARTED)
        .parse::<u128>()
        .expect("original id");
    child.killed();
    let storage = test_node(&place);
    let (wrote, received) = std::sync::mpsc::channel();
    let mut worker = sending_nothing();
    let scope = worker.node.clone();
    let offline = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let audit = ProgramAudit::new(
        "recover",
        Some(Output {
            offline: Arc::clone(&offline),
            wrote,
        }),
    );
    worker.audit = Some(audit.clone());
    routing(&storage, (true, worker), |_, _, _| {
        xaudit::keeper::settle();
        assert!(
            storage
                .turn_summary(&scope, None)
                .expect("pending")
                .is_some()
        );
        assert!(
            received.try_recv().is_err(),
            "nothing tells that the output is back"
        );
        // Any record the output keeps says it is, whoever made it.
        offline.store(false, std::sync::atomic::Ordering::Release);
        audit.failed("probe", "another record").expect("kept");
        assert_eq!(
            received
                .recv_timeout(std::time::Duration::from_secs(30))
                .expect("retry"),
            id
        );
        xaudit::keeper::settle();
        assert!(
            storage
                .turn_summary(&scope, None)
                .expect("acknowledged")
                .is_none()
        );
    });
}

/// The routing's record is delivered once Xmip Storage answers the node's
/// watch again: no Message comes, and the output keeps nothing else.
#[test]
fn a_storage_that_did_not_answer_is_asked_again_once_it_answers_the_watch() {
    let place = directory("turn-unanswered");
    let child = ChildProcess::start("turn-audit", &place);
    let id = child
        .heard("pending ", STARTED)
        .parse::<u128>()
        .expect("original id");
    child.killed();
    let failing = Failing::over(test_node(&place));
    failing.fail(Operation::TurnSummary, 1);
    let storage: Arc<dyn XmipStorage> = failing;
    let (wrote, received) = std::sync::mpsc::channel();
    let mut worker = sending_nothing();
    worker.tuning.work_scan = std::time::Duration::from_millis(5);
    worker.audit = Some(ProgramAudit::new(
        "recover",
        Some(Output {
            offline: Arc::default(),
            wrote,
        }),
    ));
    routing(&storage, (true, worker), |runtime, pickup, _| {
        xaudit::keeper::settle();
        assert!(received.try_recv().is_err(), "Storage did not answer");
        turning(runtime, pickup, || {
            let delivered = received.recv_timeout(std::time::Duration::from_secs(30));
            assert_eq!(delivered.expect("delivered"), id);
        });
    });
}

fn recovered(scenario: &str) {
    let place = directory(scenario);
    let child = ChildProcess::start(scenario, &place);
    let original = XmipJourneyId::new(
        child
            .heard("journey ", STARTED)
            .parse()
            .expect("Journey ID"),
    );
    let original_links = child.heard("links ", STARTED);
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
    let output = place.join("output");
    for _ in 0..2 {
        let mut sender = sending_nothing();
        let location = sender.node.clone();
        let audit = ProgramAudit::new("replacement", Some(FileSink::new(&output)));
        audit.locate(&location);
        sender.audit = Some(audit);
        routing(&storage, (true, sender), |_, _, _| xaudit::keeper::settle());
        assert!(
            storage
                .turn_summary(&location, None)
                .expect("queue")
                .is_none()
        );
        let file = std::fs::read(FileSink::new(&output).path()).expect("external Audit output");
        let records: Vec<_> = xaudit::audit_entry::parse(&file)
            .entries
            .into_iter()
            .filter(|r| r.action == "subscription.routed")
            .collect();
        assert_eq!(records.len(), 1);
        let recovered = &records[0];
        assert_eq!(recovered.audit_id, entry.audit_id);
        assert_eq!(recovered.at, entry.at);
        assert_eq!(recovered.program, entry.program);
        assert_eq!(recovered.process, entry.process);
        assert_eq!(recovered.properties, entry.properties);
        assert_eq!(published(&storage).len(), 1);
    }
    let before = storage
        .read_instance(instance)
        .expect("before send")
        .expect("instance");
    assert_eq!(links(&storage, original), original_links);
    let outbound = journey(storage.as_ref(), original);
    assert_eq!(outbound.send_port.as_deref(), Some("Out"));
    assert_eq!(
        outbound.cause().expect("Subscription").subscription_id,
        "out"
    );
    let source = journey(
        storage.as_ref(),
        outbound.previous_journey_id().expect("source"),
    );
    assert_eq!(
        source.current_work_process.as_ref(),
        Some(&before.work_process)
    );
    assert!(before.ended);
    let checkpoint: process::Instance =
        process::form::read(&before.body).expect("Work Process checkpoint");
    let publication = checkpoint
        .history
        .iter()
        .find(|step| matches!(step.what, process::Handling::Published))
        .expect("publication");
    assert_eq!(publication.journey, source.journey_id().value());
    assert_eq!(
        publication.message,
        outbound.messages()[0].message_id.value()
    );
    let (far, taken) = FarEnd::answering(taking());
    let sending = sender(super::receive_cycle::node(), far, out(|_| {}));
    routing(&storage, (false, sending), |runtime, _, _| {
        assert_eq!(waiting(runtime), [original]);
        dispatching(runtime, |told| told.wait_for(original, "completed"));
        assert_eq!(waiting(runtime), [] as [XmipJourneyId; 0]);
    });
    assert_eq!(took(&taken), ["A 1A 2A 3"]);
    drop(storage);
    let reopened = test_node(&place);
    assert_eq!(
        journey(reopened.as_ref(), original).state,
        journey::XmipJourneyState::Completed
    );
    assert_eq!(published(&reopened), Vec::<Vec<String>>::new());
    assert_eq!(links(&reopened, original), original_links);
    assert_eq!(
        super::send_claim::sent_through(reopened.as_ref(), original),
        [("Out".into(), "Out".into())]
    );
    assert_eq!(
        reopened.read_instance(instance).expect("after send"),
        Some(before)
    );
}
