//! A Storage node's audit past its retention window handed to the archive
//! its `[retention]` names (ADR-0040, amendment 2026-12-28): each page as
//! one item, and each part of a Stream too long for its page as one.
//! Archiving is itself audited, by the program: what left the audit
//! database, and where it is.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use archive::{ArchiveError, ArchiveItem, ArchiveReceipt, ArchiveStore};
use configure::retention::Retention;
use persist::PersistError;
use persist::storage::{AuditArchive, AuditPage, StreamRecord};
use xaudit::program_audit::ProgramAudit;
use xcore::told::told;
use xcore::{AuditId, ExecutionPhase, Severity, audit_chain};

use super::archived_page::written_page;
use crate::linked::Linked;

/// What a page of audit records is archived as.
pub(super) const PAGES: &str = "audit";
/// What a part of a Stream an audit record carries is archived as: its
/// bytes as they were received, the parts one after the other the Stream.
pub(super) const STREAMS: &str = "audit-stream";

/// How long a node keeps its audit, and the archive it goes to then.
pub(super) type Archived = (Duration, Arc<dyn AuditArchive>);

/// What `retention` asks, opened; the archive it names was found as the
/// start was validated.
pub(super) fn archived(linked: &Linked, retention: Option<Retention>) -> Option<Archived> {
    let asked = retention?;
    let store = linked.archive(&asked.archive)?.open(&asked.location);
    let audit = linked.audit.clone();
    Some((asked.audit, Arc::new(Archive { store, audit })))
}

struct Archive {
    store: Box<dyn ArchiveStore>,
    audit: Option<ProgramAudit>,
}

impl Archive {
    fn put(&self, item: ArchiveItem) -> Result<ArchiveReceipt, PersistError> {
        self.store.archive(item).map_err(|error| refused(&error))
    }

    /// `page` said archived, at `receipt`, in the program's own audit.
    fn said(&self, page: &AuditPage, receipt: &ArchiveReceipt) {
        let Some(audit) = &self.audit else { return };
        let (first, last) = (page.after.next().0, page.head().position);
        let said = format!(
            "the audit records {first} to {last} of {} are past their retention window and are \
             in the archive at {}",
            page.writer, receipt.location
        );
        let properties = BTreeMap::from([
            ("writer".to_string(), page.writer.clone()),
            ("first".to_string(), first.to_string()),
            ("last".to_string(), last.to_string()),
            ("location".to_string(), receipt.location.clone()),
        ]);
        let phase = ExecutionPhase::Execute;
        told(
            audit.record(
                "audit.archive",
                phase,
                Severity::Information,
                Some(&said),
                properties,
            ),
            "audit records archived were not said so in the audit",
        );
    }
}

impl AuditArchive for Archive {
    fn stream(
        &self,
        audit: AuditId,
        stream: &StreamRecord,
        part: u32,
        bytes: Vec<u8>,
    ) -> Result<(), PersistError> {
        self.put(ArchiveItem {
            data_type: STREAMS.to_string(),
            identifier: format!("{audit}-{}-{part:06}", stream.stream),
            bytes,
            metadata: vec![
                ("audit".to_string(), audit.to_string()),
                ("stream".to_string(), stream.stream.to_string()),
                ("part".to_string(), part.to_string()),
                ("length".to_string(), stream.length.to_string()),
                ("sha256".to_string(), audit_chain::written(&stream.digest)),
            ],
        })
        .map(drop)
    }

    fn page(&self, page: &AuditPage) -> Result<(), PersistError> {
        let (first, head) = (page.after.next().0, page.head());
        let receipt = self.put(ArchiveItem {
            data_type: PAGES.to_string(),
            identifier: format!("{}-{first:012}-{:012}", page.writer, head.position),
            bytes: written_page(page)?,
            metadata: vec![
                ("writer".to_string(), page.writer.clone()),
                ("first".to_string(), first.to_string()),
                ("last".to_string(), head.position.to_string()),
                (
                    "previous".to_string(),
                    audit_chain::written(&page.after.digest),
                ),
                ("digest".to_string(), audit_chain::written(&head.digest)),
            ],
        })?;
        self.said(page, &receipt);
        Ok(())
    }
}

fn refused(error: &ArchiveError) -> PersistError {
    PersistError::Failed {
        reason: format!("the archive did not take audit records: {}", error.message),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use persist::EncryptedStore;
    use persist::fixture::Memory;
    use persist::storage::{AuditEntry, AuditFacts, Embedded, XmipStorage};
    use secret::{Held, KekName};
    use xcore::clock::Stepped;
    use xcore::lock::Locked;

    use super::*;
    use crate::ledger::verify_audit_chain;
    use crate::storage::{read_page, whole_page};

    /// An archive in memory.
    #[derive(Clone, Default)]
    struct Shelf(Arc<Mutex<Vec<ArchiveItem>>>);

    impl ArchiveStore for Shelf {
        fn archive(&self, item: ArchiveItem) -> Result<ArchiveReceipt, ArchiveError> {
            let location = format!("shelf://{}", item.identifier);
            self.0.locked().push(item);
            Ok(ArchiveReceipt {
                location,
                checksum: None,
            })
        }

        fn restore(&self, receipt: &ArchiveReceipt) -> Result<ArchiveItem, ArchiveError> {
            Err(ArchiveError::caused_by(&receipt.location))
        }
    }

    #[test]
    fn an_archived_page_proves_itself_and_what_is_left_is_chained_to_it() {
        let keys = Held::new(secret::fixture::Memory::default());
        let kek = KekName::new(crate::storage::KEK).expect("a name");
        let open = || EncryptedStore::open(Memory::default(), &keys, &kek).expect("opened");
        let clock = Arc::new(Stepped::at(1_000_000_000));
        let told: Arc<dyn xcore::Clock> = Arc::<Stepped>::clone(&clock);
        let node = Embedded::over(open(), open(), open(), told).expect("a node");
        let node = Arc::new(node);
        let shelf = Shelf::default();
        let store = Box::new(shelf.clone());
        let window = Duration::from_hours(24);
        node.archive_audit(window, Arc::new(Archive { store, audit: None }));
        let record = |id: u128| {
            let entry = AuditEntry {
                id: AuditId::new(id),
                body: format!("[[record]]\naudit_id = \"{id}\"\n").into_bytes(),
                audited: None,
                facts: AuditFacts {
                    writer: "node".to_string(),
                    ..AuditFacts::default()
                },
            };
            node.write_audit(&entry).expect("written");
        };
        (1..=300).for_each(record);
        node.keep_audit(300, 4096).expect("kept");
        clock.pass(window * 2);
        // The page this fills has the one before it archived.
        let keeper = node.keep_audit_pages(4096).expect("a keeper");
        (301..=600).for_each(record);
        let mut hold = Duration::from_secs(10);
        while node.archived_audit("node").expect("read").is_none() && !hold.is_zero() {
            std::thread::yield_now();
            hold = hold.saturating_sub(Duration::from_micros(1));
        }
        keeper.stop();

        let items = std::mem::take(&mut *shelf.0.locked());
        assert_eq!(items[0].data_type, PAGES);
        assert_eq!(items[0].identifier, "node-000000000001-000000000256");
        let mut page = read_page(&items[0].bytes).expect("a page");
        let verdict = whole_page(&page);
        assert!(verdict.whole() && verdict.records == 256, "{verdict}");
        page.records[9].body.push(b' ');
        assert!(!whole_page(&page).whole(), "a byte changed in the archive");

        let left = verify_audit_chain(node.as_ref(), "node").expect("walked");
        assert!(left.whole(), "{left}");
        assert!(left.records < 600, "the archived page is not walked again");
    }
}
