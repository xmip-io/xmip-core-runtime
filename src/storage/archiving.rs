//! A Storage node's audit past its retention window handed to the archive
//! its `[retention]` names (ADR-0040, amendment 2026-12-28): each page as
//! one item, and each part of a Stream too long for its page as one.
//! Archiving is itself audited, by the program: what left the audit
//! database, and where it is.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use archive::{ArchiveError, ArchiveItem, ArchiveReceipt, ArchiveStore};
use configure::PartyConfiguration;
use configure::retention::Retention;
use persist::PersistError;
use persist::storage::{AuditArchive, AuditPage, StoredSecrets, XmipStorage, XmipStreamRecord};
use transport::Presenting;
use xaudit::program_audit::ProgramAudit;
use xcore::told::told;
use xcore::{AuditId, ExecutionPhase, Failure, Secret, SecretName, Secrets, Severity, audit_chain};

use super::archived_page::written_page;
use crate::linked::Linked;
use crate::presenting::to_archive;

/// What a page of audit records is archived as.
pub(super) const PAGES: &str = "audit";
/// What a part of a Stream an audit record carries is archived as: its
/// bytes as they were received, the parts one after the other the Stream.
pub(super) const STREAMS: &str = "audit-stream";

/// How long a node keeps its audit, and the archive it goes to then.
pub(super) type Archived = (Duration, Arc<dyn AuditArchive>);

/// What `[retention]` asks of a Storage node, found as its start is
/// validated.
#[derive(Debug)]
pub struct Archiving {
    asked: Retention,
    presenting: Option<Presenting>,
    secrets: Arc<Lent>,
}

impl Archiving {
    /// What `asked` says, of the archives and presenters `linked` carries
    /// and the Parties `parties` declare.
    ///
    /// # Errors
    /// In words: the archive is not one this node was built with, or is not
    /// presented the identity it names.
    pub(super) fn plan(
        asked: Retention,
        parties: &[PartyConfiguration],
        linked: &Linked,
    ) -> Result<Self, String> {
        let named = &asked.archive;
        let archive = linked.archive(named).ok_or_else(|| {
            format!("[retention] names the archive '{named}', which this node was not built with")
        })?;
        let secrets = Arc::new(Lent::default());
        let presenting = asked
            .presents
            .as_ref()
            .map(|identity| {
                let carried = archive
                    .carried()
                    .ok_or_else(|| format!("the archive '{named}' is presented no identity"))?;
                let read: Arc<dyn Secrets> = Arc::<Lent>::clone(&secrets);
                to_archive(identity, parties, carried, (linked.linking(), &read))
            })
            .transpose()
            .map_err(|why| format!("[retention]: {why}"))?;
        Ok(Self {
            asked,
            presenting,
            secrets,
        })
    }

    /// The archive opened, reading what it is presented from `storage`, the
    /// Xmip Storage whose audit it takes.
    pub(super) fn opened(
        self,
        linked: &Linked,
        storage: &Arc<dyn XmipStorage>,
    ) -> Option<Archived> {
        self.secrets.0.get_or_init(|| Arc::downgrade(storage));
        let archive = linked.archive(&self.asked.archive)?;
        let store = archive.open(&self.asked.location, self.presenting);
        let audit = linked.audit.clone();
        Some((self.asked.audit, Arc::new(Archive { store, audit })))
    }
}

/// The secrets an archive is presented, read as it connects from the Xmip
/// Storage it is an archive of, which holds the archive and is not held by
/// it.
#[derive(Default)]
struct Lent(OnceLock<Weak<dyn XmipStorage>>);

/// Its name alone: the Xmip Storage it reads from is not shown.
impl fmt::Debug for Lent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Lent").finish_non_exhaustive()
    }
}

impl Secrets for Lent {
    fn secret(&self, name: &SecretName) -> Result<Option<Secret>, Failure> {
        let open = self.0.get().and_then(Weak::upgrade);
        let storage = open.ok_or_else(|| Failure::retryable("Xmip Storage is not open"))?;
        StoredSecrets(storage).secret(name)
    }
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
        stream: &XmipStreamRecord,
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

    use configure::retention::ArchiveIdentity;
    use persist::EncryptedStore;
    use persist::fixture::Memory;
    use persist::storage::{AuditEntry, AuditFacts, Embedded, SecretRecord};
    use secret::{Held, KekName};
    use transport::Frame;
    use xcore::clock::Stepped;
    use xcore::lock::Locked;
    use xcore::{SecretKind, SystemClock};

    use super::*;
    use crate::ledger::verify_audit_chain;
    use crate::linked::LinkedArchive;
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

    /// A store that files nothing and answers what it is presented.
    struct Asking(Option<Presenting>);

    impl ArchiveStore for Asking {
        fn archive(&self, _: ArchiveItem) -> Result<ArchiveReceipt, ArchiveError> {
            let said = transport::presenting::presented(self.0.as_ref(), "nothing", "Asking");
            Ok(ArchiveReceipt {
                location: said.map_err(ArchiveError::caused_by)?,
                checksum: None,
            })
        }

        fn restore(&self, receipt: &ArchiveReceipt) -> Result<ArchiveItem, ArchiveError> {
            Err(ArchiveError::caused_by(&receipt.location))
        }
    }

    #[test]
    fn an_archive_is_presented_its_secret_as_it_is_set_when_it_connects() {
        let asked = |archive: &str, presents: ArchiveIdentity| Retention {
            audit: Duration::from_hours(24),
            archive: archive.to_string(),
            location: "kept".into(),
            presents: Some(presents),
        };
        let own = SecretName::new("archive").expect("a name");
        let own = || ArchiveIdentity::Secret(own.clone());
        let open = |_: &std::path::Path, presenting| -> Box<dyn ArchiveStore> {
            Box::new(Asking(presenting))
        };
        let linked = Linked {
            archives: vec![
                LinkedArchive::new("asking", open).carrying((&[Frame::Login], &[])),
                LinkedArchive::new("open", open),
            ],
            ..Linked::default()
        };
        let plan = |retention| Archiving::plan(retention, &[], &linked).map(drop);
        for (refused, why) in [
            (asked("other", own()), "not built with"),
            (asked("open", own()), "presented no identity"),
            (
                asked("asking", ArchiveIdentity::Party("example".to_string())),
                "not declared",
            ),
        ] {
            let said = plan(refused).expect_err(why);
            assert!(said.contains(why), "{said}");
        }

        let planned = Archiving::plan(asked("asking", own()), &[], &linked).expect("planned");
        let presenting = planned.presenting.clone();
        let storage = crate::ledger::in_memory();
        assert!(planned.opened(&linked, storage).is_some());
        let store = Asking(presenting);
        let item = || ArchiveItem {
            data_type: PAGES.to_string(),
            identifier: "one".to_string(),
            bytes: Vec::new(),
            metadata: Vec::new(),
        };
        assert!(store.archive(item()).is_err(), "no secret set yet");
        let drawn = format!(
            "drawn-{:x}",
            xcore::Clock::unix_timestamp_nanos(&SystemClock)
        );
        let secret = Secret::new(
            SecretName::new("archive").expect("a name"),
            SecretKind::Password,
            drawn.clone().into_bytes(),
        );
        let record = SecretRecord {
            id: 41,
            secret: secret.expect("a secret"),
            set_unix_nanos: 1,
            set_by: "alice".to_string(),
        };
        storage.write_secret(&record).expect("set");
        assert_eq!(store.archive(item()).expect("read").location, drawn);
    }
}
