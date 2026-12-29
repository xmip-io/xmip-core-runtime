//! A stored record that failed its authentication tag, said in the
//! program's own audit as the failure it is (ADR-0062, ADR-0063): the
//! record's scope and why it was refused, whoever asked for it.

use std::sync::Arc;

use persist::RefusalAudit;
use xaudit::keeper;
use xaudit::program_audit::ProgramAudit;
use xcore::told::told;

use crate::linked::Linked;

/// What the audit calls it.
const REFUSED: &str = "storage.refused";

/// Where a Storage node of `linked` says it refused a record, where the
/// program has an audit.
pub(super) fn audited(linked: &Linked) -> Option<Arc<dyn RefusalAudit>> {
    let audit = linked.audit.clone()?;
    Some(Arc::new(Refusals(audit)))
}

struct Refusals(ProgramAudit);

impl RefusalAudit for Refusals {
    /// Handed to the audit's keeper: the store's own writer may be who found
    /// it, and what the keeper keeps before it may wait on that writer.
    fn refused(&self, scope: &str, reason: &str) {
        let audit = self.0.clone();
        let said = format!("a stored record was refused: {scope}: {reason}");
        keeper::later(move || {
            told(
                audit.failed(REFUSED, &said),
                "a stored record that was refused was not audited",
            );
        });
    }
}

#[cfg(test)]
mod tests {
    use audit_file::FileSink;
    use persist::EncryptedStore;
    use persist::fixture::Memory;
    use secret::{Held, KekName};

    use super::*;

    #[test]
    fn a_record_altered_at_rest_is_a_failure_in_the_programs_audit() {
        let at = file::temporary::Folder::new("runtime-storage-refused");
        let linked = Linked {
            audit: Some(ProgramAudit::new(
                "xmip-core-runtime tests",
                Some(FileSink::new(&*at)),
            )),
            ..Linked::default()
        };
        let keys = Held::new(secret::fixture::Memory::default());
        let kek = KekName::new("storage").expect("a name");
        let store = EncryptedStore::open(Memory::default(), &keys, &kek).expect("opened");
        store.audit_refusals(audited(&linked).expect("the program's audit"));
        store.put("journey", b"k", b"v").expect("put");
        let kept = store.lookup_key("journey", b"k");
        persist::Engine::write(store.engine(), &kept, b"\x01altered").expect("altered");
        store.get("journey", b"k").expect_err("refused");
        keeper::settle();

        let text = std::fs::read_to_string(at.join(xaudit::audit_store::FILE_NAME)).expect("kept");
        let entries = xaudit::audit_entry::parse(text.as_bytes()).entries;
        assert_eq!(entries.len(), 1, "{entries:?}");
        assert_eq!(entries[0].action, REFUSED);
        let said = entries[0].message.as_deref().unwrap_or_default();
        assert!(said.contains("record of kind 'journey'"), "{said}");
    }
}
