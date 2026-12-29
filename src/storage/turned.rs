//! What became of a node's own Storage node among several, kept in the
//! audit as it happens: promoted, handed over, stopped with none to succeed
//! it, stepped down, or its primary lost
//! (`persist::storage::standby::Turned`). An operator finds a failover
//! there afterwards, on every surface that shows the audit, whichever node
//! is the primary by then.

use std::collections::BTreeMap;

use persist::storage::StorageNode;
use persist::storage::standby::Turned;
use xaudit::program_audit::ProgramAudit;
use xcore::ExecutionPhase;
use xcore::told::told;

/// Each turn of `node`'s from now on kept in `audit` as an act of the node
/// at `scope`; none where the program audits nothing.
pub(super) fn recorded(node: &StorageNode, audit: Option<&ProgramAudit>, scope: &str) {
    let Some(audit) = audit.map(|audit| audit.for_node(scope)) else {
        return;
    };
    let scope = scope.to_string();
    node.recording(move |turned| {
        let (audit, scope) = (audit.clone(), scope.clone());
        // On the keeper's thread: the one that settles which is the primary
        // waits for no disk but its own.
        xaudit::keeper::later(move || kept(&audit, scope, &turned));
    });
}

fn kept(audit: &ProgramAudit, scope: String, turned: &Turned) {
    let properties = BTreeMap::from([
        ("node".to_string(), scope),
        ("epoch".to_string(), turned.epoch.to_string()),
    ]);
    told(
        audit.record(
            turned.turn.action(),
            ExecutionPhase::Finished,
            turned.turn.severity(),
            Some(&turned.said),
            properties,
        ),
        "what became of a Storage node was not audited",
    );
}
