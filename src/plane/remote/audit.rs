//! Audit pages use the selected cluster's authenticated operation connection.

use serde_json::{Value, json};

use super::Remote;
use crate::plane::call::AUDIT;

impl Remote {
    /// Read a page from the node's declared cluster as an authorized Operator.
    ///
    /// # Errors
    /// The node's refusal or why it did not answer.
    pub fn audit(&self, caller: u64, query: &[(String, String)]) -> Result<Value, String> {
        self.relayed(caller, AUDIT, &json!({ "query": query }))
    }
}

#[cfg(all(test, feature = "node"))]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    use audit_file::FileSink;
    use xaudit::program_audit::ProgramAudit;
    use xcore::{ExecutionPhase, Severity, SystemClock};

    use super::Remote;
    use crate::plane::local::{Admitting, running_as};
    use crate::plane::{Board, Grants, Listener};

    #[test]
    fn an_authorized_connection_reads_its_cluster_and_an_observer_does_not() {
        let at = file::temporary::Folder::new("remote-audit-query");
        let cluster = configure::fixture::test_cluster();
        let audit = ProgramAudit::new("cluster-reader-test", Some(FileSink::new(&*at)));
        audit.locate(&cluster.node_scope(0));
        audit
            .record(
                "start",
                ExecutionPhase::Begin,
                Severity::Information,
                None,
                BTreeMap::new(),
            )
            .expect("recorded");
        let me = [running_as().expect("process account")];
        let nobody: &[String] = &[];
        for operator in [true, false] {
            let endpoint = format!("xmip-audit-{}-{operator}", std::process::id());
            let grants = if operator {
                Grants::listed([nobody, &me, nobody])
            } else {
                Grants::listed([&me, nobody, nobody])
            };
            let _listener = Listener::local(
                &endpoint,
                Admitting::default(),
                Arc::new(Board::default()),
                grants,
                &audit,
                Arc::new(SystemClock),
            )
            .expect("listener");
            let remote = Remote::local_retrying(
                &endpoint,
                Duration::ZERO,
                Vec::new(),
                Arc::new(SystemClock),
            )
            .expect("surface");
            let answer = remote.audit(0, &[]);
            remote.end();
            if operator {
                let page = answer.expect("cluster audit");
                assert!(page["matched"].as_u64().expect("count") > 0);
                for record in page["records"].as_array().expect("records") {
                    assert_eq!(record["cluster"], cluster.name);
                }
            } else {
                assert!(answer.expect_err("Observer refused").contains("Observer"));
            }
        }
    }
}
