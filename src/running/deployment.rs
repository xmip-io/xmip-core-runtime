//! What this node started, carried with its observation for the Dependency Report.
use super::Running;
use crate::execution_tree::ExecutionTree;
use configure::ApplicationBinding;
use observe::Snapshot;
use observe::publication::Deployment;

pub(super) fn started(
    scope: &str,
    tree: &ExecutionTree,
    bindings: &[ApplicationBinding],
) -> Deployment {
    Deployment {
        node: scope.to_owned(),
        observed_unix_nanos: 0,
        modules: tree
            .modules_to_start
            .iter()
            .map(|module| {
                (
                    module.name.clone(),
                    module.manifest.identity.version.clone(),
                )
            })
            .collect(),
        integrations: bindings
            .iter()
            .filter(|binding| {
                configure::binding::bound_nodes(std::slice::from_ref(binding))
                    .contains(&tree.service.node_name)
            })
            .map(|binding| binding.name.clone())
            .collect(),
    }
}

impl Running {
    pub(super) fn deployed(&self, now: i64) -> Snapshot {
        let mut snapshot = Snapshot::new();
        snapshot.record_deployment(Deployment {
            observed_unix_nanos: now,
            ..self.deployment.clone()
        });
        snapshot
    }
}
