//! A node can witness for other machines and still process application data.
//! Its grants must remain available when the application Ledger cannot write.
use super::{Linked, Planned, Refusal, Serving, XmipConfigurationDocument};
use std::path::Path;

pub(super) fn plan(
    document: &XmipConfigurationDocument,
    file: &Path,
    linked: &Linked,
    listed: Vec<String>,
    identity: tls::Identity,
    listener: tls::Identity,
) -> Result<Planned, Refusal> {
    let mut local = document.clone();
    local.roles = Some("witness".to_string());
    // Application connection strings never select the witness database.
    local.runtime = None;
    local.administration = None;
    local.audit = None;
    local.storage.database = None;
    local.storage.nodes.clear();
    local.storage.witness = None;
    let serving = Serving {
        scope: crate::running::publication::location(
            &document.service.cluster_name,
            &document.service.node_name,
        ),
        listen: local.storage.listen.clone().ok_or_else(|| {
            Refusal::at(
                crate::service::StartupPhase::ValidateStartup,
                vec!["a witness needs a Storage listener".to_string()],
            )
        })?,
        witness: None,
        identity: listener,
        listed: Vec::new(),
        nodes: document.service.cluster_nodes(),
    };
    let kept = super::keeping(&local)
        .map_err(|why| Refusal::at(crate::service::StartupPhase::ValidateStartup, vec![why]))?;
    let local = super::own(&local, file, &kept, linked, Some(serving))?;
    Ok(Planned::Arbitrating {
        local: Box::new(local),
        application: Box::new(Planned::Reaching { listed, identity }),
    })
}
