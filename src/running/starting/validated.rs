//! What a node's configuration is found to be before anything is started.

use super::super::Refusal;
use super::Validated;
use crate::execution_tree::build_execution_tree;
use crate::host::{self};
use crate::linked::Linked;
use crate::parties::Parties;
use crate::party_secret::PartySecret;
use crate::service::StartupPhase;
use crate::startup::{Checked, check, start_host_services};
use configure::{XmipApplication, XmipConfigurationDocument};
use identity::authenticate::Authenticator;
use std::sync::Arc;

/// Phases 2 to 5: what the node starts, bound; every gate, filter and
/// compiled call checked against what the program linked; the Parties lent
/// to this process while it serves (the operate library's `ffi::event`), and its connects' SYN
/// retransmission (`net::retransmit_by`); the receive policies set
/// up from the Locations it starts, before the capabilities are registered;
/// and the Host Services its Modules need, started.
pub(super) fn validated(
    document: XmipConfigurationDocument,
    applications: &[XmipApplication],
    linked: &mut Linked,
) -> Result<Validated, Refusal> {
    let declared = linked.declarations();
    let (tree, _) = build_execution_tree(document, applications, &declared)
        .map_err(|report| Refusal::at(StartupPhase::ValidateStartup, report.errors))?;
    let shared = linked.shared.iter();
    let shared: Vec<Box<dyn Authenticator>> = shared
        .map(|shared| -> Box<dyn Authenticator> {
            Box::new(PartySecret::of(shared, &tree.parties, &linked.secrets))
        })
        .collect();
    linked.authenticators.extend(shared);
    let Checked {
        gates,
        gathering,
        parties,
        guards,
    } = check(&tree, linked)
        .map_err(|problems| Refusal::at(StartupPhase::ValidateStartup, problems))?;
    // Lent to this process while the node serves: a program in it is
    // resolved through them, never by a Party it names (the operate library's
    // `ffi::event`).
    let parties = Arc::new(parties);
    Parties::serve(&parties);
    // Lent the same way: every TCP connect the process makes from here on,
    // Xmip Storage's first, sends a SYN nobody answered again as the node's
    // `[tuning]` says, and a refusal is answered at once (`net::connect`).
    net::retransmit_by(tree.tuning.retransmission());
    let started = crate::linked::Started {
        receive: &gates,
        send: &tree.send_locations_to_start,
    };
    let set_up: Vec<_> = linked
        .location_policies
        .iter()
        .map(|policy| policy(started))
        .collect();
    linked.policies.extend(set_up);
    let manifests: Vec<_> = tree
        .modules_to_start
        .iter()
        .map(|module| module.manifest.clone())
        .collect();
    let mut host_services = host::plan(&manifests);
    start_host_services(&mut host_services)
        .map_err(|problems| Refusal::at(StartupPhase::StartHostServices, problems))?;
    Ok(Validated {
        tree,
        gates,
        gathering,
        parties,
        guards,
        host_services,
    })
}
