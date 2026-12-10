//! What a node says of the Locations it started, as its publication carries
//! it: each Location as [`Started`] says, and the Party each Send Location
//! delivers to.

use configure::ConfiguredLocation;
use node::Stage;

use crate::execution_tree::ExecutionTree;
use crate::receiving::Receiving;
use crate::running::publication::Started;
use crate::sending::Sends;

/// Each Send Location started that delivers to a Party, by its name and
/// that Party's: the one it, its Send Ports or their Groups name, whoever
/// presents (`configure::presenting::delivers_to`; ADR-0052, amendment
/// 2026-12-09).
pub(super) fn delivered(sends: &Sends) -> Vec<(String, String)> {
    sends
        .locations
        .iter()
        .filter_map(|s| {
            let location = &s.configured;
            let named = (location.name.as_str(), location.party.as_deref());
            let party = configure::presenting::delivers_to(named, &sends.ports, &sends.groups)?;
            Some((location.name.clone(), party))
        })
        .collect()
}

/// Every Location the node started, as [`Started`] says.
pub(super) fn locations(
    receiving: &[Receiving],
    sends: &Sends,
    tree: &ExecutionTree,
) -> Vec<Started> {
    let at = |stage: Stage, configured: &ConfiguredLocation| {
        (
            stage,
            tree.scoped(stage, &configured.name),
            configured.clone(),
            tree.lane(stage, &configured.name),
        )
    };
    receiving
        .iter()
        .map(|r| at(Stage::Receive, &r.configured))
        .chain(
            sends
                .locations
                .iter()
                .map(|s| at(Stage::Send, &s.configured)),
        )
        .collect()
}
