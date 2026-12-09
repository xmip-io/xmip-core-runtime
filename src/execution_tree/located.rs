//! Where a Location the tree knows is published beneath its node's stage,
//! and which it knows and does not start.

use node::Stage;

use super::ExecutionTree;
use crate::budget::Lane;

impl ExecutionTree {
    /// Each Location the node knows and does not start, by the stage it
    /// would serve — `receive` or `send` — and where it is published
    /// beneath that stage ([`ExecutionTree::beneath`]).
    #[must_use]
    pub fn not_started(&self) -> Vec<(&'static str, String)> {
        let receive = self
            .receive_locations_not_started
            .iter()
            .map(|name| (Stage::Receive, name));
        let send = self
            .send_locations_not_started
            .iter()
            .map(|name| (Stage::Send, name));
        receive
            .chain(send)
            .map(|(stage, name)| (stage.name(), self.beneath(stage, name)))
            .collect()
    }

    /// Where the Location `name` of `stage` is published beneath its
    /// node's stage: a Send Location tried for a Send Port named apart from
    /// it beneath that Port, `<Port>/<Location>`, so the send stage's
    /// children are its Send Ports, as a Subscription routes to a Send Port
    /// and never to a Send Location (ADR-0027, amendment 2026-11-11); every
    /// other Location, and one a Port shares its name with, by its name.
    #[must_use]
    pub fn beneath(&self, stage: Stage, name: &str) -> String {
        let port = (stage == Stage::Send)
            .then(|| {
                self.designed_send_ports.iter().find(|port| {
                    port.name != name && port.send_locations.iter().any(|one| one == name)
                })
            })
            .flatten();
        port.map_or_else(|| name.to_string(), |port| format!("{}/{name}", port.name))
    }

    /// The lane the Location `name` of `stage` takes (open problem 256):
    /// the large lane for a Receive Location that takes large Messages, it
    /// and its Receive Port switched on, and for a Send Location a Send
    /// Port switched on leaves by — the bound Port named as it, or one
    /// whose `send_locations` names it; the small lane otherwise.
    #[must_use]
    pub fn lane(&self, stage: Stage, name: &str) -> Lane {
        Lane::of(match stage {
            Stage::Receive => self.receive_ports.iter().any(|port| port.takes_large(name)),
            Stage::Send => self.designed_send_ports.iter().any(|port| {
                let leaves = if port.send_locations.is_empty() {
                    port.name == name
                } else {
                    port.send_locations.iter().any(|one| one == name)
                };
                port.allow_large_message && leaves
            }),
            Stage::Process => false,
        })
    }
}
