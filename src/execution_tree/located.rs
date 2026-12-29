//! Where a Location the tree knows is published beneath its node, by kind
//! and name, the Port it belongs to, and which it knows and does not start.

use configure::contact::Contact;
use configure::{BoundReceivePort, DesignedReceiveLocation, DesignedSendPort};
use node::Stage;
use node::artifact::{self, ArtifactKind};

use super::ExecutionTree;
use crate::budget::Lane;

impl ExecutionTree {
    /// Each Location the node knows and does not start, where it is
    /// published beneath its node ([`ExecutionTree::scoped`]).
    #[must_use]
    pub fn not_started(&self) -> Vec<String> {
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
            .map(|(stage, name)| self.scoped(stage, name))
            .collect()
    }

    /// Whom to ask about each Receive Location the node starts and each Send
    /// Port of its Applications, in words, by where it is published beneath
    /// its node: its own `contact`, else its Party's (`configure::contact`).
    #[must_use]
    pub fn contacts(&self) -> Vec<(String, String)> {
        let receive = self.receive_locations_to_start.iter().filter_map(|at| {
            let own = self.receive_contacts.iter().find(|(of, _)| *of == at.name);
            let own = own.map(|(_, whom)| whom.as_str());
            let asked = Contact::of(own, at.source_party(), &self.parties)?;
            Some((self.scoped(Stage::Receive, &at.name), asked.said()))
        });
        let send = self.designed_send_ports.iter().filter_map(|port| {
            let own = port.contact.as_deref();
            let asked = Contact::of(own, port.party.as_deref(), &self.parties)?;
            let at = artifact::relative(ArtifactKind::SendPort, &port.name);
            Some((at, asked.said()))
        });
        receive.chain(send).collect()
    }

    /// Where the Location `name` of `stage` is published beneath its node,
    /// by kind and name (ADR-0027, amendment 2026-12-09): a Receive
    /// Location beneath its Receive Port,
    /// `ReceivePort/Orders/ReceiveLocation/OrdersIn`; a Send Location
    /// beneath the Send Port it leaves by, even where the two share a name,
    /// `SendPort/Billing/SendLocation/Billing`; a Location of no Port by
    /// itself, `ReceiveLocation/<name>`; and on the process stage a Work
    /// Process. With no scope above it: a publisher writes its node's
    /// before it.
    #[must_use]
    pub fn scoped(&self, stage: Stage, name: &str) -> String {
        let (port, location) = match stage {
            Stage::Receive => (ArtifactKind::ReceivePort, ArtifactKind::ReceiveLocation),
            Stage::Send => (ArtifactKind::SendPort, ArtifactKind::SendLocation),
            Stage::Process => return artifact::relative(ArtifactKind::WorkProcess, name),
        };
        let own = artifact::relative(location, name);
        match self.port(stage, name) {
            Some(named) => format!("{}/{own}", artifact::relative(port, named)),
            None => own,
        }
    }

    /// The lane the Location `name` of `stage` takes (open problem 256):
    /// the large lane for a Receive Location that takes large Messages, it
    /// and its Receive Port switched on, and for a Send Location a Send
    /// Port switched on leaves by (`leaves_by`); the small lane otherwise.
    #[must_use]
    pub fn lane(&self, stage: Stage, name: &str) -> Lane {
        Lane::of(match stage {
            Stage::Receive => self.receive_ports.iter().any(|port| port.takes_large(name)),
            Stage::Send => self
                .designed_send_ports
                .iter()
                .any(|port| port.allow_large_message && leaves_by(port, name)),
            Stage::Process => false,
        })
    }

    /// The Port the Location `name` of `stage` belongs to, as configured: a
    /// Receive Location's Receive Port ([`ExecutionTree::received_at`]), a
    /// Send Location's Send Port, the first it leaves by (`leaves_by`);
    /// none for a Location of no Port and for the process stage. An
    /// Instance's URI names it (ADR-0066, amendment 2026-12-09).
    #[must_use]
    pub fn port(&self, stage: Stage, name: &str) -> Option<&str> {
        match stage {
            Stage::Receive => self.received_at(name).map(|(port, _)| port.name.as_str()),
            Stage::Send => self
                .designed_send_ports
                .iter()
                .find(|port| leaves_by(port, name))
                .map(|port| port.name.as_str()),
            Stage::Process => None,
        }
    }

    /// The Receive Port the Receive Location `name` is at, with the
    /// Location as the Port designs it; none where no Port the node binds
    /// holds it.
    #[must_use]
    pub fn received_at(&self, name: &str) -> Option<(&BoundReceivePort, &DesignedReceiveLocation)> {
        self.receive_ports.iter().find_map(|port| {
            port.receive_locations
                .iter()
                .find(|designed| designed.name == name)
                .map(|designed| (port, designed))
        })
    }
}

/// Whether the Send Location `name` leaves by the Send Port `port`: the
/// bound Port named as it, where the Port names no Send Location, or one
/// whose `send_locations` names it.
fn leaves_by(port: &DesignedSendPort, name: &str) -> bool {
    if port.send_locations.is_empty() {
        port.name == name
    } else {
        port.send_locations.iter().any(|one| one == name)
    }
}
