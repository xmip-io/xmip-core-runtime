//! A cluster's complete configured topology, independent of node availability.

use crate::configured_subscription::ConfiguredSubscription;
use configure::{Bound, ConfiguredLocation};
use node::Stage;
use observe::snapshot::HealthRecord;
use observe::topology::{Origin, Topology, draw, party, relate};
use observe::{Health, Publication, Snapshot};
use std::path::Path;

const PREVIEW: &str = "Configured routing; live observations are separate";

#[cfg(test)]
mod tests;

/// Draw every configured node and route through the runtime's parser and binding.
///
/// # Errors
/// A cluster or its referenced firewall cannot be read, placed or bound.
pub fn publication(configuration: &Path, text: &str) -> Result<Publication, String> {
    projected(configuration, text, "")
}

/// Draw configured relationships using live Storage standing when available.
///
/// # Errors
/// The configuration, its dependencies or the supplied publication cannot be read.
pub fn projected(configuration: &Path, text: &str, observed: &str) -> Result<Publication, String> {
    let mut source = text.to_string();
    let cluster =
        configure::cluster::cluster_name(&source)?.ok_or("the configuration names no cluster")?;
    let short_name =
        configure::service::short_name(&source)?.map_or_else(|| cluster.clone(), String::from);
    let root = format!("xmip:///{cluster}");
    let firewall = configure::cluster::environment_file(&source, "firewall")?
        .map(|file| {
            std::fs::read_to_string(configuration.with_file_name(file))
                .map_err(|why| why.to_string())
        })
        .transpose()?
        .map(|text| xfirewall::Firewall::read(&text))
        .transpose()?;
    if let Some(firewall) = &firewall {
        firewall.agrees(&source)?;
    }
    let runs = configure::placed::running::runs(&source)?;
    if !runs.bound && !runs.running.is_empty() {
        let firewall = firewall
            .as_ref()
            .ok_or("unbound configuration requires its referenced firewall file")?;
        let far_ends = firewall
            .far_ends(xfirewall::Direction::Outbound)
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>();
        source = configure::placed::at_far_ends(
            &source,
            &configure::cluster::nodes(&source)?,
            &far_ends,
            true,
            Some(firewall),
        )?;
    }
    let storage = configure::redundancy::storage(&source)?;
    let places = &storage.nodes;
    let capabilities = configure::cluster::capabilities(&source)?;
    let members: Vec<relate::Member> = capabilities
        .iter()
        .map(|(name, capability)| {
            let place = places
                .iter()
                .find(|(node, _)| node == name)
                .map(|(_, at)| *at);
            relate::Member::new(name, capability.roles(), place)
        })
        .collect();
    let mut snapshot = Snapshot::new();
    let mut bound = Vec::new();
    for (name, capability) in capabilities {
        let sliced = configure::cluster::slice(&source, &name)?;
        let document = configure::parse_toml(&sliced)?;
        let applications = configure::section::applications(&sliced)?;
        let binding = configure::bind(&document, &applications).map_err(|why| why.join("\n"))?;
        let scope = format!("{root}/node/{name}");
        record(
            &mut snapshot,
            observe::capability::scope(&scope),
            capability.evidence(),
        );
        record(&mut snapshot, scope.clone(), PREVIEW.to_string());
        for configured in applications.iter().flat_map(ConfiguredSubscription::routes) {
            let configured = configured.with_bindings(&document.applications);
            snapshot.record_subscription(observe::Subscription {
                node: scope.clone(),
                name: configured.name().to_string(),
                destination: configured.destination(),
                filter: configured.subscription.filter.to_string(),
                application: configured.application,
                send_ports: configured.ports,
                destination_nodes: configured.destination_nodes,
                ..observe::Subscription::default()
            });
        }
        for location in &binding.receive_locations {
            record(
                &mut snapshot,
                format!("{scope}/ReceiveLocation/{}/transport", location.name),
                format!("{PREVIEW}; bound at {}", location.address),
            );
        }
        for location in &binding.send_locations {
            record(
                &mut snapshot,
                format!("{scope}/SendPort/{}/transport", location.name),
                format!("{PREVIEW}; bound at {}", location.address),
            );
        }
        bound.push((name, binding));
    }
    let mut topology = Topology {
        source: format!("{}: {PREVIEW}", configuration.display()),
        nodes: draw::members(&snapshot, &root, &members),
        links: relate::relations(&root, &members, &snapshot),
        ..Topology::default()
    };
    topology
        .links
        .extend(relate::witness_links(&members, storage.witness_host()));
    for (name, binding) in &bound {
        external(&snapshot, &root, name, binding, &mut topology);
    }
    if !observed.is_empty()
        && let Some(live) = Publication::read(observed)?.topology
    {
        for node in &mut topology.nodes {
            node.standing = live
                .nodes
                .iter()
                .find(|seen| seen.id == node.id)
                .and_then(|seen| seen.standing);
        }
    }
    relate::carried(&mut topology);
    for node in &mut topology.nodes {
        node.origin = Origin::Configured;
        node.evidence = format!("{PREVIEW}; {}", node.evidence);
    }
    for link in &mut topology.links {
        link.origin = Origin::Configured;
        link.evidence = format!("{PREVIEW}; {}", link.evidence);
    }
    Ok(Publication::whole(PREVIEW, &root, &snapshot)
        .with_naming(Some(observe::Naming {
            short_name,
            file: configuration.to_string_lossy().into_owned(),
        }))
        .with_topology(Some(topology)))
}
fn record(snapshot: &mut Snapshot, scope: String, evidence: String) {
    snapshot.record_health(HealthRecord {
        scope,
        health: Health::Paused,
        severity: 30,
        evidence,
        observed_unix_nanos: 0,
    });
}

fn external(snapshot: &Snapshot, root: &str, name: &str, binding: &Bound, topology: &mut Topology) {
    if binding.receive_locations.is_empty() && binding.send_locations.is_empty() {
        return;
    }
    let mut transports = Vec::new();
    let mut peers = Peers::default();
    for (stage, locations) in [
        (Stage::Receive, &binding.receive_locations),
        (Stage::Send, &binding.send_locations),
    ] {
        for location in locations {
            transports.push((location.name.clone(), location.address.clone()));
            peers.record(stage, &location.name, location);
        }
    }
    party::facing_with(
        snapshot,
        root,
        &[name],
        (&transports, &[]),
        &peers.endpoints,
        topology,
    );
}

/// Both configured and running views group Locations by external machine
/// when bound, otherwise by declared source. Keep structured names until
/// all Locations sharing a machine have contributed their Parties.
#[derive(Default)]
pub(crate) struct Peers {
    machines: Vec<(Stage, configure::ExternalPeer)>,
    pub(crate) endpoints: Vec<party::External>,
}

impl Peers {
    pub(crate) fn record(&mut self, stage: Stage, endpoint: &str, location: &ConfiguredLocation) {
        let source = if stage == Stage::Receive {
            location.source_party()
        } else {
            None
        };
        let (name, label) = if let Some(machine) = &location.external_peer {
            let previous = self
                .machines
                .iter_mut()
                .find(|(side, peer)| *side == stage && peer.name == machine.name);
            let peer = match previous {
                Some((_, peer)) => peer,
                None => &mut self.machines.push_mut((stage, machine.clone())).1,
            };
            for party in machine.parties.iter().map(String::as_str).chain(source) {
                if !peer.parties.iter().any(|known| known == party) {
                    peer.parties.push(party.to_string());
                }
            }
            let label = peer.label();
            for entry in &mut self.endpoints {
                if entry.stage == stage && entry.name == peer.name {
                    entry.label.clone_from(&label);
                }
            }
            (peer.name.clone(), label)
        } else if let Some(party) = source {
            (party.to_string(), party.to_string())
        } else {
            return;
        };
        self.endpoints.push(party::External {
            stage,
            endpoint: endpoint.to_string(),
            name,
            label,
        });
    }
}
