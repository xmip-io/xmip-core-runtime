//! The work of startup phases 3 to 9 that only the program starting a node
//! can answer (ADR-0018): whether what the configuration names is what the
//! program was built with, which Host Services and capabilities that is, and
//! each Location's transport built once. `running.rs` runs them in order.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use authenticate::Authenticator;
use configure::ConfiguredLocation;
use node::Stage;
use route::{CONTEXT, Gathering, Source, split};
use transport::{Guard, NodeLocation, NodeStart, Pinned};
use xcore::settings::Applies;

use crate::capability_registry::{CapabilityRegistry, Load};
use crate::catalogue::{self, Capability};
use crate::execution_tree::ExecutionTree;
use crate::host::HostService;
use crate::linked::{Linked, LinkedTransport};
use crate::parties::Parties;
use crate::presenting::Held;
use crate::receiving::{ReceiveGate, Receiving};
use crate::running::publication::location;
use crate::sending::{SendGuards, Sending, Sends};

mod large;

/// What startup phase 3 found the configuration needs of what was linked.
pub(crate) struct Checked {
    pub(crate) gates: Vec<ReceiveGate>,
    pub(crate) gathering: Gathering,
    /// The Parties `[[parties]]` declares, each mechanism a declared one.
    pub(crate) parties: Parties,
    /// Each Send Port's guards, its `retry` built as the retry guard the
    /// program linked (ADR-0048, amendment 2026-11-14).
    pub(crate) guards: SendGuards,
}

/// Startup phase 3's checks of what only the program can answer: that every
/// started Location's transport, every accepted mechanism, every mechanism a
/// Party's identity names, every name a filter uses and every Send Port's
/// `retry` is one this node was built with, and every accepted Party one the
/// configuration declares.
pub(crate) fn check(
    tree: &ExecutionTree,
    linked: &Linked,
    applications: &[configure::XmipApplication],
) -> Result<Checked, Vec<String>> {
    let mut problems = linked.clashes();

    for (stage, location) in started(tree) {
        if linked.transport(location).is_none() {
            let carried: Vec<&str> = linked
                .transports
                .iter()
                .flat_map(|linked| linked.schemes().iter().copied())
                .collect();
            problems.push(format!(
                "the {stage} '{}' is entered as {}, and this node carries no transport for \
                 {}://; it carries {}",
                location.name,
                location.address,
                location.scheme(),
                carried.join(", ")
            ));
        }
        if stage == "Send Location"
            && let Some(contract) = &location.contract
        {
            problems.push(format!(
                "the {stage} '{}' names the contract '{contract}', which cannot run on send yet",
                location.name
            ));
        }
    }

    let authenticators: Vec<&dyn Authenticator> =
        linked.authenticators.iter().map(AsRef::as_ref).collect();
    let parties = Parties::of(&tree.parties, &linked.declared()).unwrap_or_else(|refused| {
        problems.extend(refused);
        Parties::default()
    });
    let mut gates = Vec::new();
    // The node's ceiling (`[tuning] whole_chunks`, else its byte budget):
    // what each Location takes of one Message, unless it takes large ones,
    // and what a step holding a Message whole takes at any of them.
    let ceiling = crate::budget::Ceiling::node(&tree.tuning);
    for location in &tree.receive_locations_to_start {
        match ReceiveGate::of(location, &authenticators, &tree.parties) {
            Ok(mut gate) => match crate::sequence::received_at(tree, &location.name) {
                Ok((port, points)) => {
                    gate.port = port;
                    gate.points = points;
                    gate.ceiling = ceiling;
                    gate.lane = tree.lane(Stage::Receive, &location.name);
                    if let Err(why) = gate.open_contracts(location, tree, applications, linked) {
                        problems.push(why);
                    }
                    gates.push(gate);
                }
                Err(why) => problems.push(why),
            },
            Err(refused) => problems.extend(refused),
        }
    }

    // ADR-0066 clause 1: a filter is compiled as the node starts, and one
    // naming what no route technology this node was built with reads is
    // refused now, not at the first Message.
    let sources: Vec<&dyn Source> = linked.sources.iter().map(AsRef::as_ref).collect();
    // What the sequences' keys read of a Message, beside what the filters
    // read: compiled with them, once.
    let destinations = crate::sequence::destinations(tree).unwrap_or_default();
    let read = Gathering::of(&sources, &tree.subscriptions);
    let mut names: Vec<&str> = read.properties().collect();
    let received: Vec<&crate::sequence::Point> = gates
        .iter()
        .flat_map(|gate: &ReceiveGate| gate.points.iter())
        .collect();
    for point in received.into_iter().chain(&destinations) {
        names.extend(point.set.names());
    }
    let gathering = Gathering::new(&sources, &names);
    problems.extend(
        gathering
            .refusals()
            .map(|refused| format!("a Subscription's filter cannot be read: {refused}")),
    );
    problems.extend(large::keyed_whole(
        &large::large_points((&gates, &destinations), tree),
        &gathering,
    ));

    // A Send Port stating `retry` where the program linked no retry guard
    // is refused now, not at its first failed try.
    let guards =
        crate::sending::guards(&tree.designed_send_ports, linked.retry).unwrap_or_else(|refused| {
            problems.extend(refused);
            SendGuards::new()
        });

    if problems.is_empty() {
        Ok(Checked {
            gates,
            gathering,
            parties,
            guards,
        })
    } else {
        Err(problems)
    }
}

/// Startup phase 5: the Host Service this process is, started; any other a
/// Module needs is refused, since this node starts no Host Service of its own
/// yet (ADR-0018 clause 3).
pub(crate) fn start_host_services(services: &mut [HostService]) -> Result<(), Vec<String>> {
    let mut problems = Vec::new();
    for service in services {
        if service.in_process() {
            service.start();
        } else {
            problems.push(format!(
                "{} Module(s) need a {}, a Host Service in a process of its own, and this \
                 node starts none yet",
                service.plan.modules.len(),
                service.plan.host_type
            ));
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems)
    }
}

/// Startup phases 6 and 7 for what was linked, and 7 for what was opened:
/// each technology the configuration uses, loaded once — its declaration
/// carried into the catalogue, so every surface's validation in this process
/// reads it too — and each capability registered once, an opened Module's
/// with the library it was opened from, read against `base`, the folder the
/// node's configuration is in (`crate::library::located`).
pub(crate) fn load(
    tree: &ExecutionTree,
    linked: &Linked,
    gathering: &Gathering,
    base: &Path,
) -> Result<CapabilityRegistry, Vec<String>> {
    let mut registry = CapabilityRegistry::default();
    let mut problems = Vec::new();
    let mut register = |capability: String, module: &str, load: Load| {
        if let Err(problem) = registry.register(&capability, module, load) {
            problems.push(problem);
        }
    };

    let used: BTreeSet<&str> = started(tree)
        .filter_map(|(_, location)| linked.transport(location))
        .map(LinkedTransport::technology)
        .collect();
    for linked in linked
        .transports
        .iter()
        .filter(|t| used.contains(t.technology()))
    {
        catalogue::carry(Capability::Transport, linked.settings(), linked.schemes());
        let technology = linked.technology();
        register(format!("transport:{technology}"), technology, Load::Linked);
    }

    let read: BTreeSet<&str> = gathering
        .properties()
        .map(|property| split(property).0)
        .filter(|technology| *technology != CONTEXT)
        .collect();
    for source in linked
        .sources
        .iter()
        .filter(|s| read.contains(s.technology()))
    {
        register(
            format!("route:{}", source.technology()),
            source.technology(),
            Load::Linked,
        );
    }

    let accepted: BTreeSet<&str> = tree
        .receive_locations_to_start
        .iter()
        .flat_map(|location| location.accept.mechanism.iter().map(String::as_str))
        .collect();
    for mechanism in &accepted {
        register(format!("authenticate:{mechanism}"), mechanism, Load::Linked);
    }
    for policy in &linked.policies {
        register(
            format!("authorize:{}", policy.name()),
            policy.name(),
            Load::Linked,
        );
    }
    for identifier in &linked.transport_identifiers {
        let mechanism = identifier.mechanism();
        let name = mechanism.name();
        register(format!("identify:transport:{name}"), name, Load::Linked);
    }
    for identifier in &linked.message_identifiers {
        let mechanism = identifier.mechanism();
        let name = mechanism.name();
        register(format!("identify:message:{name}"), name, Load::Linked);
    }

    for module in &tree.modules_to_start {
        let path = crate::library::located(module, base).unwrap_or_default();
        if let Err(problem) = registry.register_module(&module.manifest, &Load::Library(path)) {
            problems.push(problem);
        }
    }

    if problems.is_empty() {
        Ok(registry)
    } else {
        Err(problems)
    }
}

/// What phase 9 hands the Locations it opens: the Receive Locations' gates,
/// the guard their receives terminate TLS with, the keys their far ends are
/// held to, what the Locations of the node share, where the secrets they
/// present are read — the Administration Database's, and Xmip's own
/// certificate where the node names one — and the node's Clock.
pub(crate) type Handed<'a> = (
    Vec<ReceiveGate>,
    Option<&'a Guard>,
    &'a Arc<Pinned>,
    &'a Arc<dyn transport::Sharing>,
    Held,
    &'a Arc<dyn xcore::Clock>,
);

/// Startup phase 9's first half: each started Location's transport built
/// once, from its address and settings, given the node's location and this
/// start of it, `start`, every Location the same (the owner's *Option A*,
/// 2026-10-03: the runtime gives every transport its node's identity once,
/// as it builds it; ADR-0024, amendment 2026-11-22), and the guard its
/// receives terminate TLS with where the node has one, the most one
/// caller's turn on its receives takes (`[tuning] receive_turn`), and the
/// identities it presents, its own secret or, a Send Location, the first
/// holder its Send Port, Group or Xmip's own names (ADR-0019 clause 3,
/// amendment 2026-12-03; `crate::presenting`), each secret read from `held`
/// as it connects, and held to the direction it serves; each Receive
/// Location listening once built (`crate::linked::built_on`; the owner,
/// 2026-11-16, *Bind at open*), a port that is taken refusing the start
/// here, naming the Location, the address and the port; the Send Ports
/// with `guards`, as phase 3 built them ([`check`]).
pub(crate) fn open(
    tree: &ExecutionTree,
    linked: &Linked,
    (gates, guard, pins, sharing, held, clock): Handed<'_>,
    (guards, start): (SendGuards, u128),
) -> Result<(Vec<Receiving>, Sends), Vec<String>> {
    let at = location(&tree.service.cluster_name, &tree.service.node_name);
    let node = NodeStart::new(NodeLocation::new(at), start);
    let mut problems = Vec::new();
    let mut built = |location: &ConfiguredLocation, side: Applies| {
        let technology = linked.transport(location)?;
        let on_send = (side == Applies::Send).then_some(tree);
        let named = (technology.technology(), technology.frames());
        let linking = (&held, linked.linking());
        let resolved = crate::presenting::resolved(location, on_send, named, linking);
        let (presentation, presenting) = resolved.map_err(|why| problems.push(why)).ok()?;
        let (turn, presenting) = (tree.tuning.receive_turn, (presenting, &linked.presenters));
        let on = (&node, guard, pins, sharing, presenting, turn, clock);
        match technology.open(location, side, on) {
            Ok(transport) => {
                let (serves, act) = match side {
                    Applies::Receive => (transport.directions().receives(), "receive"),
                    _ => (transport.directions().sends(), "send"),
                };
                if serves {
                    let target = technology.target(location).to_string();
                    Some((transport, target, presentation))
                } else {
                    let name = technology.technology();
                    problems.push(format!(
                        "the Location '{}': {name} does not {act} (ADR-0010)",
                        location.name
                    ));
                    None
                }
            }
            Err(failure) => {
                problems.push(format!(
                    "the Location '{}': {}",
                    location.name, failure.message
                ));
                None
            }
        }
    };

    let receiving: Vec<Receiving> = tree
        .receive_locations_to_start
        .iter()
        .zip(gates)
        .filter_map(|(configured, gate)| {
            built(configured, Applies::Receive).map(|(transport, _, _)| Receiving {
                configured: configured.clone(),
                gate,
                transport,
                limits: tree.tuning.receive(),
                pace: tree.tuning.pace(),
                audit: linked.audit.clone(),
            })
        })
        .collect();
    let locations = tree
        .send_locations_to_start
        .iter()
        .filter_map(|configured| {
            // A Send Location's presentation is always resolved.
            let (transport, target, presents) = built(configured, Applies::Send)?;
            Some(Sending {
                configured: configured.clone(),
                target,
                presents: presents?,
                transport,
            })
        })
        .collect();

    let sends = Sends {
        locations,
        groups: tree.send_port_groups.clone(),
        ports: tree.designed_send_ports.clone(),
        // A destination naming a Correlation the cluster does not declare
        // was refused as the configuration was bound (`configure::correlation`).
        points: crate::sequence::destinations(tree).unwrap_or_default(),
        guards,
    };
    problems.extend(large::gathering_large(&sends));
    if problems.is_empty() {
        Ok((receiving, sends))
    } else {
        Err(problems)
    }
}

/// Every Location the tree starts, with its stage.
fn started(tree: &ExecutionTree) -> impl Iterator<Item = (&'static str, &ConfiguredLocation)> {
    tree.receive_locations_to_start
        .iter()
        .map(|location| ("Receive Location", location))
        .chain(
            tree.send_locations_to_start
                .iter()
                .map(|location| ("Send Location", location)),
        )
}
