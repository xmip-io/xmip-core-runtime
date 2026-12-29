//! What the Ports and Locations a node starts attach, opened once as it
//! starts, before anything is received or sent (ADR-0066, amendment
//! 2026-10-22; `runtime-model.md` section 20).

use configure::step::Steps;
use configure::{ConfiguredLocation, XmipApplication};
use node::Stage;
use route::Subscriber;

use crate::execution_tree::ExecutionTree;
use crate::receiving::{Contracts, Level, ReceiveGate, Units};
use crate::sending::SendSteps;

/// Each gate's calls opened into it, and what each Send Port and its Send
/// Locations attach: an Application's Ports and Locations of the lists its
/// design declares, `applications`, and a Location's binding of the node's
/// own, `own`.
///
/// # Errors
/// One sentence per Location, or Port and Location, whose calls do not
/// open.
pub(crate) fn opened(
    tree: &ExecutionTree,
    gates: &mut [ReceiveGate],
    (applications, own): (&[XmipApplication], Steps<'_>),
    units: Units<'_>,
) -> Result<Vec<SendSteps>, Vec<String>> {
    let mut problems = Vec::new();
    for (gate, location) in gates.iter_mut().zip(&tree.receive_locations_to_start) {
        if let Err(why) = gate.open_contracts((location, own), tree, applications, units) {
            problems.push(why);
        }
    }
    for location in &tree.send_locations_to_start {
        if let Some(contract) = &location.contract {
            problems.push(format!(
                "the Send Location '{}' names the contract '{contract}', which cannot run on \
                 send yet",
                location.name
            ));
        }
    }
    let mut sends = Vec::new();
    for (port, location, levels) in leaving(tree, applications, own) {
        let opened = sent(&port, tree, &levels, units).and_then(|calls| {
            let at = format!("Send Location '{}'", location.name);
            let declared = (&*tree.designed_send_ports, &*tree.send_port_groups);
            let said = configure::encoding::leaves_in(location, &port, declared)?;
            calls.encoding_said_once(said, &at).map(|()| calls)
        });
        match opened {
            Ok(calls) if calls.is_empty() => {}
            Ok(calls) => sends.push(SendSteps {
                port,
                location: location.name.clone(),
                calls,
            }),
            Err(why) => problems.push(why),
        }
    }
    if problems.is_empty() {
        Ok(sends)
    } else {
        Err(problems)
    }
}

/// Each Send Port with each Send Location this node starts for it, and what
/// the two attach, the Port's first. A Send Location no design's Port names
/// is a Port of its own name.
fn leaving<'a>(
    tree: &'a ExecutionTree,
    applications: &'a [XmipApplication],
    own: Steps<'a>,
) -> Vec<(String, &'a ConfiguredLocation, Vec<Level<'a>>)> {
    let mut leaving = Vec::new();
    for location in &tree.send_locations_to_start {
        let bound = || Level {
            at: format!("Send Location '{}'", location.name),
            attached: location.attached(),
            steps: own,
            contract: None,
        };
        let known = leaving.len();
        for application in applications {
            for port in &application.send_ports {
                let named = if port.send_locations.is_empty() {
                    port.name == location.name
                } else {
                    port.send_locations.contains(&location.name)
                };
                if named {
                    let designed = Level {
                        at: format!("Send Port '{}'", port.name),
                        attached: port.attached(),
                        steps: Steps::of_application(application),
                        contract: None,
                    };
                    let levels = vec![designed, bound()];
                    leaving.push((port.name.clone(), location, levels));
                }
            }
        }
        if leaving.len() == known {
            leaving.push((location.name.clone(), location, vec![bound()]));
        }
    }
    leaving
}

fn sent(
    port: &str,
    tree: &ExecutionTree,
    levels: &[Level<'_>],
    units: Units<'_>,
) -> Result<Contracts, String> {
    let calls = Contracts::opened(levels, Stage::Send, units)?;
    let to = Subscriber::SendPort(port.to_string());
    if !calls.is_empty()
        && configure::takes_large(&to, &tree.designed_send_ports, &tree.send_port_groups)
    {
        return Err(format!(
            "Send Port '{port}' needs streaming steps for large Messages"
        ));
    }
    Ok(calls)
}
