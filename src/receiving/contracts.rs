//! A Receive Location's validators, bound before the listener starts.

use std::sync::Arc;

use configure::{ConfiguredLocation, LocationSettings, XmipApplication};
use contract::{Contract, ContractFactory};
use xcore::settings::Applies;

use super::ReceiveGate;
use crate::budget::Lane;
use crate::execution_tree::ExecutionTree;
use crate::linked::Linked;

mod execute;
mod format;

enum Action {
    Debatch(crate::split::Records),
    Prepare(Box<dyn prepare::Prepare>),
    Validate(Box<dyn Contract>),
    Promote(Box<promote::Promotion>, bool),
    Transform(Box<dyn transform::Transform>, &'static str, &'static str),
    Demote(Box<demote::PayloadDemotion>),
}

#[derive(Clone)]
struct Check {
    at: String,
    action: Arc<Action>,
}

/// The ordered calls are opened once and shared by arrivals at this gate.
#[derive(Clone, Default)]
pub struct Contracts(Vec<Check>, format::Formats);

impl std::fmt::Debug for Contracts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|c| &c.at))
            .finish()
    }
}

impl PartialEq for Contracts {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(&other.0)
                .all(|(a, b)| Arc::ptr_eq(&a.action, &b.action))
    }
}

impl Eq for Contracts {}

impl Contracts {
    fn add(
        &mut self,
        factories: &[&dyn ContractFactory],
        at: &str,
        name: &str,
        settings: &LocationSettings,
    ) -> Result<(), String> {
        let at = format!("{at} Contract '{name}'");
        let mut matching = factories.iter().filter(|factory| {
            factory.technology() == name || factory.settings().technology == name
        });
        let factory = matching
            .next()
            .ok_or_else(|| format!("{at} has no linked Contract technology"))?;
        if matching.next().is_some() {
            return Err(format!("{at} names more than one linked technology"));
        }
        let opened = factory
            .open(Applies::Receive, &settings.given())
            .map_err(|why| format!("{at}: {why}"))?;
        self.0.push(Check {
            at,
            action: Arc::new(Action::Validate(opened)),
        });
        Ok(())
    }

    fn attach(
        &mut self,
        linked: &Linked,
        steps: configure::step::Steps<'_>,
        at: &str,
        list: &str,
        name: &str,
    ) -> Result<(), String> {
        let entry = steps
            .entry(list, name)
            .ok_or_else(|| format!("{at} names unknown {list} entry '{name}'"))?;
        let at = format!("{at} step '{name}'");
        if entry.module != configure::standard::MODULE {
            return Err(format!("{at} requires unlinked module '{}'", entry.module));
        }
        let given = entry.settings.given();
        let stage = node::Stage::Receive;
        let missing = || format!("{at} requires unlinked unit '{}'", entry.unit);
        let action = match list {
            "debatches" if entry.unit == process::declaration::DEBATCH.name => {
                let settings = &entry.settings.0;
                let delimiter = settings
                    .get("delimiter")
                    .and_then(|v| v.as_str())
                    .ok_or_else(missing)?;
                let limit = |name: &str| {
                    settings
                        .get(name)
                        .ok_or_else(|| format!("{at} needs {name}"))?
                        .as_integer()
                        .ok_or_else(|| format!("{at} needs an integer {name}"))
                };
                Action::Debatch(crate::split::Records::new(
                    delimiter,
                    limit("max_records")?,
                    limit("max_record_bytes")?,
                )?)
            }
            "preparation_steps" => Action::Prepare(
                prepare::unit(&entry.unit)
                    .ok_or_else(missing)?
                    .open(stage, &given)?,
            ),
            "transformations" if entry.unit == transform::declaration::CONVERT => {
                let unit = transform::unit(&entry.unit)
                    .ok_or_else(missing)?
                    .open(stage, &given)?;
                let format = |key| match entry.settings.0.get(key).and_then(|v| v.as_str()) {
                    Some("json") => Ok("application/json"),
                    Some("xml") => Ok("application/xml"),
                    Some("csv") => Ok("text/csv"),
                    _ => Err(format!("{at} needs a supported '{key}' format")),
                };
                Action::Transform(unit, format("from")?, format("to")?)
            }
            "promotions" => {
                let unit = linked
                    .promotion
                    .filter(|u| u.declaration.name == entry.unit)
                    .ok_or_else(missing)?;
                let promotion = unit.open(stage, &given)?;
                if promotion.property().starts_with("xmip.") {
                    return Err(format!("{at} cannot overwrite Xmip identity properties"));
                }
                let metadata = entry.settings.0.get("language").and_then(|v| v.as_str())
                    == Some(promote::declaration::CONTEXT);
                Action::Promote(promotion, metadata)
            }
            "demotions" => Action::Demote(
                linked
                    .demotion
                    .filter(|u| u.declaration.name == entry.unit)
                    .ok_or_else(missing)?
                    .open(stage, &given)?,
            ),
            _ => return Err(missing()),
        };
        self.0.push(Check {
            at,
            action: Arc::new(action),
        });
        Ok(())
    }
}

impl ReceiveGate {
    pub(crate) fn open_contracts(
        &mut self,
        location: &ConfiguredLocation,
        tree: &ExecutionTree,
        applications: &[XmipApplication],
        linked: &Linked,
    ) -> Result<(), String> {
        let mut ports = tree.receive_ports.iter().filter(|port| {
            port.receive_locations
                .iter()
                .any(|l| l.name == location.name)
        });
        let design = if let Some(port) = ports.next() {
            if ports.next().is_some() {
                return Err(format!("ambiguous Receive Location '{}'", location.name));
            }
            let app = applications
                .iter()
                .find(|app| app.name == port.application)
                .ok_or_else(|| format!("no Application '{}'", port.application))?;
            let levels = app.receive_levels(&location.name).ok_or_else(|| {
                format!(
                    "no receive design for '{}' in '{}'",
                    location.name, port.application
                )
            })?;
            Some((levels, configure::step::Steps::of_application(app)))
        } else {
            None
        };
        self.contracts = Contracts::open(location, design, self.lane, linked)?;
        if let Some(depth) = tree
            .receive_ports
            .iter()
            .flat_map(|port| &port.receive_locations)
            .find(|l| l.name == location.name)
            .and_then(|l| l.depth)
            && depth != configure::port::Depth::Context
            && self
                .contracts
                .0
                .iter()
                .any(|call| !matches!(call.action.as_ref(), Action::Promote(_, true)))
        {
            return Err(format!(
                "Receive Location '{}' needs depth = 'context' for content steps",
                location.name
            ));
        }
        Ok(())
    }
}

impl Contracts {
    pub(crate) fn open(
        location: &ConfiguredLocation,
        design: Option<(
            [configure::port::receive::Level<'_>; 2],
            configure::step::Steps<'_>,
        )>,
        lane: Lane,
        linked: &Linked,
    ) -> Result<Self, String> {
        let factories = linked.contracts;
        let mut checks = Self(Vec::new(), format::Formats::linked(factories));
        let kinds = ["Receive Location", "Receive Port"];
        if let Some((levels, steps)) = &design {
            for (kind, level) in kinds.into_iter().zip(levels) {
                let at = format!("{kind} '{}'", level.name);
                for name in level.steps.prepare {
                    checks.attach(linked, *steps, &at, "preparation_steps", name)?;
                }
            }
        }
        if let Some((levels, steps)) = &design {
            for (kind, level) in kinds.into_iter().zip(levels) {
                if let Some(name) = level.steps.debatch {
                    if checks.records().is_some() {
                        return Err("Debatch must be attached at only one receive level".into());
                    }
                    checks.attach(
                        linked,
                        *steps,
                        &format!("{kind} '{}'", level.name),
                        "debatches",
                        name,
                    )?;
                }
            }
        }
        if let Some(name) = &location.contract {
            let at = format!("Receive Location '{}'", location.name);
            if design
                .as_ref()
                .is_some_and(|(levels, _)| levels[0].contract.is_some())
            {
                return Err(format!("{at} names a Contract in both design and binding"));
            }
            checks.add(factories, &at, name, &location.contract_settings)?;
        }
        if let Some((levels, steps)) = design {
            for (kind, level) in kinds.into_iter().zip(levels) {
                let at = format!("{kind} '{}'", level.name);
                if let Some(name) = level.contract {
                    if !level.validate {
                        return Err(format!(
                            "{at} requires decoding without validation, unsupported for '{name}'"
                        ));
                    }
                    checks.add(factories, &at, name, level.settings)?;
                }
                for (list, call) in [
                    ("promotions", level.steps.promote),
                    ("transformations", level.steps.transform),
                    ("demotions", level.steps.demote),
                ] {
                    if let Some(name) = call {
                        checks.attach(linked, steps, &at, list, name)?;
                    }
                }
            }
        }
        if lane == Lane::Large
            && !checks.0.is_empty()
            && (checks.records().is_none()
                || checks
                    .0
                    .iter()
                    .any(|c| matches!(c.action.as_ref(), Action::Prepare(_))))
        {
            return Err(format!(
                "Receive Location '{}' needs streaming steps for large Messages",
                location.name
            ));
        }
        checks.check_formats()?;
        Ok(checks)
    }

    pub(crate) fn records(&self) -> Option<&crate::split::Records> {
        self.0.iter().find_map(|check| match check.action.as_ref() {
            Action::Debatch(records) => Some(records),
            _ => None,
        })
    }

    fn check_formats(&self) -> Result<(), String> {
        let mut previous = None;
        for check in &self.0 {
            let (input, output) = match check.action.as_ref() {
                Action::Validate(contract) => {
                    let media = contract.descriptor().representation.as_str();
                    match media {
                        "application/json" | "application/xml" | "text/csv" => (media, media),
                        _ => continue,
                    }
                }
                Action::Transform(_, from, to) => (*from, *to),
                _ => continue,
            };
            if let Some(actual) = previous
                && actual != input
            {
                return Err(format!(
                    "{} expects {input} but receives {actual}",
                    check.at
                ));
            }
            previous = Some(output);
        }
        Ok(())
    }
}
