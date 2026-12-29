//! The compiled calls of a Port and its Location, bound before the listener
//! starts and before anything is sent.

use std::sync::Arc;

use codec::encoding::Encoding;
use configure::step::Steps;
use configure::{ConfiguredLocation, XmipApplication};
use contract::Contract;
use node::Stage;

use super::ReceiveGate;
use crate::budget::Lane;
use crate::execution_tree::ExecutionTree;

mod debatching;
mod execute;
mod opening;

pub(crate) use debatching::Debatching;
pub(crate) use opening::{Level, Units};

enum Action {
    Debatch(Debatching),
    Prepare(Box<dyn prepare::Prepare>),
    Validate(Box<dyn Contract>),
    Promote(Box<promote::Promotion>, bool),
    /// A loaded unit's values into the context.
    #[cfg(feature = "dynamic-loading")]
    Promoted(crate::ffi::loaded_promotion::PromoteStep),
    /// The format it reads and the one it writes, where the call says them.
    Transform(
        Box<dyn transform::Transform>,
        Option<&'static str>,
        Option<&'static str>,
    ),
    Demote(Box<demote::PayloadDemotion>),
    /// A loaded unit's demotion: the content written anew in its format.
    #[cfg(feature = "dynamic-loading")]
    Rewrite(Box<dyn transform::Transform>),
}

#[derive(Clone)]
struct Check {
    at: String,
    /// Whether it is Xmip's own Character Encoding step.
    encodes: bool,
    action: Arc<Action>,
}

/// The ordered calls are opened once and shared by every Message through
/// them.
#[derive(Clone, Default)]
pub struct Contracts(Vec<Check>);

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

impl ReceiveGate {
    /// What this gate's Location attaches by its binding, of the node's own
    /// lists `own`, and by its design in one of `applications`, opened.
    pub(crate) fn open_contracts(
        &mut self,
        (location, own): (&ConfiguredLocation, Steps<'_>),
        tree: &ExecutionTree,
        applications: &[XmipApplication],
        units: Units<'_>,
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
            Some((levels, Steps::of_application(app)))
        } else {
            None
        };
        self.contracts = Contracts::open((location, own), design, self.lane, units)?;
        self.contracts.encoding_said_once(
            location.text_encoding()?,
            &format!("Receive Location '{}'", location.name),
        )?;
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
    /// The calls of the Receive Location `location`: what its binding
    /// attaches of the node's lists `own`, then what its design does, then
    /// its Receive Port's.
    pub(crate) fn open<'a>(
        (location, own): (&'a ConfiguredLocation, Steps<'a>),
        design: Option<([configure::port::receive::Level<'a>; 2], Steps<'a>)>,
        lane: Lane,
        units: impl Into<Units<'a>>,
    ) -> Result<Self, String> {
        let at = format!("Receive Location '{}'", location.name);
        let mut levels = vec![Level {
            at: at.clone(),
            attached: location.attached(),
            steps: own,
            contract: location
                .contract
                .as_deref()
                .map(|name| (name, &location.contract_settings)),
        }];
        if let Some((designed, steps)) = design {
            if location.contract.is_some() && designed[0].contract.is_some() {
                return Err(format!("{at} names a Contract in both design and binding"));
            }
            for (kind, level) in ["Receive Location", "Receive Port"]
                .into_iter()
                .zip(designed)
            {
                let at = format!("{kind} '{}'", level.name);
                if let Some(name) = level.contract
                    && !level.validate
                {
                    return Err(format!(
                        "{at} requires decoding without validation, unsupported for '{name}'"
                    ));
                }
                levels.push(Level {
                    at,
                    attached: level.steps,
                    steps,
                    contract: level.contract.map(|name| (name, level.settings)),
                });
            }
        }
        let checks = Self::opened(&levels, Stage::Receive, units.into())?;
        let streams = checks
            .debatching()
            .is_some_and(|debatch| debatch.delimited().is_some())
            && !checks
                .0
                .iter()
                .any(|check| matches!(check.action.as_ref(), Action::Prepare(_)));
        if lane == Lane::Large && !checks.is_empty() && !streams {
            return Err(format!("{at} needs streaming steps for large Messages"));
        }
        Ok(checks)
    }

    /// Whether a step of it reads or writes text in an encoding of its own,
    /// and so takes or leaves it in UTF-8 on Xmip's side.
    pub(crate) fn encodes(&self) -> bool {
        self.0.iter().any(|check| check.encodes)
    }

    /// Refused where `at` is given the encoding `said` and a step there says
    /// one too: only one of the two can be what the bytes are in.
    pub(crate) fn encoding_said_once(
        &self,
        said: Option<Encoding>,
        at: &str,
    ) -> Result<(), String> {
        let step = self.0.iter().find(|check| check.encodes);
        match step.filter(|_| said.is_some()) {
            Some(step) => Err(format!(
                "{at} is given an encoding, and {} converts one: give only one of them",
                step.at
            )),
            None => Ok(()),
        }
    }

    /// Whether nothing is attached.
    pub(crate) const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn debatching(&self) -> Option<&Debatching> {
        self.0.iter().find_map(|check| match check.action.as_ref() {
            Action::Debatch(debatching) => Some(debatching),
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
                        codec::mime::JSON | codec::mime::XML | codec::mime::CSV => {
                            (Some(media), Some(media))
                        }
                        _ => continue,
                    }
                }
                Action::Transform(_, from, to) => (*from, *to),
                _ => continue,
            };
            if let (Some(actual), Some(input)) = (previous, input)
                && actual != input
            {
                return Err(format!(
                    "{} expects {input} but receives {actual}",
                    check.at
                ));
            }
            previous = output;
        }
        Ok(())
    }
}
