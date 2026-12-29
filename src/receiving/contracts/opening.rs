//! One compiled call opened as the node starts: a level's Contract, and
//! each entry a Port or a Location attaches, of the units this node was
//! built with and of the modules it opened (ADR-0066, amendment 2026-10-22).

use std::sync::Arc;

use abi::UnitCapability;
use configure::LocationSettings;
use configure::step::{Attached, LISTS, StepEntry, Steps};
use contract::ContractFactory;
use node::Stage;
use xcore::settings::Applies;

use super::debatching::Debatching;
use super::{Action, Check, Contracts};
use crate::linked::Linked;

/// Where a unit an entry names is found: linked, or in a module opened.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Units<'a> {
    pub(crate) linked: &'a Linked,
    #[cfg(feature = "dynamic-loading")]
    pub(crate) libraries: Option<&'a crate::library::Libraries>,
}

impl<'a> From<&'a Linked> for Units<'a> {
    fn from(linked: &'a Linked) -> Self {
        Self {
            linked,
            #[cfg(feature = "dynamic-loading")]
            libraries: None,
        }
    }
}

/// One artifact's part of a Message's way in or out: a Location or a Port,
/// what it attaches of its own document's lists, and its Contract.
pub(crate) struct Level<'a> {
    pub(crate) at: String,
    pub(crate) attached: Attached<'a>,
    pub(crate) steps: Steps<'a>,
    pub(crate) contract: Option<(&'a str, &'a LocationSettings)>,
}

impl Contracts {
    /// What `levels` attach, opened at `stage` in the order it runs: on
    /// receive every Preparation Step first, the Debatch, then each level's
    /// Contract, Promotion, Transformation and Demotion; on send each
    /// level's Transformation and Demotion, then every Preparation Step.
    pub(crate) fn opened(
        levels: &[Level<'_>],
        stage: Stage,
        units: Units<'_>,
    ) -> Result<Self, String> {
        let mut checks = Self::default();
        if stage == Stage::Receive {
            checks.prepares(levels, stage, units)?;
            for level in levels {
                if let Some(name) = level.attached.debatch {
                    if checks.debatching().is_some() {
                        return Err("Debatch must be attached at only one receive level".into());
                    }
                    checks.attach(level, (UnitCapability::Debatch, name), stage, units)?;
                }
            }
        }
        for level in levels {
            if let Some((name, settings)) = level.contract {
                checks.add(units.linked.contracts, &level.at, name, settings)?;
            }
            for (capability, name) in [
                (UnitCapability::Promote, level.attached.promote),
                (UnitCapability::Transform, level.attached.transform),
                (UnitCapability::Demote, level.attached.demote),
            ] {
                if let Some(name) = name {
                    checks.attach(level, (capability, name), stage, units)?;
                }
            }
        }
        if stage == Stage::Send {
            checks.prepares(levels, stage, units)?;
        }
        checks.check_formats()?;
        Ok(checks)
    }

    fn prepares(
        &mut self,
        levels: &[Level<'_>],
        stage: Stage,
        units: Units<'_>,
    ) -> Result<(), String> {
        for level in levels {
            for name in level.attached.prepare {
                self.attach(level, (UnitCapability::Prepare, name), stage, units)?;
            }
        }
        Ok(())
    }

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
            encodes: false,
            action: Arc::new(Action::Validate(opened)),
        });
        Ok(())
    }

    fn attach(
        &mut self,
        level: &Level<'_>,
        (capability, name): (UnitCapability, &str),
        stage: Stage,
        units: Units<'_>,
    ) -> Result<(), String> {
        let list = LISTS
            .iter()
            .find(|(_, of, _)| *of == capability)
            .map_or("", |(list, _, _)| *list);
        let entry = level
            .steps
            .entry(list, name)
            .ok_or_else(|| format!("{} names unknown {list} entry '{name}'", level.at))?;
        let at = format!("{} step '{name}'", level.at);
        let action = if entry.module == configure::standard::MODULE {
            units.standard(capability, entry, stage)
        } else {
            units.loaded(capability, entry, stage)
        }
        .map_err(|why| format!("{at}: {why}"))?;
        let encodes = capability == UnitCapability::Prepare
            && entry.module == configure::standard::MODULE
            && entry.unit == prepare::declaration::CHARACTER_ENCODING;
        self.0.push(Check {
            at,
            encodes,
            action: Arc::new(action),
        });
        Ok(())
    }
}

impl Units<'_> {
    /// A unit Xmip itself has, linked into this program.
    fn standard(
        self,
        capability: UnitCapability,
        entry: &StepEntry,
        stage: Stage,
    ) -> Result<Action, String> {
        let given = entry.settings.given();
        let missing = || format!("requires unlinked unit '{}'", entry.unit);
        let text = |key: &str| entry.settings.0.get(key).and_then(|value| value.as_str());
        match capability {
            UnitCapability::Debatch if entry.unit == process::declaration::DEBATCH.name => {
                let limit = |name: &str| {
                    let value = entry.settings.0.get(name);
                    value
                        .ok_or_else(|| format!("needs {name}"))?
                        .as_integer()
                        .ok_or_else(|| format!("needs an integer {name}"))
                };
                crate::split::Records::new(
                    text("delimiter").ok_or_else(|| "needs delimiter".to_string())?,
                    limit("max_records")?,
                    limit("max_record_bytes")?,
                )
                .map(|records| Action::Debatch(Debatching::Delimited(records)))
            }
            UnitCapability::Prepare => prepare::unit(&entry.unit)
                .or_else(|| named(self.linked.prepares, &entry.unit))
                .ok_or_else(missing)?
                .open(stage, &given)
                .map(Action::Prepare),
            UnitCapability::Transform => {
                let unit = transform::unit(&entry.unit)
                    .or_else(|| named(self.linked.transforms, &entry.unit))
                    .ok_or_else(missing)?
                    .open(stage, &given)?;
                let format = |key| match text(key) {
                    Some("json") => Ok(Some(codec::mime::JSON)),
                    Some("xml") => Ok(Some(codec::mime::XML)),
                    Some("csv") => Ok(Some(codec::mime::CSV)),
                    _ => Err(format!("needs a supported '{key}' format")),
                };
                let (from, to) = match entry.unit.as_str() {
                    transform::declaration::CONVERT => (format("from")?, format("to")?),
                    // What a stylesheet or a script writes is its own to say.
                    transform::declaration::STYLESHEET => (Some(codec::mime::XML), None),
                    _ => (None, None),
                };
                Ok(Action::Transform(unit, from, to))
            }
            UnitCapability::Promote => {
                let promotion = self
                    .linked
                    .promotion
                    .filter(|unit| unit.declaration.name == entry.unit)
                    .ok_or_else(missing)?
                    .open(stage, &given)?;
                if promotion.property().starts_with(context::property::OWN) {
                    return Err(OVERWRITES.to_string());
                }
                let metadata = text("language") == Some(promote::declaration::CONTEXT);
                Ok(Action::Promote(promotion, metadata))
            }
            UnitCapability::Demote => self
                .linked
                .demotion
                .filter(|unit| unit.declaration.name == entry.unit)
                .ok_or_else(missing)?
                .open(stage, &given)
                .map(Action::Demote),
            _ => Err(missing()),
        }
    }

    /// A unit of a module this node opened from its library.
    #[cfg(feature = "dynamic-loading")]
    fn loaded(
        self,
        capability: UnitCapability,
        entry: &StepEntry,
        stage: Stage,
    ) -> Result<Action, String> {
        use crate::ffi::loaded_content::ContentStep;
        use crate::ffi::loaded_promotion::PromoteStep;

        let (module, given) = self
            .libraries
            .ok_or_else(|| format!("requires unopened module '{}'", entry.module))?
            .step(entry, capability, stage)?;
        if capability == UnitCapability::Promote {
            return PromoteStep::open(module, stage, &given).map(Action::Promoted);
        }
        let step = ContentStep::open(module, stage, &given)?;
        Ok(match capability {
            UnitCapability::Prepare => Action::Prepare(Box::new(step)),
            UnitCapability::Debatch => Action::Debatch(Debatching::Unit(Arc::new(step))),
            UnitCapability::Demote => Action::Rewrite(Box::new(step)),
            _ => Action::Transform(Box::new(step), None, None),
        })
    }

    #[cfg(not(feature = "dynamic-loading"))]
    #[expect(
        clippy::unused_self,
        reason = "a node without the loader has no module to ask"
    )]
    fn loaded(self, _: UnitCapability, entry: &StepEntry, _: Stage) -> Result<Action, String> {
        Err(format!("requires unlinked module '{}'", entry.module))
    }
}

/// Why a Promotion into one of them is refused.
const OVERWRITES: &str = "cannot overwrite Xmip identity properties";

fn named<T: ?Sized>(
    units: &'static [&'static node::unit::Unit<T>],
    name: &str,
) -> Option<&'static node::unit::Unit<T>> {
    units
        .iter()
        .copied()
        .find(|unit| unit.declaration.name == name)
}
