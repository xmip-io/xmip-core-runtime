//! An operator's acts on the debugger (`super`), taken at any node and
//! audited there with who did them.

use std::collections::BTreeMap;

use debugger::{Breakpoint, Change, Read, Which, of_subscription, subscription};
use xcore::told::told;
use xcore::{ExecutionPhase, IdGenerator as _, Severity, UuidV7Generator, XmipJourneyId};

use super::Debugging;

impl Debugging {
    /// The debugger activated for the cluster by `who`, or deactivated,
    /// every paused Journey resumed: what came of it, in words.
    ///
    /// # Errors
    ///
    /// FAILED, in words, where Xmip Storage did not take it.
    pub fn activate(&self, active: bool, who: &str) -> Result<String, String> {
        let by = who.to_string();
        let (act, change) = if active {
            ("activate", Change::Activate { by })
        } else {
            ("deactivate", Change::Deactivate { by })
        };
        let cluster = &self.cluster;
        let said = match (self.changed(act, &change)?, active) {
            (true, true) => format!("The debugger of {cluster} is active, by {who}"),
            (false, true) => return Ok(format!("The debugger of {cluster} was active already")),
            (true, false) => format!(
                "The debugger of {cluster} is not active, by {who}; every paused Journey goes on"
            ),
            (false, false) => return Ok(format!("The debugger of {cluster} was not active")),
        };
        self.acted(act, cluster, who, &said);
        Ok(said)
    }

    /// `breakpoint` set by `who`, under an identifier of its own where it
    /// brings none: that identifier, and what came of it in words. It may be
    /// set before the debugger is active, and pauses nothing until then.
    ///
    /// # Errors
    ///
    /// REFUSED, in words, a breakpoint that cannot be: a scope that is no
    /// Subscription of this cluster, or an Expression that does not parse;
    /// FAILED where Xmip Storage did not take it.
    pub fn set(&self, breakpoint: Breakpoint, who: &str) -> Result<(u128, String), String> {
        let refused = |why: String| format!("REFUSED: {why}");
        breakpoint.checked().map_err(refused)?;
        let (at, name) = subscription(&breakpoint.scope).unwrap_or_default();
        let ours = at == self.cluster || at.starts_with(&format!("{}/node/", self.cluster));
        if !ours {
            let why = format!("{} is not in {}", breakpoint.scope, self.cluster);
            return Err(refused(why));
        }
        let known = |names: &Vec<String>| names.iter().any(|known| known == name);
        if !self.subscriptions.as_ref().is_none_or(known) {
            return Err(refused(format!("no Subscription '{name}' is configured")));
        }
        let id = match breakpoint.id {
            0 => UuidV7Generator.next_u128(),
            id => id,
        };
        let scope = breakpoint.scope.clone();
        let set = Breakpoint {
            id,
            by: who.to_string(),
            ..breakpoint
        };
        self.changed("set", &Change::Set(set))?;
        let said = format!("The breakpoint {id:032x} is set on {scope} by {who}");
        self.acted("set", &scope, who, &said);
        Ok((id, said))
    }

    /// Whether it is the debugger of the cluster at `scope`.
    pub(crate) fn is_of(&self, scope: &str) -> bool {
        scope.trim_end_matches('/') == self.cluster
    }

    /// The Debug of a Subscription: a breakpoint on `name` in the whole
    /// cluster, set by `who`.
    ///
    /// # Errors
    ///
    /// REFUSED while the debugger is not active, and as [`Debugging::set`].
    pub fn debug(&self, name: &str, who: &str) -> Result<String, String> {
        if !self.read(Read::default())?.activation.active {
            return Err(format!(
                "REFUSED: the debugger of {} is not active; activate it first",
                self.cluster
            ));
        }
        let breakpoint = Breakpoint {
            scope: of_subscription(&self.cluster, name),
            ..Breakpoint::default()
        };
        self.set(breakpoint, who).map(|(_, said)| said)
    }

    /// The breakpoint `id` removed by `who`; a Journey paused at it stays
    /// so until resumed.
    ///
    /// # Errors
    ///
    /// REFUSED where there is none; FAILED where Xmip Storage did not take
    /// it.
    pub fn remove(&self, breakpoint: u128, who: &str) -> Result<String, String> {
        if !self.changed("remove", &Change::Remove { breakpoint })? {
            return Err(format!("REFUSED: no breakpoint {breakpoint:032x} is set"));
        }
        let said = format!("The breakpoint {breakpoint:032x} is removed by {who}");
        self.acted("remove", &format!("{breakpoint:032x}"), who, &said);
        Ok(said)
    }

    /// The paused Journey `journey` resumed by `who`: it goes on from where
    /// it paused, on whichever node takes it.
    ///
    /// # Errors
    ///
    /// REFUSED where it is not paused; FAILED where Xmip Storage did not
    /// take it.
    pub fn resume(&self, journey: u128, who: &str) -> Result<String, String> {
        let by = who.to_string();
        let id = XmipJourneyId::new(journey);
        if !self.changed("resume", &Change::Resume { journey, by })? {
            return Err(format!("REFUSED: the Journey {id} is not paused"));
        }
        let said = format!("The Journey {id} resumed by {who}; it goes on from where it paused");
        self.acted("resume", &id.to_string(), who, &said);
        Ok(said)
    }

    /// Whether the Journey `journey` is paused, a Resume of it the
    /// debugger's to take.
    ///
    /// # Errors
    ///
    /// FAILED where Xmip Storage did not answer.
    pub fn holds(&self, journey: u128) -> Result<bool, String> {
        let which = Which::One(journey);
        let read = Read {
            which,
            ..Read::default()
        };
        let standing = self.read(read)?;
        let paused = |one: &debugger::XmipPausedJourney| !one.goes_on(&standing.activation);
        Ok(standing.paused.iter().any(paused))
    }

    fn changed(&self, act: &str, change: &Change) -> Result<bool, String> {
        self.storage.change_debugger(change).map_err(|why| {
            self.failed(&format!("debugger.{act}"), &why.to_string());
            format!("FAILED: Xmip Storage did not take it, and nothing changed: {why}")
        })
    }

    fn acted(&self, act: &str, on: &str, who: &str, said: &str) {
        let properties = BTreeMap::from([
            ("node".to_string(), self.node.clone()),
            ("on".to_string(), on.to_string()),
            ("by".to_string(), who.to_string()),
        ]);
        self.recorded(act, Some(said), properties);
    }

    /// `paused` shown to `who`, its content with it.
    pub(super) fn shown(&self, paused: &debugger::XmipPausedJourney, who: &str) {
        let id = XmipJourneyId::new(paused.journey).to_string();
        let said = format!("The paused Journey {id} read by {who}, its content with it");
        self.acted("read", &id, who, &said);
    }

    /// A Journey, matched to the Subscription named, that `act` was done to
    /// by this node.
    pub(super) fn audited(&self, act: &str, (journey, name): (u128, &str), said: Option<&str>) {
        let properties = BTreeMap::from([
            ("node".to_string(), self.node.clone()),
            (
                "journey".to_string(),
                XmipJourneyId::new(journey).to_string(),
            ),
            ("subscription".to_string(), name.to_string()),
        ]);
        self.recorded(act, said, properties);
    }

    fn recorded(&self, act: &str, said: Option<&str>, properties: BTreeMap<String, String>) {
        let Some(audit) = &self.audit else {
            return;
        };
        let (phase, severity) = (ExecutionPhase::Execute, Severity::Information);
        told(
            audit.record(
                &format!("debugger.{act}"),
                phase,
                severity,
                said,
                properties,
            ),
            "an act of the debugger was not audited",
        );
    }

    pub(super) fn failed(&self, action: &str, problem: &str) {
        if let Some(audit) = &self.audit {
            told(
                audit.failed(action, &format!("{}: {problem}", self.node)),
                "a failed act of the debugger was not audited",
            );
        }
    }
}
