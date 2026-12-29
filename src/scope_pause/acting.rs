//! An operator's pause and resume of a scope on its node (`super`): what is
//! paused kept in the administration database before the act is said to be
//! done, a row for each scope, audited under the scope's type; a resume lets go on at once
//! what the pause held.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use action::{Act, ObjectType};
use node::Scope;
use observe::{held, now_unix_nanos};
use persist::PersistError;
use persist::storage::{ScopePauseRecord, named};
use xcore::lock::Locked;
use xcore::told::told;
use xcore::{ExecutionPhase, Severity};

use super::{Paused, ScopePause};

impl From<ScopePauseRecord> for Paused {
    fn from(kept: ScopePauseRecord) -> Self {
        Self {
            scope: kept.scope,
            by: kept.paused_by,
            since_unix_nanos: i64::try_from(kept.paused_unix_nanos).unwrap_or(i64::MAX),
        }
    }
}

impl ScopePause {
    /// Pause or resume `scope`, `of` its type, by `who`, and say what came
    /// of it once what is paused is written. Audited under its type.
    ///
    /// # Errors
    /// REFUSED, in words, for an act its type does not take, a scope on no
    /// node of its, one that is not of its type or holds no work, and the
    /// resume of a scope held by a pause above it; FAILED where Xmip Storage
    /// did not take what is paused, and nothing changed.
    pub fn act(&self, of: &ObjectType, scope: &str, act: Act, who: &str) -> Result<String, String> {
        let act = of.takes(act)?;
        let within = Scope::new(scope);
        let scope = format!("xmip:///{}", within.path());
        if !Scope::new(&self.node).contains(within) {
            return Err(format!(
                "REFUSED: {scope} is not on {}; a scope is paused at the node it is on",
                self.node
            ));
        }
        if let Some(is) = held(&scope).filter(|is| is.number != of.number) {
            return Err(format!(
                "REFUSED: {scope} is {}, not {}; it is paused and resumed as what it is",
                is.called, of.called
            ));
        }
        // An act is on what is kept, read back first where nothing was yet.
        self.read_back()
            .map_err(|why| format!("FAILED: nothing changed on {}: {why}", self.node))?;
        let mut paused = self.lock();
        let at = paused
            .iter()
            .position(|kept| Scope::new(&kept.scope) == within);
        let said = match (act, at) {
            (Act::Pause, Some(at)) => {
                return Ok(format!("{scope} was already paused by {}", paused[at].by));
            }
            (Act::Pause, None) => {
                if !self.works.iter().any(|work| within.holds(Scope::new(work))) {
                    return Err(format!(
                        "REFUSED: nothing at or beneath {scope} takes work on {}: the node, a \
                         stage where it begins, {}/SendPort, or a Receive Location, Send Port \
                         or Work Process it runs is paused",
                        self.node, self.node
                    ));
                }
                let pause = Paused {
                    scope: scope.clone(),
                    by: who.to_string(),
                    since_unix_nanos: now_unix_nanos(),
                };
                self.kept(self.storage.write_scope_pause(&self.record(&pause)))?;
                paused.push(pause);
                format!(
                    "{scope} paused by {who}; it takes no new work — what arrives stays at its \
                     far end, what is bound for it waits in its queue — until it is resumed"
                )
            }
            (_, Some(at)) => {
                self.kept(self.storage.remove_scope_pause(named(&paused[at].scope)))?;
                paused.remove(at);
                format!("{scope} resumed by {who}; it takes work again")
            }
            (_, None) => {
                drop(paused);
                return match self.holding(&scope) {
                    Some(above) => Err(format!(
                        "REFUSED: {scope} is not paused itself; {} is, by {}: resume that",
                        above.scope, above.by
                    )),
                    None => Ok(format!("{scope} was not paused")),
                };
            }
        };
        drop(paused);
        if act == Act::Pause {
            self.count.fetch_add(1, Ordering::AcqRel);
        } else {
            self.count.fetch_sub(1, Ordering::AcqRel);
            self.resumed();
        }
        self.audited(&of.audit(act), &scope, who, &said);
        Ok(said)
    }

    /// `pause` as the row that keeps it.
    fn record(&self, pause: &Paused) -> ScopePauseRecord {
        ScopePauseRecord {
            pause: named(&pause.scope),
            node: self.node.clone(),
            scope: pause.scope.clone(),
            paused_by: pause.by.clone(),
            paused_unix_nanos: u64::try_from(pause.since_unix_nanos).unwrap_or_default(),
        }
    }

    /// Whether Xmip Storage kept a pause or its resume, in words and audited
    /// where it did not.
    fn kept(&self, written: Result<(), PersistError>) -> Result<(), String> {
        written.map_err(|error| {
            if let Some(audit) = &self.audit {
                told(
                    audit.failed("scope.standing", &format!("{}: {error}", self.node)),
                    "what is paused, not written, was not audited",
                );
            }
            format!(
                "FAILED: nothing changed on {}: Xmip Storage did not take what is paused: {error}",
                self.node
            )
        })
    }

    /// What a resume lets go on at once: every Location resting while
    /// held, and each queue the node's send and Work Process steps take
    /// from.
    pub(super) fn resumed(&self) {
        for nudge in self.resting.locked().iter() {
            nudge.tell();
        }
        if let Some((send, work)) = self.steps.get() {
            if let Some(send) = send.upgrade() {
                send.resumed();
            }
            if let Some(work) = work.upgrade() {
                work.resumed();
            }
        }
    }

    fn audited(&self, action: &str, scope: &str, who: &str, said: &str) {
        let Some(audit) = &self.audit else {
            return;
        };
        let properties = BTreeMap::from([
            ("node".to_string(), self.node.clone()),
            ("scope".to_string(), scope.to_string()),
            ("by".to_string(), who.to_string()),
        ]);
        let phase = ExecutionPhase::Execute;
        told(
            audit.record(action, phase, Severity::Information, Some(said), properties),
            "a pause or resume was not audited",
        );
    }
}
