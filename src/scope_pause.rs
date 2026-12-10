//! The scopes an operator paused on a node running in this process, and
//! what each holds (ADR-0027 clause 5; ADR-0014, amendment 2026-12-09).
//! The node takes a pause and resume at its door as it takes a
//! Subscription's: asked at any node's door, written to Xmip Storage,
//! taken by the owning node's act watch and applied here once
//! (`crate::applied`). Each is its own type's — a node, a stage, a Receive
//! Location, a Work Process or a Send Port (`action::HELD`; ADR-0052,
//! amendment 2026-12-09) — found by its place (`observe::held`), and this
//! one pause holds them all.
//!
//! **A paused scope takes no new work.** A scope is held where it, a
//! scope above it up to its node, or its stage whole is paused
//! (`node::Scope::holds`, [`ScopePause::holds`]); each
//! step asks its own node's pause, handed to it as the node starts
//! ([`ScopePause::links`]), never one found by its name. A Receive Location
//! held asks its transport for nothing, so what arrives stays at its far
//! end — a file unclaimed in its directory, a connection in its listener's
//! backlog (`crate::receiving`). A Send Port held claims nothing, so what is
//! bound for it waits durable and unclaimed in its queue in the Ledger, for
//! a node that sends it or for the resume (`crate::send_step`). A Work
//! Process held takes no turn, its Messages waiting in its queue
//! (`crate::work_step`). What each carries already is carried to its end.
//! A resume lets each go on at once: a Location's rest is ended, and the
//! send and Work Process steps read each queue they take from.
//!
//! **Only a scope that holds work is paused**: the node; its receive, send
//! or process stage, named where it begins, `<node>/SendPort`
//! (`node::Scope::whole_stage`; ADR-0027, amendment 2026-12-09); or a
//! Receive Location, Send Port or Work Process it runs, each by kind and
//! name ([`ScopePause::open`]'s `works`). Any other — a leaf the node
//! publishes of itself, a scope on another node — is refused in words. A
//! resume is taken for any scope paused, whatever it holds now.
//!
//! **What is paused is operator state** in the administration database —
//! what, by whom, since when (`deployment-model.md` section 7) — one record
//! for the node, written before the act is said to be done and read back as
//! the node starts: a scope paused before a restart is paused after it.
//!
//! **Paused is a mood** (ADR-0052 clause 4; ADR-0041): the node publishes a
//! scope paused, and each one taking work that a pause holds, `Paused`,
//! saying who paused what ([`ScopePause::over`], [`ScopePause::stages`]).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};

use action::{Act, ObjectType};
use codec::cursor::Cursor;
use codec::field::{read_text, text};
use codec::form::{Form, from_numbered, numbered};
use codec::writer::ByteWriter;
use node::artifact::{self, ArtifactKind};
use node::{Scope, Stage};
use observe::{Health, held, now_unix_nanos};
use persist::storage::{AdministrationKind, AdministrationRecord, XmipStorage, named};
use xaudit::program_audit::ProgramAudit;
use xcore::lock::Locked;
use xcore::{ExecutionPhase, Severity};

use crate::send_step::SendStep;
use crate::stopping::Nudge;
use crate::work_step::WorkStep;

#[cfg(test)]
mod tests;

/// The form's number, the first byte of every record of what is paused.
const FORM: u8 = 1;

/// Every node's scope pause in this process, for the act its door takes
/// (`crate::applied`).
static REGISTERED: crate::registry::Registry<ScopePause> = crate::registry::Registry::new();

/// A scope an operator paused: what, by whom, since when.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Paused {
    /// The scope, `xmip:///<path>`.
    pub scope: String,
    pub by: String,
    pub since_unix_nanos: i64,
}

/// A paused scope's fields, `codec::form::Form`.
impl Form for Paused {
    fn write(&self, out: &mut Vec<u8>) {
        text(out, &self.scope);
        text(out, &self.by);
        out.i64_be(self.since_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            scope: read_text(cursor)?,
            by: read_text(cursor)?,
            since_unix_nanos: cursor.i64_be()?,
        })
    }
}

/// The scopes paused on one node, and what a resume wakes.
pub struct ScopePause {
    /// The node: `xmip:///<cluster>/node/<name>`.
    node: String,
    /// The scopes that take work on it: each Receive Location, Send Port
    /// and Work Process it runs.
    works: Vec<String>,
    storage: Arc<dyn XmipStorage>,
    audit: Option<ProgramAudit>,
    /// Its operator record's identifier.
    record: u128,
    paused: Mutex<Vec<Paused>>,
    /// How many scopes are paused: none, and what takes work asks no
    /// further ([`ScopePause::holds`]).
    count: AtomicUsize,
    /// Each Location's word that ends its rest while held.
    resting: Mutex<Vec<Nudge>>,
    /// The node's send and Work Process steps, which a resume asks to read
    /// their queues; neither kept alive by it.
    steps: OnceLock<(Weak<SendStep>, Weak<WorkStep>)>,
}

impl ScopePause {
    /// The scopes paused on the node at `node`, read back from `storage`,
    /// where `works` are the scopes that take work on it; registered so an
    /// act and what takes work find it. `audit` records every act.
    ///
    /// # Errors
    /// Xmip Storage could not be read: a pause that cannot be read back is
    /// a pause that could be lost, so the node does not start.
    pub fn open(
        node: &str,
        works: Vec<String>,
        storage: Arc<dyn XmipStorage>,
        audit: Option<ProgramAudit>,
    ) -> Result<Arc<Self>, String> {
        let record = named(&format!("{node}/paused"));
        let unread = |error: &dyn std::fmt::Display| {
            format!("what is paused on {node} could not be read: {error}")
        };
        let paused: Vec<Paused> = match storage
            .read_administration(AdministrationKind::Operator, record)
            .map_err(|error| unread(&error))?
        {
            Some(kept) => {
                from_numbered(&kept.body, FORM, "what is paused").map_err(|e| unread(&e))?
            }
            None => Vec::new(),
        };
        let pause = Arc::new(Self {
            node: node.to_string(),
            works,
            storage,
            audit,
            record,
            count: AtomicUsize::new(paused.len()),
            paused: Mutex::new(paused),
            resting: Mutex::default(),
            steps: OnceLock::new(),
        });
        REGISTERED.register(&pause);
        Ok(pause)
    }

    /// The node's `send` and `work` steps keep to this pause, and a resume
    /// asks each to read its queues.
    pub fn links(self: &Arc<Self>, send: &Arc<SendStep>, work: &Arc<WorkStep>) {
        send.paused_by(Arc::clone(self));
        work.paused_by(Arc::clone(self));
        let _ = self.steps.set((Arc::downgrade(send), Arc::downgrade(work)));
    }

    /// Whether `scope` is held: it, a scope above it or its stage whole is
    /// paused. Nothing is looked through while nothing is paused.
    #[must_use]
    pub fn holds(&self, scope: &str) -> bool {
        self.count.load(Ordering::Acquire) > 0 && self.holding(scope).is_some()
    }

    /// Where the Receive Location `name` takes work on the node: its scope
    /// as the node started it, beneath its Receive Port or alone
    /// (`ExecutionTree::scoped`); `None` for a Location it does not run.
    #[must_use]
    pub fn received_at(&self, name: &str) -> Option<&str> {
        self.works.iter().map(String::as_str).find(|work| {
            artifact::artifacts(work).last().is_some_and(|last| {
                last.kind == ArtifactKind::ReceiveLocation && last.name() == name
            })
        })
    }

    /// `nudge` told whenever a scope is resumed: a Location's rest while
    /// held ends at once.
    pub fn resting(&self, nudge: Nudge) {
        self.resting.locked().push(nudge);
    }

    /// Every node's scope pause this process holds.
    #[must_use]
    pub fn registered() -> Vec<Arc<Self>> {
        REGISTERED.all()
    }

    /// The node whose scopes these are.
    #[must_use]
    pub fn node(&self) -> &str {
        &self.node
    }

    /// Every scope paused on it, in the order they were paused.
    #[must_use]
    pub fn paused(&self) -> Vec<Paused> {
        self.lock().clone()
    }

    /// The pause holding `scope`: the topmost paused at or above it, or its
    /// stage whole.
    #[must_use]
    pub fn holding(&self, scope: &str) -> Option<Paused> {
        let within = Scope::new(scope);
        self.lock()
            .iter()
            .filter(|paused| Scope::new(&paused.scope).holds(within))
            .min_by_key(|paused| Scope::new(&paused.scope).segments().count())
            .cloned()
    }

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
        let mut paused = self.lock();
        let at = paused
            .iter()
            .position(|kept| Scope::new(&kept.scope) == within);
        // What was resumed, and where it stood, put back where what is
        // paused was not written.
        let (said, resumed) = match (act, at) {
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
                paused.push(Paused {
                    scope: scope.clone(),
                    by: who.to_string(),
                    since_unix_nanos: now_unix_nanos(),
                });
                let said = format!(
                    "{scope} paused by {who}; it takes no new work — what arrives stays at its \
                     far end, what is bound for it waits in its queue — until it is resumed"
                );
                (said, None)
            }
            (_, Some(at)) => {
                let kept = paused.remove(at);
                let said = format!("{scope} resumed by {who}; it takes work again");
                (said, Some((at, kept)))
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
        if let Err(failed) = self.written(&paused) {
            match resumed {
                Some((at, kept)) => paused.insert(at, kept),
                None => {
                    paused.pop();
                }
            }
            return Err(failed);
        }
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

    /// The record at `scope` as the node publishes it, `health` with
    /// `evidence`: Paused, saying who paused what, where `scope` is paused,
    /// or is the node or at or beneath what takes work on it — a Send
    /// Location beneath its Send Port — and a pause above it holds it; as
    /// it was otherwise, a leaf the node publishes of itself among them.
    #[must_use]
    pub fn over(&self, scope: &str, (health, evidence): (Health, String)) -> (Health, String) {
        let within = Scope::new(scope);
        let works = within == Scope::new(&self.node)
            || self
                .works
                .iter()
                .any(|work| Scope::new(work).contains(within));
        match self.holding(scope) {
            Some(paused) if Scope::new(&paused.scope) == within || works => (
                Health::Paused,
                format!("{}; {evidence}", said(&paused, scope)),
            ),
            _ => (health, evidence),
        }
    }

    /// Each paused scope the node publishes no record of its own at — a
    /// stage, receive, send or process, or a Work Process — with its mood
    /// and evidence; the node, a Receive Location and a Send Port are
    /// published Paused by [`ScopePause::over`].
    #[must_use]
    pub fn stages(&self) -> Vec<(String, Health, String)> {
        let node = Scope::new(&self.node);
        let recorded = |within: Scope<'_>| {
            within == node
                || (matches!(within.stage(), Some(Stage::Receive | Stage::Send))
                    && self.works.iter().any(|work| Scope::new(work) == within))
        };
        self.paused()
            .into_iter()
            .filter(|paused| !recorded(Scope::new(&paused.scope)))
            .map(|paused| {
                (
                    paused.scope.clone(),
                    Health::Paused,
                    said(&paused, &paused.scope),
                )
            })
            .collect()
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Paused>> {
        self.paused.locked()
    }

    /// What is paused written whole, as its operator record.
    fn written(&self, paused: &[Paused]) -> Result<(), String> {
        let mut body = Vec::new();
        numbered(&mut body, FORM, &paused.to_vec());
        let record = AdministrationRecord {
            kind: AdministrationKind::Operator,
            id: self.record,
            body,
            updated_unix_nanos: 0,
        };
        self.storage.write_administration(&record).map_err(|error| {
            if let Some(audit) = &self.audit {
                let _ = audit.failed("scope.standing", &format!("{}: {error}", self.node));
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
    fn resumed(&self) {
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
        let _ = audit.record(action, phase, Severity::Information, Some(said), properties);
    }
}

/// What a pause says at `scope`: paused there itself, or held by the pause
/// above it.
fn said(paused: &Paused, scope: &str) -> String {
    if Scope::new(&paused.scope) == Scope::new(scope) {
        format!(
            "paused by {}; takes no new work until it is resumed",
            paused.by
        )
    } else {
        format!(
            "held: {} is paused by {}; takes no new work until it is resumed",
            paused.scope, paused.by
        )
    }
}
