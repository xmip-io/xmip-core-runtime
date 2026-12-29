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
//! what, by whom, since when (`deployment-model.md` section 7) — a row for
//! each scope paused, written, or removed by its resume, before the act is
//! said to be done, and read back as the node starts: a scope paused before
//! a restart is paused after it.
//!
//! **Paused is a mood** (ADR-0052 clause 4; ADR-0041): the node publishes a
//! scope paused, and each one taking work that a pause holds, `Paused`,
//! saying who paused what ([`ScopePause::over`], [`ScopePause::stages`]).

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};

use node::artifact::{self, ArtifactKind};
use node::{Scope, Stage};
use observe::Health;
use persist::storage::XmipStorage;
use xaudit::program_audit::ProgramAudit;
use xcore::lock::Locked;

use crate::pickup::Pickup;
use crate::send_step::SendStep;
use crate::stopping::Nudge;
use crate::work_step::WorkStep;

mod acting;
#[cfg(test)]
mod tests;

/// Every node's scope pause in this process, for the act its door takes
/// (`crate::applied`).
static REGISTERED: crate::registry::Registry<ScopePause> = crate::registry::Registry::new();

/// The count of the scopes paused while what is paused is not read back.
const UNREAD: usize = usize::MAX;

/// A scope an operator paused: what, by whom, since when.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Paused {
    /// The scope, `xmip:///<path>`.
    pub scope: String,
    pub by: String,
    pub since_unix_nanos: i64,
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
    paused: Mutex<Vec<Paused>>,
    /// How many scopes are paused: none, and what takes work asks no
    /// further ([`ScopePause::holds`]); [`UNREAD`] until it is read back.
    count: AtomicUsize,
    /// The node's Subscriptions, read back with what is paused: work let go
    /// on routes by them.
    pickup: Option<Arc<Pickup>>,
    /// Each Location's word that ends its rest while held.
    resting: Mutex<Vec<Nudge>>,
    /// The node's send and Work Process steps, which a resume asks to read
    /// their queues; neither kept alive by it.
    steps: OnceLock<(Weak<SendStep>, Weak<WorkStep>)>,
}

impl fmt::Debug for ScopePause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopePause")
            .field("node", &self.node)
            .field("count", &self.count)
            .finish_non_exhaustive()
    }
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
        let pause = Self::unread(node, works, (storage, audit), None);
        pause.read_back()?;
        Ok(pause)
    }

    /// [`ScopePause::open`], nothing read of Xmip Storage yet: every scope
    /// is held until it is read back, `pickup`'s Subscriptions with it
    /// ([`ScopePause::read_back`]).
    pub(crate) fn unread(
        node: &str,
        works: Vec<String>,
        (storage, audit): (Arc<dyn XmipStorage>, Option<ProgramAudit>),
        pickup: Option<Arc<Pickup>>,
    ) -> Arc<Self> {
        let pause = Arc::new(Self {
            node: node.to_string(),
            works,
            storage,
            audit,
            count: AtomicUsize::new(UNREAD),
            pickup,
            paused: Mutex::default(),
            resting: Mutex::default(),
            steps: OnceLock::new(),
        });
        REGISTERED.register(&pause);
        pause
    }

    /// Whether what is paused is still to be read back.
    pub(crate) fn is_unread(&self) -> bool {
        self.count.load(Ordering::Acquire) == UNREAD
    }

    /// What is paused read back from Xmip Storage, the node's Subscriptions
    /// first, and everything it does not hold let go on at once. Once: a
    /// second call reads nothing.
    ///
    /// # Errors
    /// Xmip Storage could not be read: every scope is held still, since a
    /// pause that cannot be read back is a pause that could be lost.
    pub(crate) fn read_back(&self) -> Result<(), String> {
        if !self.is_unread() {
            return Ok(());
        }
        if let Some(pickup) = &self.pickup {
            pickup.read_back()?;
        }
        let read: Vec<Paused> = self
            .storage
            .read_scope_pauses(&self.node)
            .map_err(|error| format!("what is paused on {} could not be read: {error}", self.node))?
            .into_iter()
            .map(Paused::from)
            .collect();
        let mut paused = self.lock();
        // Read by another meanwhile, an act may have changed it since.
        if !self.is_unread() {
            return Ok(());
        }
        let count = read.len();
        *paused = read;
        self.count.store(count, Ordering::Release);
        drop(paused);
        self.resumed();
        Ok(())
    }

    /// The node's `send` and `work` steps keep to this pause, and a resume
    /// asks each to read its queues.
    pub fn links(self: &Arc<Self>, send: &Arc<SendStep>, work: &Arc<WorkStep>) {
        send.paused_by(Arc::clone(self));
        work.paused_by(Arc::clone(self));
        #[expect(
            clippy::let_underscore_must_use,
            reason = "the node links its steps once, as it starts: a second link keeps the first"
        )]
        let _ = self.steps.set((Arc::downgrade(send), Arc::downgrade(work)));
    }

    /// Whether `scope` is held: it, a scope above it or its stage whole is
    /// paused, or what is paused is not read back yet. Nothing is looked
    /// through while nothing is paused.
    #[must_use]
    pub fn holds(&self, scope: &str) -> bool {
        self.pausing() && (self.is_unread() || self.holding(scope).is_some())
    }

    /// Whether the work `name` of `kind` on the node at `node` is held, as
    /// [`ScopePause::holds`] says: its scope by kind and name
    /// (`node::artifact::beneath`) written out only while something is
    /// paused, never for each Message taken while nothing is.
    pub(crate) fn holds_work(&self, node: &str, kind: ArtifactKind, name: &str) -> bool {
        self.pausing() && self.holds(&artifact::beneath(node, kind, name))
    }

    /// Whether any scope is paused.
    fn pausing(&self) -> bool {
        self.count.load(Ordering::Acquire) > 0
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
            None if works && self.is_unread() => (
                health.max(Health::Paused),
                format!(
                    "held: takes no new work until Xmip Storage has a primary to say what an \
                     operator paused; {evidence}"
                ),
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
