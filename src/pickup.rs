//! A running node's Subscriptions as an operator sees and pauses them, and
//! what a paused one holds (ADR-0013, amendment 2026-09-30;
//! `runtime-model.md` section 9).
//!
//! **What a pause holds is in the Ledger.** Every Message a Publication
//! matches to a paused Subscription is held: the Publication's one write
//! keeps it at the end of the Subscription's queue ([`Holding`],
//! `persist::storage::Hold`), so a receive whose hold was not written is not
//! acknowledged, and nothing is held in memory. Its Message and its Stream
//! are in the Ledger from the receive. Nothing is lost and nothing is
//! deleted (ADR-0040).
//!
//! **A resume** lets the node pick up what is held, oldest first, in the
//! order Xmip Storage numbered it ([`Pickup::released`]): each is moved on,
//! in one hand-on, to the queue of the Send Port its Subscription leads to,
//! and sent from there by the send step as every Message is
//! (`crate::held_work`, [`Pickup::moved`]). A queue that cannot be read is
//! read again from where it was, never past what was not read
//! ([`Pickup::again`]). While a Subscription's queue holds anything, what
//! it matches joins the end of it, so it is picked up in the order it
//! matched.
//!
//! **The pause is operator state** in the administration database — what is
//! paused, by whom, since when (`deployment-model.md` section 7) — written
//! by every act before the act is said to be done, and read back as the
//! node takes its Subscriptions up: one paused before a restart is paused
//! after it, holding what it held.
//!
//! **A Subscription is not removed here.** It is configuration: added and
//! removed in the TOML of the Xmip Application that draws it. Pause and
//! resume are its actions ([`observe::action::SUBSCRIPTION`]); a remove is
//! refused in words, and so is an act on a Subscription not configured.
//!
//! **The Dead Message Queue** of the node is read and replayed here too
//! (`replay`): a Replay routes a Message nothing matched against these
//! Subscriptions and holds what it opens in their queues.
//!
//! The one [`Pickup`] of each node in this process is registered, so the
//! operate library lists and acts on it (`xmip_operate.h` section 14).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use xcore::lock::Locked;

use observe::action::SUBSCRIPTION;
use observe::{Act, PauseState, Subscription as Published, now_unix_nanos};
use persist::storage::{AdministrationKind, AdministrationRecord, XmipStorage, named};
use route::Subscriber;
use xaudit::program_audit::ProgramAudit;
use xcore::wake::Wake;
use xcore::{Clock, ExecutionPhase, Severity, SystemClock};

use crate::budget::Ceiling;
use crate::configured_subscription::ConfiguredSubscription;
use crate::tuning::Tuning;

mod holding;
mod released;
mod replay;
mod state;

pub use holding::Holding;
pub use released::Released;
pub use replay::PUBLISHED;
use state::{Entry, Standing, State};

/// How long a queue that could not be read waits before it is read again.
const AGAIN: Duration = Duration::from_millis(50);

/// The refusal of a remove: a Subscription is configuration.
const REMOVED_IN_CONFIGURATION: &str = "REFUSED: a Subscription is not removed by an act; it is \
                                        added and removed in the TOML configuration of the Xmip \
                                        Application that draws it";

/// A node's Subscriptions, their standing, and where it is in what they
/// hold.
pub struct Pickup {
    node: String,
    /// Whether its node routes by any Subscription ([`Pickup::routing_none`]).
    routes: bool,
    storage: Arc<dyn XmipStorage>,
    audit: Option<ProgramAudit>,
    state: Mutex<State>,
    wake: Wake,
    /// What a queue that could not be read waits [`AGAIN`] on (ADR-0068,
    /// amendment 2026-11-15).
    clock: Arc<dyn Clock>,
    /// The node's ceiling: a Message over it a Replay routes only to a
    /// destination that takes large Messages, as its arrival did (open
    /// problem 256).
    ceiling: Ceiling,
}

/// Every node's pickup in this process.
static REGISTERED: crate::registry::Registry<Pickup> = crate::registry::Registry::new();

/// The URI naming the Subscription `name` on the node at `node`, whose
/// name-based identifier its queue and its operator record are found by.
fn uri(node: &str, name: &str) -> String {
    format!("{node}/subscription/{name}")
}

impl Pickup {
    /// The Subscriptions of the node at `node` (`xmip:///<cluster>/node/<name>`),
    /// each with its standing and what it holds read back from `storage`,
    /// registered for the operate library. `audit` records every act. A
    /// queue read again waits on the operating system's clock; a node's
    /// pickup is [`Pickup::timed_by`] its own.
    ///
    /// # Errors
    /// Xmip Storage could not be read: a standing that cannot be read back
    /// is a pause that could be lost, so the node does not start.
    pub fn open(
        node: &str,
        configured: Vec<ConfiguredSubscription>,
        storage: Arc<dyn XmipStorage>,
        audit: Option<ProgramAudit>,
    ) -> Result<Arc<Self>, String> {
        Self::timed_by(
            node,
            Some(configured),
            storage,
            (audit, Arc::new(SystemClock)),
            Ceiling::node(&Tuning::default()),
        )
    }

    /// The pickup of the node at `node`: [`Pickup::open`]'s where
    /// `configured` names the Subscriptions it routes by, and
    /// [`Pickup::routing_none`]'s where it routes by none; a queue read
    /// again waits [`AGAIN`] on `clock`, the node's (ADR-0068, amendment
    /// 2026-11-15); a Replay routes a Message over `ceiling`, the node's,
    /// only to a destination that takes large Messages.
    ///
    /// # Errors
    /// As [`Pickup::open`].
    pub fn timed_by(
        node: &str,
        configured: Option<Vec<ConfiguredSubscription>>,
        storage: Arc<dyn XmipStorage>,
        (audit, clock): (Option<ProgramAudit>, Arc<dyn Clock>),
        ceiling: Ceiling,
    ) -> Result<Arc<Self>, String> {
        let routes = configured.is_some();
        let configured = configured.unwrap_or_default();
        Self::opening(node, configured, storage, (audit, clock, ceiling), routes)
    }

    /// The pickup of a node at `node` that routes by no Subscription: one
    /// that starts no Receive Location and runs no Work Process, though its
    /// slice carries the cluster's Subscriptions. It publishes none, and an
    /// act on one is refused in words; registered for the operate library
    /// as every node's is (ADR-0018 and ADR-0056, amendments 2026-11-11).
    ///
    /// # Errors
    /// As [`Pickup::open`]; it reads nothing, so none today.
    pub fn routing_none(
        node: &str,
        storage: Arc<dyn XmipStorage>,
        audit: Option<ProgramAudit>,
    ) -> Result<Arc<Self>, String> {
        Self::timed_by(
            node,
            None,
            storage,
            (audit, Arc::new(SystemClock)),
            Ceiling::node(&Tuning::default()),
        )
    }

    fn opening(
        node: &str,
        configured: Vec<ConfiguredSubscription>,
        storage: Arc<dyn XmipStorage>,
        (audit, clock, ceiling): (Option<ProgramAudit>, Arc<dyn Clock>, Ceiling),
        routes: bool,
    ) -> Result<Arc<Self>, String> {
        let now = now_unix_nanos();
        let mut entries = Vec::new();
        for configured in configured {
            let name = configured.name().to_string();
            let unread =
                |error: &dyn std::fmt::Display| format!("the Subscription '{name}': {error}");
            let queue = named(&uri(node, &name));
            let standing = match storage
                .read_administration(AdministrationKind::Operator, queue)
                .map_err(|error| unread(&error))?
            {
                Some(record) => Standing::from_record(&record.body).map_err(|e| unread(&e))?,
                None => Standing {
                    since_unix_nanos: now,
                    ..Standing::default()
                },
            };
            let held = storage
                .read_held(queue, 0, 0)
                .map_err(|error| unread(&error))?
                .count;
            entries.push(Entry {
                configured,
                queue,
                pending: held > 0,
                standing,
                held,
                picked_up: 0,
                cursor: 0,
                taken: BTreeSet::new(),
                not_before: None,
            });
        }
        let pickup = Arc::new(Self {
            node: node.to_string(),
            routes,
            storage,
            audit,
            state: Mutex::new(State { entries }),
            wake: Wake::new(),
            clock,
            ceiling,
        });
        REGISTERED.register(&pickup);
        Ok(pickup)
    }

    /// Every node's pickup this process holds.
    #[must_use]
    pub fn registered() -> Vec<Arc<Self>> {
        REGISTERED.all()
    }

    /// The node whose Subscriptions these are.
    #[must_use]
    pub fn node(&self) -> &str {
        &self.node
    }

    /// The Xmip Storage its node keeps its standing in: the node's own,
    /// which a secret set through the node is written to (`crate::secret`).
    #[must_use]
    pub fn storage(&self) -> &Arc<dyn XmipStorage> {
        &self.storage
    }

    /// Pause or resume the Subscription called `name`, by `who`, and say
    /// what came of it once its standing is written. Audited.
    ///
    /// # Errors
    /// REFUSED, in words, for an act a Subscription does not take — remove
    /// among them: a Subscription is removed in the TOML configuration — for
    /// a Subscription this node is not configured with, and for any on a
    /// node that routes by none ([`Pickup::routing_none`]); FAILED where
    /// Xmip Storage did not take its standing, and nothing changed.
    pub fn act(&self, name: &str, act: Act, who: &str) -> Result<String, String> {
        if act == Act::Remove {
            return Err(REMOVED_IN_CONFIGURATION.to_string());
        }
        let act = SUBSCRIPTION.takes(act)?;
        if !self.routes {
            return Err(format!(
                "REFUSED: {} routes by no Subscription: it starts no Receive Location and runs \
                 no Work Process, so '{name}' is paused and resumed on a node that routes",
                self.node
            ));
        }
        let mut state = self.lock();
        let Some(index) = state.index(name) else {
            return Err(format!(
                "REFUSED: no Subscription '{name}' is configured on {}; a Subscription is \
                 added and removed in the TOML configuration of the Xmip Application that \
                 draws it",
                self.node
            ));
        };
        let entry = &state.entries[index];
        let held = entry.held;
        let pause = match act {
            Act::Pause if entry.standing.paused => {
                return Ok(format!("Subscription '{name}' was already paused"));
            }
            Act::Resume if !entry.standing.paused => {
                return Ok(format!("Subscription '{name}' was not paused"));
            }
            Act::Pause => true,
            _ => false,
        };
        let standing = Standing {
            paused: pause,
            by: if pause {
                who.to_string()
            } else {
                String::new()
            },
            since_unix_nanos: now_unix_nanos(),
        };
        let record = AdministrationRecord {
            kind: AdministrationKind::Operator,
            id: entry.queue,
            body: standing.record(),
            updated_unix_nanos: 0,
        };
        if let Err(error) = self.storage.write_administration(&record) {
            self.failed("subscription.standing", &error.to_string());
            return Err(format!(
                "FAILED: Subscription '{name}' is not {}: Xmip Storage did not take its \
                 standing: {error}",
                if pause { "paused" } else { "resumed" }
            ));
        }
        let entry = &mut state.entries[index];
        entry.standing = standing;
        let said = if pause {
            format!(
                "Subscription '{name}' paused by {who}; what it matches is held, not picked \
                 up, until it is resumed"
            )
        } else {
            (entry.cursor, entry.pending) = (0, true);
            self.wake.notify_all();
            format!(
                "Subscription '{name}' resumed by {who}; the {held} it held are picked up, \
                 oldest first"
            )
        };
        drop(state);
        self.audited(&SUBSCRIPTION.audit(act), name, who, held, &said);
        Ok(said)
    }

    /// Whether the Subscription called `name` is paused or active now, as
    /// an act checks what its asker saw (`crate::applied`); none where this
    /// node is not configured with it.
    #[must_use]
    pub fn standing_of(&self, name: &str) -> Option<PauseState> {
        let state = self.lock();
        let index = state.index(name)?;
        Some(if state.entries[index].standing.paused {
            PauseState::Paused
        } else {
            PauseState::Active
        })
    }

    /// Where the Messages the Subscription `name` matches lead, one Journey
    /// each: every Send Port it reaches, or, where it reaches none this
    /// node knows — a Work Process, a Send Port Group no Application here
    /// declares, a Subscription not configured — `destination` itself.
    #[must_use]
    pub fn reaches(&self, name: &str, destination: &Subscriber) -> Vec<Subscriber> {
        let state = self.lock();
        let ports = state
            .index(name)
            .map(|index| state.entries[index].configured.ports.clone())
            .unwrap_or_default();
        if ports.is_empty() {
            return vec![destination.clone()];
        }
        ports.into_iter().map(Subscriber::SendPort).collect()
    }

    /// Every Subscription as this node publishes it, in the order routing
    /// asks them.
    #[must_use]
    pub fn standing(&self) -> Vec<Published> {
        self.lock().standing(&self.node)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.locked()
    }

    fn audited(&self, action: &str, name: &str, who: &str, held: u64, said: &str) {
        let Some(audit) = &self.audit else {
            return;
        };
        let properties = BTreeMap::from([
            ("node".to_string(), self.node.clone()),
            ("subscription".to_string(), name.to_string()),
            ("by".to_string(), who.to_string()),
            ("held".to_string(), held.to_string()),
        ]);
        let phase = ExecutionPhase::Execute;
        let _ = audit.record(action, phase, Severity::Information, Some(said), properties);
    }

    fn failed(&self, action: &str, problem: &str) {
        if let Some(audit) = &self.audit {
            let _ = audit.failed(action, &format!("{}: {problem}", self.node));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use journey::Journey;

    use super::*;
    use crate::fixture::{Failing, Operation, published, subscription};
    use audit_file::FileSink;

    /// This module's node: the test cluster's first, named apart so no other
    /// test's pickup is listed with it.
    fn node() -> String {
        format!(
            "{}-pickup-test",
            configure::fixture::test_cluster().node_scope(0)
        )
    }

    fn opened(storage: &Arc<dyn XmipStorage>) -> Arc<Pickup> {
        let configured = vec![ConfiguredSubscription::unfiled(subscription("orders"))];
        Pickup::open(&node(), configured, Arc::clone(storage), None).expect("opened")
    }

    fn route(pickup: &Pickup, storage: &Arc<dyn XmipStorage>, body: &str) -> usize {
        published(pickup, storage.as_ref(), &[subscription("orders")], body).expect("taken")
    }

    fn bodies(released: &[Released]) -> Vec<String> {
        released
            .iter()
            .map(|one| String::from_utf8_lossy(&one.held.hold.body).into_owned())
            .collect()
    }

    fn deliver(pickup: &Pickup, released: &Released) {
        let journey = Journey::new(released.held.hold.journey);
        pickup.delivered(released, &journey).expect("delivered");
    }

    #[test]
    fn a_paused_subscription_holds_what_it_matches_and_a_resume_picks_it_up_in_order() {
        let storage = crate::ledger::in_memory();
        let pickup = opened(storage);
        assert_eq!(route(&pickup, storage, "zero"), 0, "active: picked up");
        pickup.act("orders", Act::Pause, "alice").expect("paused");
        for body in ["one", "two", "three"] {
            assert_eq!(route(&pickup, storage, body), 1, "paused: held");
        }
        let standing = &pickup.standing()[0];
        assert_eq!((standing.held, standing.picked_up), (3, 1));
        assert_eq!(standing.state, observe::PauseState::Paused);
        assert!(
            pickup.released(Duration::ZERO, 8).is_empty(),
            "nothing let go"
        );

        let said = pickup.act("orders", Act::Resume, "alice").expect("resumed");
        assert!(said.contains("the 3 it held"), "{said}");
        assert_eq!(
            route(&pickup, storage, "four"),
            1,
            "joins the end of what it held"
        );
        let released = pickup.released(Duration::ZERO, 8);
        assert_eq!(bodies(&released), ["one", "two", "three", "four"]);
        let places: Vec<u64> = released.iter().map(|one| one.held.sequence).collect();
        assert_eq!(places, [0, 1, 2, 3], "the Ledger's order");
        for one in &released {
            deliver(&pickup, one);
        }
        let standing = &pickup.standing()[0];
        assert_eq!((standing.held, standing.picked_up), (0, 5), "nothing lost");
        let queue = named(&uri(&node(), "orders"));
        assert_eq!(storage.read_held(queue, 0, 8).expect("read").count, 0);
        assert_eq!(
            route(&pickup, storage, "five"),
            0,
            "drained: picked up again"
        );
    }

    #[test]
    fn a_pause_and_what_it_holds_survive_a_restart_of_the_node() {
        let storage = crate::ledger::in_memory();
        let before = opened(storage);
        before.act("orders", Act::Pause, "alice").expect("paused");
        route(&before, storage, "one");
        route(&before, storage, "two");
        drop(before);

        let after = opened(storage);
        let standing = &after.standing()[0];
        assert_eq!(standing.state, observe::PauseState::Paused, "still paused");
        assert_eq!((standing.held, standing.by.as_str()), (2, "alice"));
        after.act("orders", Act::Resume, "alice").expect("resumed");
        let released = after.released(Duration::ZERO, 8);
        assert_eq!(bodies(&released), ["one", "two"]);
        deliver(&after, &released[0]);
        drop(after);

        let again = opened(storage);
        let released = again.released(Duration::ZERO, 8);
        assert_eq!(
            bodies(&released),
            ["two"],
            "resumed, not all picked up before the stop: picked up at the start"
        );
    }

    #[test]
    fn a_queue_that_could_not_be_read_is_read_again_once_again_passed_on_the_clock() {
        let failing = Failing::over(Arc::clone(crate::ledger::in_memory()));
        let storage: Arc<dyn XmipStorage> = failing.clone();
        let clock = Arc::new(xcore::clock::Stepped::default());
        let configured = vec![ConfiguredSubscription::unfiled(subscription("orders"))];
        let handed: Arc<dyn Clock> = Arc::clone(&clock) as Arc<dyn Clock>;
        let pickup = Pickup::timed_by(
            &node(),
            Some(configured),
            Arc::clone(&storage),
            (None, handed),
            Ceiling::node(&Tuning::default()),
        )
        .expect("opened");
        pickup.act("orders", Act::Pause, "alice").expect("paused");
        assert_eq!(route(&pickup, &storage, "one"), 1, "paused: held");
        pickup.act("orders", Act::Resume, "alice").expect("resumed");

        failing.fail(Operation::ReadHeld, 1);
        assert!(pickup.released(Duration::ZERO, 8).is_empty(), "not read");
        clock.pass(AGAIN.checked_sub(Duration::from_nanos(1)).expect("a span"));
        assert!(
            pickup.released(Duration::ZERO, 8).is_empty(),
            "not read again before AGAIN"
        );
        clock.pass(Duration::from_nanos(1));
        let released = pickup.released(Duration::ZERO, 8);
        assert_eq!(bodies(&released), ["one"], "read again once AGAIN passed");
    }

    #[test]
    fn a_standing_xmip_storage_did_not_take_is_no_pause() {
        let failing = Failing::over(Arc::clone(crate::ledger::in_memory()));
        let storage: Arc<dyn XmipStorage> = failing.clone();
        let pickup = opened(&storage);
        failing.fail(Operation::WriteAdministration, 1);
        let refused = pickup
            .act("orders", Act::Pause, "alice")
            .expect_err("not taken");
        assert!(refused.starts_with("FAILED"), "{refused}");
        assert_eq!(pickup.standing()[0].state, observe::PauseState::Active);
        assert_eq!(route(&pickup, &storage, "one"), 0, "not held: not paused");
    }

    #[test]
    fn a_remove_or_a_subscription_not_configured_is_refused_and_every_act_is_audited() {
        let at = file::temporary::Folder::new("runtime-pickup-audit");
        let audit = ProgramAudit::new("xmip-runtime pickup tests", Some(FileSink::new(&*at)));
        let configured = vec![ConfiguredSubscription::unfiled(subscription("orders"))];
        let storage = Arc::clone(crate::ledger::in_memory());
        let pickup = Pickup::open(&node(), configured, storage, Some(audit)).expect("opened");

        let removed = pickup
            .act("orders", Act::Remove, "alice")
            .expect_err("refused");
        assert!(removed.contains("TOML configuration"), "{removed}");
        let stranger = pickup
            .act("shipping", Act::Pause, "alice")
            .expect_err("refused");
        assert!(
            stranger.starts_with("REFUSED: no Subscription 'shipping'"),
            "{stranger}"
        );
        pickup.act("orders", Act::Pause, "alice").expect("paused");
        pickup.act("orders", Act::Resume, "alice").expect("resumed");

        xaudit::keeper::settle();
        let text = std::fs::read_to_string(at.join(xaudit::audit_store::FILE_NAME)).expect("kept");
        assert!(text.contains("action = \"subscription.pause\""), "{text}");
        assert!(text.contains("action = \"subscription.resume\""), "{text}");
        assert!(text.contains("\"by\" = \"alice\""), "{text}");
    }
}
