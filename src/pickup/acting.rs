//! An operator's pause and resume of a Subscription (`super`): its standing
//! written to its row before the act is said to be done, and
//! audited; a resume picks up what it held, oldest first.

use std::collections::BTreeMap;

use action::{Act, SUBSCRIPTION};
use observe::{PauseState, now_unix_nanos};
use xcore::lock::Locked;
use xcore::told::told;
use xcore::{ExecutionPhase, Severity};

use super::Pickup;
use super::state::Standing;

/// The refusal of a remove: a Subscription is configuration.
const REMOVED_IN_CONFIGURATION: &str = "REFUSED: a Subscription is not removed by an act; it is \
                                        added and removed in the TOML configuration of the Xmip \
                                        Application that draws it";

impl Pickup {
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
        // An act is on what is kept, read back first where nothing was yet.
        self.read_back().map_err(|why| {
            format!("FAILED: Subscription '{name}' is as it was, its standing not read: {why}")
        })?;
        // One act on this Subscription at a time, so its standing is written
        // in the order it changes; the node's own work takes only the state,
        // which is let go of while Xmip Storage is asked.
        let acting = self.lock().acting(name);
        let _one = acting.as_deref().map(Locked::locked);
        let state = self.lock();
        let Some(index) = state.index(name) else {
            return Err(format!(
                "REFUSED: no Subscription '{name}' is configured on {}; a Subscription is \
                 added and removed in the TOML configuration of the Xmip Application that \
                 draws it",
                self.node
            ));
        };
        let entry = &state.entries[index];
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
        let record = standing.record(entry.queue, &self.node, name);
        drop(state);
        if let Err(error) = self.storage.write_subscription_state(&record) {
            self.failed("subscription.standing", &error.to_string());
            return Err(format!(
                "FAILED: Subscription '{name}' is not {}: Xmip Storage did not take its \
                 standing: {error}",
                if pause { "paused" } else { "resumed" }
            ));
        }
        // Still the entry it was: a node's Subscriptions stay as it opened
        // them, and none but an act changes a standing.
        let mut state = self.lock();
        let entry = &mut state.entries[index];
        entry.standing = standing;
        let held = entry.held;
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

    fn audited(&self, action: &str, name: &str, who: &str, held: u64, said: &str) {
        let Some(audit) = &self.audit else {
            return;
        };
        let mut properties = BTreeMap::from([
            ("node".to_string(), self.node.clone()),
            ("subscription".to_string(), name.to_string()),
            ("by".to_string(), who.to_string()),
            ("held".to_string(), held.to_string()),
        ]);
        if let Some(version) = self.subscription_version(name) {
            properties.insert("subscription_version".into(), version.to_owned());
            properties.insert("subscription_set_version".into(), self.versions.set.clone());
        }
        let phase = ExecutionPhase::Execute;
        told(
            audit.record(action, phase, Severity::Information, Some(said), properties),
            "an act on a Subscription was not audited",
        );
    }
}
