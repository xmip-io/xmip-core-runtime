//! What a node's pickup reads back from Xmip Storage (`super`): each
//! Subscription's standing and how many its queue holds, and the debugger's
//! breakpoints. A node whose own Storage node has no primary yet reads it once
//! there is one (`crate::scope_pause`), taking no work until then.

use std::fmt;

use super::Pickup;
use super::state::Standing;

impl Pickup {
    /// Every Subscription's standing and what it holds read back, once: a
    /// second call reads nothing.
    ///
    /// # Errors
    /// Xmip Storage could not be read, and nothing changed.
    pub(crate) fn read_back(&self) -> Result<(), String> {
        let asks: Vec<(String, u128)> = {
            let state = self.lock();
            if !state.unread {
                return Ok(());
            }
            let each = state.entries.iter();
            let asks = each
                .map(|entry| (entry.configured.name().to_string(), entry.queue))
                .collect();
            drop(state);
            asks
        };
        self.debugging.read_back()?;
        let mut read = Vec::with_capacity(asks.len());
        for (name, queue) in asks {
            let unread = |error: &dyn fmt::Display| format!("the Subscription '{name}': {error}");
            let standing = self
                .storage
                .read_subscription_state(queue)
                .map_err(|error| unread(&error))?;
            let held = self
                .storage
                .read_held(queue, 0, 0)
                .map_err(|error| unread(&error))?
                .count;
            read.push((standing, held));
        }
        let mut state = self.lock();
        // Read by another meanwhile, an act may have changed it since.
        if std::mem::take(&mut state.unread) {
            for (entry, (standing, held)) in state.entries.iter_mut().zip(read) {
                if let Some(kept) = standing {
                    entry.standing = Standing::from(kept);
                }
                (entry.held, entry.pending) = (held, held > 0);
            }
        }
        drop(state);
        self.wake.notify_all();
        Ok(())
    }
}
