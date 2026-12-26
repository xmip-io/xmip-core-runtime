//! What one Debatch holds of the node's batch allowance, and how much of it
//! it went without (`crate::budget::NodeBudget::batches`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::budget::Budget;

/// One Debatch's part of the allowance, let go of as it is dropped.
pub(super) struct Allowance {
    budget: Arc<Budget>,
    charged: AtomicU64,
    /// What it would have held had the charge refused last been given, zero
    /// while none was refused.
    wanted: AtomicU64,
}

impl Allowance {
    pub(super) fn of(budget: &Arc<Budget>) -> Self {
        Self {
            budget: Arc::clone(budget),
            charged: AtomicU64::new(0),
            wanted: AtomicU64::new(0),
        }
    }

    /// `bytes` more of it held.
    ///
    /// # Errors
    /// No room for them now, or ever where they pass the whole allowance:
    /// [`Self::wanted`] tells the two apart.
    pub(super) fn charge(&self, bytes: usize) -> Result<(), String> {
        let bytes = bytes as u64;
        self.budget.try_charge(bytes).map_err(|held| {
            let wanted = self.held().saturating_add(bytes);
            self.wanted.store(wanted, Ordering::Relaxed);
            format!(
                "Debatch metadata exceeds available node memory \
                 ({held} bytes held, {bytes} requested, {} allowed)",
                self.budget.most()
            )
        })?;
        self.charged.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    /// What it holds.
    pub(super) fn held(&self) -> u64 {
        self.charged.load(Ordering::Relaxed)
    }

    /// What it would have held where a charge was refused.
    pub(super) fn wanted(&self) -> Option<u64> {
        Some(self.wanted.load(Ordering::Relaxed)).filter(|wanted| *wanted > 0)
    }

    /// What no Debatch or Batch holds now.
    pub(super) fn left(&self) -> u64 {
        self.budget.most().saturating_sub(self.budget.held())
    }
}

impl Drop for Allowance {
    fn drop(&mut self) {
        self.budget.release(self.held());
    }
}
