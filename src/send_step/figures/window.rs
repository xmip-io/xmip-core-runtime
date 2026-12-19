//! Ordering of failed-queue window reads, independent of when they land.

use super::Window;

impl Window {
    /// Whether this was read after `other`: the index's next place, and
    /// how many ever left it — its next place less its count — only grow,
    /// so a later read has both at least as far, and one of them further.
    pub(super) fn after(&self, other: &Self) -> bool {
        let (Some(this), Some(that)) = (self.read_at, other.read_at) else {
            return false;
        };
        let left = |(next, count): (u64, u64)| next.saturating_sub(count);
        this != that && this.0 >= that.0 && left(this) >= left(that)
    }
}
