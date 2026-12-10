//! What a Receive Location's serve has carrying: its node, how many
//! arrivals are not yet told, and every reason a telling that may mend was
//! heard for, each audited once (`super::Receiving::serve`).

use std::collections::BTreeSet;

/// What a Location's serve has carrying.
pub(super) struct Carrying<'a> {
    pub(super) node: &'a str,
    /// How many arrivals are carried and not yet told.
    pub(super) count: usize,
    heard: BTreeSet<String>,
}

impl<'a> Carrying<'a> {
    /// Nothing carrying yet on a Location of the node at `node`.
    pub(super) const fn new(node: &'a str) -> Self {
        Self {
            node,
            count: 0,
            heard: BTreeSet::new(),
        }
    }

    /// Whether `why` is heard for the first time on this serve; kept, so
    /// it is heard once.
    pub(super) fn first_heard(&mut self, why: &str) -> bool {
        !self.heard.contains(why) && self.heard.insert(why.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reason_is_heard_once() {
        let mut carrying = Carrying::new("node");
        assert!(carrying.first_heard("busy"));
        assert!(!carrying.first_heard("busy"));
        assert!(carrying.first_heard("refused"));
    }
}
