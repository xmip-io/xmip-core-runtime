//! Work Process waits and the order of resumed arrivals.

use super::{Position, ReceivedWork, Taking, Watched};

impl Taking<'_> {
    /// What a turn of `work` over the Instance `instance`, read at the turn
    /// `over`, waits on where that Instance does not take it, or moved since:
    /// the Instance, and where it is the one `work` started — no key of
    /// `keys` naming one — each key, held by none.
    pub(super) fn waits_for(
        &self,
        (instance, over): (u128, u64),
        work: &ReceivedWork,
        keys: &[(u32, String)],
    ) -> Vec<Position> {
        let mut on = vec![Position {
            watched: Watched::Instance(instance),
            at: over,
        }];
        if instance == work.journey.journey_id().value() {
            on.extend(keys.iter().map(|key| Position {
                watched: Watched::Key(self.correlation(key)),
                at: 0,
            }));
        }
        on
    }
}
