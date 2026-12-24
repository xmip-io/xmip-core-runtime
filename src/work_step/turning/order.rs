//! Work Process waits and the order of resumed arrivals.

use super::{Position, ReceivedWork, Taking, Watched};

impl Taking<'_> {
    pub(super) fn priority(
        &mut self,
        work: &ReceivedWork,
        keys: &[(u32, String)],
    ) -> Result<Option<Vec<u128>>, String> {
        let queues = super::super::resume::queues(self.running, &work.journey, keys);
        if queues.is_empty() {
            return Ok(Some(queues));
        }
        let heads = self
            .runtime
            .storage
            .read_heads(&queues, 1)
            .map_err(|why| why.to_string())?;
        if heads.len() != queues.len() {
            return Err("incomplete Work Process Resume positions".to_string());
        }
        let mut mine = Vec::new();
        for (queue, head) in queues.into_iter().zip(heads) {
            let page = head.held;
            if page.count == 0 {
                continue;
            }
            if page
                .held
                .first()
                .is_some_and(|first| first.hold.journey == work.journey.journey_id())
            {
                mine.push(queue);
            } else {
                self.why = "a resumed Message of the same key takes its turn first";
                self.on.push(Position {
                    watched: Watched::Head(queue),
                    at: page.next.saturating_sub(page.count),
                });
                return Ok(None);
            }
        }
        Ok(Some(mine))
    }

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
