//! The hand-over (`super`, *Each head read once; its successor handed
//! over*): once a head moves, the Message now heading it, of those kept
//! behind it, taken up — the first kept, or the one heading it that
//! reached the step's queue after those behind it — each head read once;
//! and the send step's next of a sequence taken up beside the send ahead
//! of it.

use persist::storage::XmipStorage;

use super::super::head::{Stands, read_head};
use super::super::queued::Queued;
use super::{Heads, Positions, Seen};

impl Heads {
    /// One due page can include the cuts of several interleaved sequences.
    /// Use it only for lanes whose first missing place lies in this page.
    pub(crate) fn refill_page(
        &mut self,
        (queue, cut): (u128, u64),
        page: &[Queued],
        (next, frontier): (Option<u64>, u64),
    ) {
        self.refilled(queue, page, (next, frontier));
        let Some(end) = next else { return };
        let mut others = Vec::new();
        for entry in page {
            let [(other, _)] = entry.places.as_slice() else {
                return;
            };
            if *other != queue
                && self.lanes.get(other).is_some_and(|lane| {
                    lane.cut
                        .is_some_and(|from| (cut..end.min(frontier)).contains(&from))
                        && lane.waiting.len() < super::KEPT
                })
                && !others.contains(other)
            {
                others.push(*other);
            }
        }
        for other in others {
            self.refilled(other, page, (next, frontier));
        }
    }

    /// A local send already taken from this lane will call `ended` and
    /// queue a fresh check, even on failure. Until then its successor is
    /// taken by `next_of` when the send heads here. Do not read the head
    /// or register a remote watch for the rest of that backlog in between.
    /// This defers scheduling only. The send still proves every head and
    /// waits for durability before its first byte.
    ///
    /// # Errors
    /// As for [`Self::handed`].
    pub(crate) fn handed_for_send(
        &mut self,
        storage: &dyn XmipStorage,
    ) -> Result<(Vec<Queued>, Positions), String> {
        self.check
            .retain(|queue| self.lanes.get(queue).is_none_or(|lane| lane.taken == 0));
        self.handed(storage)
    }

    /// Each Message now heading every sequence it holds a place in, of those
    /// whose head moved, taken up; each head found ahead of the next to wait
    /// on. One read of each moved head, none of the queue.
    ///
    /// # Errors
    /// Xmip Storage did not answer a head's read, in words: what was not
    /// asked yet is asked the next time.
    pub fn handed(
        &mut self,
        storage: &dyn XmipStorage,
    ) -> Result<(Vec<Queued>, Positions), String> {
        let mut check = std::mem::take(&mut self.check);
        check.sort_unstable();
        check.dedup();
        let (mut goes, mut waits) = (Vec::new(), Vec::new());
        let unread: Vec<u128> = check
            .iter()
            .copied()
            .filter(|queue| {
                self.lanes.get(queue).is_some_and(|lane| {
                    !lane.waiting.is_empty() && matches!(lane.head, Seen::Stale)
                })
            })
            .collect();
        if unread.len() > 1 {
            match storage.read_heads(&unread, 1) {
                Ok(read) if read.len() == unread.len() => {
                    for (queue, head) in unread.into_iter().zip(read) {
                        if let Some(lane) = self.lanes.get_mut(&queue) {
                            lane.head = Seen::Read(super::HeadRead::of(queue, head), false);
                        }
                    }
                }
                answer => {
                    self.check.extend(check);
                    return Err(match answer {
                        Err(why) => why.to_string(),
                        _ => "Storage answered a different number of heads".to_string(),
                    });
                }
            }
        }
        for (at, queue) in check.iter().enumerate() {
            while let Some(front) = self.front(*queue) {
                match self.standing(storage, &front) {
                    Ok(None) => {
                        self.take(&front);
                        goes.push(front);
                    }
                    Ok(Some(positions)) => {
                        waits.extend(positions);
                        // The one heading it kept further back, where one is
                        // and heads the rest of its sequences too.
                        let Some(heading) = self.heading(*queue) else {
                            break;
                        };
                        match self.standing(storage, &heading) {
                            Ok(None) => {
                                self.take(&heading);
                                goes.push(heading);
                            }
                            Ok(Some(positions)) => waits.extend(positions),
                            Err(why) => {
                                self.check.extend(&check[at..]);
                                return Err(why);
                            }
                        }
                        break;
                    }
                    Err(why) => {
                        self.check.extend(&check[at..]);
                        return Err(why);
                    }
                }
            }
            self.forget_if_done(*queue);
        }
        Ok((goes, waits))
    }

    /// The Message kept behind the head of `queue` that heads it as last
    /// read, where one does: one that reached the step's queue after those
    /// behind it in the sequence, as a Stream that went through a Work
    /// Process reaches its Send Port's queue (ADR-0018, amendment
    /// 2026-12-05).
    fn heading(&self, queue: u128) -> Option<Queued> {
        let lane = self.lanes.get(&queue)?;
        let Seen::Read(read, _) = &lane.head else {
            return None;
        };
        let first = read.first()?;
        lane.waiting
            .iter()
            .find(|kept| kept.places.contains(&(queue, first)))
            .cloned()
    }

    /// The first kept behind the head of `queue`, taken up while the Message
    /// heading it is still under way: the send step's next of a sequence,
    /// waiting beside the send ahead of it under its claim (ADR-0018,
    /// amendment 2026-11-15). Ended as any taken up is ([`Heads::ended`]):
    /// kept again where it waits after all.
    pub fn next_of(&mut self, queue: u128) -> Option<Queued> {
        let front = self.front(queue)?;
        self.take(&front);
        Some(front)
    }

    /// Whether `queued`, kept, heads every sequence it holds a place in, each
    /// head not known read now: `None` where it does, or it is the first met
    /// of a sequence never read; else each head newly found ahead of it.
    pub(super) fn standing(
        &mut self,
        storage: &dyn XmipStorage,
        queued: &Queued,
    ) -> Result<Option<Positions>, String> {
        let mut behind = false;
        let mut positions = Vec::new();
        for (queue, holder) in &queued.places {
            let Some(lane) = self.lanes.get_mut(queue) else {
                continue;
            };
            if lane.headed_by(*queue, *holder) {
                continue;
            }
            // Behind one kept ahead of it: asked once that one is gone.
            if lane
                .waiting
                .front()
                .is_some_and(|front| front.place() < queued.place())
            {
                behind = true;
                continue;
            }
            if matches!(lane.head, Seen::Unread) && lane.taken == 0 {
                continue;
            }
            if !matches!(lane.head, Seen::Read(..)) {
                lane.head = Seen::Read(read_head(storage, *queue)?, false);
            }
            if let Seen::Read(read, waited) = &mut lane.head
                && let Stands::Behind(at) = read.stands(*queue, *holder)
            {
                behind = true;
                if !*waited {
                    *waited = true;
                    positions.push(at);
                }
            }
        }
        Ok(behind.then_some(positions))
    }
}
