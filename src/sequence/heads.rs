//! What a step knows of the heads of the sequences its queue's Messages
//! wait in, and of each the Messages behind its head, in their order
//! (ADR-0066, amendment 2026-11-22; open problem 93: a Work Process's pass
//! took a turn of every entry it read, each claimed, read, asked and given
//! back, and completed one Message a sequence, so 10,777 sales orders went
//! through at two to four a minute).
//!
//! **Each head read once; its successor handed over.** An entry read from
//! the queue says the sequences its Stream holds a place in
//! ([`super::Kept`]), kept as a [`Queued`]: identifiers only. The
//! first of a sequence the step meets is taken up as before, its turn
//! asking the Ledger under its claim; every later one is kept here behind
//! it, and the sequence's head is read once ([`super::read_head`]). One
//! behind the head is not claimed, read or turned: the step waits on the
//! head ([`Positions`]), and once it moves — the watch says so, or a turn
//! here ended — the head is read again and the one now heading is handed
//! over ([`Heads::handed`]), no read of the queue. What a step does costs
//! with its sequences, never with what waits behind them.
//!
//! **Bounded.** At most [`KEPT`] Messages are kept a sequence: past them the
//! sequence is cut, its later ones read again from where it was cut once
//! those kept are gone ([`Heads::refill`]), a range of the queue from there.
//! At most [`MOST`] are kept a queue: a read meeting more stops until some
//! are gone ([`Met::Full`]).
//!
//! **A hint, never the truth.** What is handed over is claimed and asked
//! under its claim as every turn is (`super::heading`): one gone, moved on or
//! another's is let go of ([`Heads::ended`]), one found behind kept again.
//! Lost on a restart, it costs a read of the queue from its start.

use std::collections::{HashMap, HashSet, VecDeque};

use persist::storage::{Position, XmipStorage};
use xcore::XmipJourneyId;

use super::head::{HeadRead, Stands, seen_heading};
use super::queued::Queued;

mod hand_over;

/// The most Messages kept behind one sequence's head: a page of a queue.
pub(super) const KEPT: usize = crate::queue_watch::DUE as usize;

/// The most Messages kept for one queue.
pub(super) const MOST: usize = 65_536;

/// What a step makes of an entry its read of the queue met ([`Heads::met`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Met {
    /// Kept already, or taken up: passed.
    Known,
    /// To be taken up now: it heads its sequences, holds a place in none,
    /// or is the first of its sequence met.
    Goes,
    /// Kept behind its sequence's head.
    Waits,
    /// Past where its sequence is cut: read again once it is read on.
    Unkept,
    /// As many as a queue keeps are kept: the read stops at it.
    Full,
}

/// Each head to wait on, as read: once it moves, what waits behind it is
/// handed over.
pub type Positions = Vec<Position>;

/// How a Message taken up ended, as its step tells it ([`Heads::ended`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TakenUp {
    /// Gone from where it waited: written, failed, or no Message to take
    /// up any more. What it held may have moved.
    Gone,
    /// Behind a head after all: kept again.
    Back,
}

/// What is known of the head of one sequence as read.
#[derive(Clone, Debug, Default)]
enum Seen {
    /// Never read: the first of it met is taken up as before.
    #[default]
    Unread,
    /// Moved since it was read: read again once it is asked.
    Stale,
    /// As read, and whether it was named to wait on.
    Read(HeadRead, bool),
}

/// One sequence: its head as read, the Messages kept behind it in their
/// order, where it is cut, and how many of it are taken up.
#[derive(Debug, Default)]
struct Lane {
    head: Seen,
    waiting: VecDeque<Queued>,
    cut: Option<u64>,
    taken: usize,
    /// Where its head stood as its queue was last read on from the cut and
    /// no room was left to keep more: read on again once the head moves.
    sought: Option<u64>,
}

impl Lane {
    /// Whether `holder` heads the sequence `queue`, this lane, as this
    /// process saw it or as it was last read, wherever its Message lies in
    /// the step's queue: a Stream that went through a Work Process reaches
    /// its Send Port's queue after the Streams behind it, its place maybe
    /// let go of by then — as its turn asks under its claim
    /// (`super::stands`; ADR-0018, amendment 2026-12-05).
    fn headed_by(&self, queue: u128, holder: u128) -> bool {
        seen_heading(queue, holder)
            || matches!(&self.head, Seen::Read(read, _)
                if matches!(read.stands(queue, holder), Stands::Heads(_)))
    }
}

/// What a step knows of the sequences of one queue.
#[derive(Debug, Default)]
pub struct Heads {
    lanes: HashMap<u128, Lane>,
    /// The Messages kept behind a head, and those taken up and not ended.
    known: HashSet<XmipJourneyId>,
    kept: usize,
    /// The sequences whose first kept Message is to be asked again.
    check: Vec<u128>,
}

impl Heads {
    /// `queued`, met by a read of its queue: kept behind its head, or to be
    /// taken up ([`Met`]), its head read where it is not known and it is not
    /// the first of it met; each head newly found ahead of it to wait on.
    ///
    /// # Errors
    /// Xmip Storage did not answer a head's read, in words.
    pub fn met(
        &mut self,
        storage: &dyn XmipStorage,
        queued: &Queued,
    ) -> Result<(Met, Positions), String> {
        if self.known.contains(&queued.journey) {
            return Ok((Met::Known, Vec::new()));
        }
        if queued.places.is_empty() {
            return Ok((Met::Goes, Vec::new()));
        }
        let place = queued.place();
        // Never cut where it heads the sequence: those kept there wait on it,
        // and would wait for good (found 2026-12-05, a burst of files in
        // order stopping at its 87th, the one heading met again once a page
        // was kept behind it).
        let unkept = queued.places.iter().any(|(queue, holder)| {
            self.lanes.get(queue).is_some_and(|lane| {
                (lane.cut.is_some_and(|cut| place >= cut) || lane.waiting.len() >= KEPT)
                    && !lane.headed_by(*queue, *holder)
            })
        });
        if unkept {
            for (queue, _) in &queued.places {
                let lane = self.lanes.entry(*queue).or_default();
                lane.cut = Some(lane.cut.map_or(place, |cut| cut.min(place)));
            }
            return Ok((Met::Unkept, Vec::new()));
        }
        if self.kept >= MOST {
            return Ok((Met::Full, Vec::new()));
        }
        self.keep(queued, None);
        match self.standing(storage, queued)? {
            None => {
                self.take(queued);
                Ok((Met::Goes, Vec::new()))
            }
            Some(positions) => Ok((Met::Waits, positions)),
        }
    }

    /// The head of `queue` moved, or may have: read again once asked, and
    /// what waits first behind it asked. Whether it keeps anything of it.
    pub fn moved(&mut self, queue: u128) -> bool {
        let Some(lane) = self.lanes.get_mut(&queue) else {
            return false;
        };
        lane.head = Seen::Stale;
        self.check.push(queue);
        true
    }

    /// Where the head of `queue` stood as read, where it was named to wait
    /// on and no move of it was told since.
    #[must_use]
    pub fn waits_at(&self, queue: u128) -> Option<Position> {
        match &self.lanes.get(&queue)?.head {
            Seen::Read(read, true) => Some(read.position()),
            _ => None,
        }
    }

    /// The head of `queue` stands at `at` now, as the watch says: read again
    /// once asked where it was read before it got there, else nothing, its
    /// move told already. Whether it keeps anything of it.
    pub fn moved_to(&mut self, queue: u128, at: u64) -> bool {
        match self.lanes.get(&queue).map(|lane| &lane.head) {
            None => false,
            Some(Seen::Read(read, _)) if read.at() >= at => true,
            Some(_) => self.moved(queue),
        }
    }

    /// Every head read again once asked: the bound on a wake that never
    /// came.
    pub fn moved_every(&mut self) {
        let queues: Vec<u128> = self.lanes.keys().copied().collect();
        for queue in queues {
            self.moved(queue);
        }
    }

    /// Whether a head moved since it was asked.
    #[must_use]
    pub fn to_hand(&self) -> bool {
        !self.check.is_empty()
    }

    /// `queued`, taken up, ended as `how` says: what it held asked again,
    /// and kept again where it is behind after all.
    pub fn ended(&mut self, queued: &Queued, how: TakenUp) {
        if !self.known.remove(&queued.journey) {
            return;
        }
        for (queue, _) in &queued.places {
            if let Some(lane) = self.lanes.get_mut(queue) {
                lane.taken = lane.taken.saturating_sub(1);
            }
            self.moved(*queue);
        }
        if how == TakenUp::Back {
            self.keep(queued, None);
        }
    }

    /// `queued`, its pass ended behind a head it asked under its claim, kept
    /// by every place it holds now — those of its Send Port, its Send
    /// Locations and its Group, taken late, among them — so it is handed
    /// over as that head moves, never claimed to be found behind again.
    /// `taken` is it as taken up from here, where it was.
    pub fn behind(&mut self, taken: Option<&Queued>, queued: &Queued) {
        if let Some(taken) = taken {
            self.ended(taken, TakenUp::Gone);
        }
        if self.known.contains(&queued.journey) {
            return;
        }
        self.keep(queued, None);
        for (queue, _) in &queued.places {
            self.moved(*queue);
        }
    }

    /// Whether the Message of `journey` is kept behind a head here, or taken
    /// up from here and not ended.
    #[must_use]
    pub fn knows(&self, journey: XmipJourneyId) -> bool {
        self.known.contains(&journey)
    }

    /// A sequence that is cut and whose kept Messages cannot go on — all
    /// gone, or, none taken up, none of them heading it as last read, so the
    /// one heading it lies past the cut: where to read its queue on from for
    /// the rest of it.
    #[must_use]
    pub fn refill(&self) -> Option<(u128, u64)> {
        self.lanes.iter().find_map(|(queue, lane)| {
            let cut = lane.cut?;
            let stopped = lane.waiting.is_empty()
                || (lane.taken == 0
                    && matches!(&lane.head, Seen::Read(read, _) if lane.sought != Some(read.at()))
                    && !lane.waiting.iter().any(|kept| {
                        kept.places
                            .iter()
                            .any(|(held, holder)| held == queue && lane.headed_by(*queue, *holder))
                    }));
            stopped.then_some((*queue, cut))
        })
    }

    /// `page`, read for the sequence `queue` from where it was cut, before
    /// `frontier`, where the step's own read stands: its Messages there kept,
    /// up to `KEPT` and the one heading it past them, and the sequence cut
    /// again at the first not kept, else where the next page starts, `next`,
    /// or no more once the page reached `frontier` or the end.
    pub fn refilled(&mut self, queue: u128, page: &[Queued], (next, frontier): (Option<u64>, u64)) {
        let Some(cut) = self.lanes.get(&queue).and_then(|lane| lane.cut) else {
            return;
        };
        let (mut unkept, mut reached) = (None, false);
        for queued in page {
            let place = queued.place();
            let Some((_, holder)) = queued.places.iter().find(|(held, _)| *held == queue) else {
                continue;
            };
            if place < cut || self.known.contains(&queued.journey) {
                continue;
            }
            if place >= frontier {
                reached = true;
                break;
            }
            let room = self
                .lanes
                .get(&queue)
                .is_some_and(|lane| lane.waiting.len() < KEPT || lane.headed_by(queue, *holder));
            if room && self.kept < MOST {
                self.keep(queued, Some(queue));
            } else {
                unkept.get_or_insert(place);
            }
        }
        let cut_at = match unkept {
            Some(place) => Some(place),
            None if reached => None,
            None => next.filter(|next| *next < frontier),
        };
        if let Some(lane) = self.lanes.get_mut(&queue) {
            lane.cut = cut_at;
            lane.sought = match &lane.head {
                Seen::Read(read, _) if lane.waiting.len() >= KEPT => Some(read.at()),
                _ => None,
            };
        }
        self.check.push(queue);
    }

    /// How many Messages it keeps behind a head now.
    #[must_use]
    pub const fn kept(&self) -> usize {
        self.kept
    }

    /// Whether a sequence holds more Messages than it keeps.
    #[must_use]
    pub fn cut(&self) -> bool {
        self.lanes.values().any(|lane| lane.cut.is_some())
    }

    /// `queued` kept behind its head in each sequence it holds a place in —
    /// or only `in_lane` — in its place's order.
    fn keep(&mut self, queued: &Queued, in_lane: Option<u128>) {
        for (queue, _) in &queued.places {
            if in_lane.is_some_and(|lane| lane != *queue) {
                continue;
            }
            let lane = self.lanes.entry(*queue).or_default();
            let at = lane
                .waiting
                .partition_point(|kept| kept.place() < queued.place());
            lane.waiting.insert(at, queued.clone());
        }
        self.known.insert(queued.journey);
        self.kept += 1;
    }

    /// `queued`, heading its sequences, taken up: no longer kept, taken.
    fn take(&mut self, queued: &Queued) {
        for (queue, _) in &queued.places {
            if let Some(lane) = self.lanes.get_mut(queue) {
                // A journey is kept once. The normal hand-over takes the front,
                // so leave the rest of the queue untouched in that case.
                if lane
                    .waiting
                    .front()
                    .is_some_and(|first| first.journey == queued.journey)
                {
                    lane.waiting.pop_front();
                } else {
                    lane.waiting.retain(|kept| kept.journey != queued.journey);
                }
                lane.taken += 1;
            }
        }
        self.kept = self.kept.saturating_sub(1);
    }

    /// The first kept behind the head of `queue`.
    fn front(&self, queue: u128) -> Option<Queued> {
        self.lanes.get(&queue)?.waiting.front().cloned()
    }

    /// A sequence with nothing kept, cut or taken up, forgotten.
    fn forget_if_done(&mut self, queue: u128) {
        let done = self
            .lanes
            .get(&queue)
            .is_some_and(|lane| lane.waiting.is_empty() && lane.cut.is_none() && lane.taken == 0);
        if done {
            self.lanes.remove(&queue);
        }
    }
}

#[cfg(test)]
mod tests;
