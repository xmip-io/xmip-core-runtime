//! Where a place stands in its sequence, read from the Ledger: heading it,
//! so work there may go on, or behind, with where the head stands — what
//! it waits on (`persist::storage::Watched::Head`). A place let go of is
//! readable before its sync, so a read that finds a place heading says
//! when the write that let it head — the hand-on of the one before it,
//! wherever that was asked — is durable, where it is not yet
//! (`XmipStorage::read_head`): a send's first byte waits for it, so the
//! order survives any crash (the owner, 2026-11-15: *Wait for the disk*;
//! ADR-0018, amendment 2026-11-15). Where no write under way moved the
//! head, as is common, the read is the one it was and nothing more is read
//! or waited for.

use journey::XmipJourney;
use persist::storage::{Durable, Position, Watched, XmipStorage};
use xcore::lock::Locked;

/// Where a place stands in its sequence, as the Ledger reads it.
#[derive(Clone, Debug)]
pub enum Stands {
    /// It heads it, the write that let it head durable once this says,
    /// where it is not yet.
    Heads(Option<Durable>),
    /// It does not: where the head stands, what it waits on.
    Behind(Position),
}

/// Each sequence the Message of `journey` holds a place in, and who holds
/// the place: its Stream's end to end, by its origin; its Send Port Group
/// delivery's, by the delivery; and its own at the point it is at, by its
/// Journey — in the order work there goes on in.
pub fn held_by(journey: &XmipJourney) -> impl Iterator<Item = (u128, u128)> {
    let member = journey.journey_id().value();
    let stream = super::kept::streamed(journey.received());
    let group = journey
        .group
        .as_ref()
        .and_then(|group| Some((group.queue?, group.delivery)));
    let own = journey
        .sequences
        .iter()
        .map(move |sequenced| (sequenced.queue, member));
    stream.chain(group).chain(own)
}

/// Whether the Message of `journey` may go on: it heads every sequence it
/// holds a place in ([`held_by`]) — and, where it does, each write that let
/// it head that is not yet durable, what its far end waits for; none where
/// each was durable as read, as is common. `None` where it does not head
/// one.
///
/// # Errors
/// Xmip Storage did not answer, in words.
pub fn may_go(
    storage: &dyn XmipStorage,
    journey: &XmipJourney,
) -> Result<Option<Vec<Durable>>, String> {
    for_send(storage, journey, &mut None)
}

/// The same head check, retaining the second holder from a fresh read
/// solely to schedule a local wait, or the one a remembered head was read with.
pub(crate) fn for_send(
    storage: &dyn XmipStorage,
    journey: &XmipJourney,
    next: &mut Option<u128>,
) -> Result<Option<Vec<Durable>>, String> {
    let mut moving = Vec::new();
    *next = None;
    // A previous attempt can have headed a sequence on this node,
    // then failed and been resumed elsewhere under the same Journey ID.
    let resumed = journey.sequences.iter().any(|s| s.skips)
        && journey
            .entries()
            .iter()
            .rev()
            .any(|entry| entry.action == action::Act::Resume.word());
    for (queue, holder) in held_by(journey) {
        let (standing, second) = if resumed && holder == journey.journey_id().value() {
            fresh(storage, queue, holder)?
        } else {
            standing_with_next(storage, queue, holder)?
        };
        *next = second;
        match standing {
            Stands::Heads(unsynced) => moving.extend(unsynced),
            Stands::Behind(_) => return Ok(None),
        }
    }
    Ok(Some(moving))
}

/// Whether `member` holds the first place in the sequence `queue`.
///
/// # Errors
/// Xmip Storage did not answer, in words.
pub fn heads(storage: &dyn XmipStorage, queue: u128, member: u128) -> Result<bool, String> {
    match stands(storage, queue, member)? {
        Stands::Heads(moving) => {
            if let Some(moving) = moving {
                moving.wait().map_err(|why| why.to_string())?;
            }
            Ok(true)
        }
        Stands::Behind(_) => Ok(false),
    }
}

/// Where the head of the sequence `queue` stands, where `member` does not
/// hold its first place — what it waits on (`persist::storage::Watched::
/// Head`): how many places were ever let go of there, which only one let
/// go of moves — or none where it heads it.
///
/// # Errors
/// Xmip Storage did not answer, in words.
pub fn waits_on(
    storage: &dyn XmipStorage,
    queue: u128,
    member: u128,
) -> Result<Option<Position>, String> {
    Ok(match stands(storage, queue, member)? {
        Stands::Heads(_) => None,
        Stands::Behind(head) => Some(head),
    })
}

/// Where `member` stands in the sequence `queue`, read from the Ledger, or
/// as this process remembers it heading.
///
/// # Errors
/// Xmip Storage did not answer, in words.
pub fn stands(storage: &dyn XmipStorage, queue: u128, member: u128) -> Result<Stands, String> {
    Ok(standing_with_next(storage, queue, member)?.0)
}

pub(super) fn standing_with_next(
    storage: &dyn XmipStorage,
    queue: u128,
    member: u128,
) -> Result<(Stands, Option<u128>), String> {
    if let Some(proof) = headed().get(&(queue, member)) {
        return Ok(proof);
    }
    fresh(storage, queue, member)
}

fn fresh(
    storage: &dyn XmipStorage,
    queue: u128,
    member: u128,
) -> Result<(Stands, Option<u128>), String> {
    let read = read_with(storage, queue, HEAD_AND_NEXT)?;
    Ok((read.stands(queue, member), read.second))
}

/// The head of a sequence as read: who holds its first place, whether it
/// holds any, where its head stands, and when the write that moved it is
/// durable, where it is not yet.
#[derive(Clone, Debug)]
pub struct HeadRead {
    first: Option<u128>,
    second: Option<u128>,
    holds: bool,
    at: Position,
    moving: Option<Durable>,
}

/// How many places are read of a sequence for the one heading it and the
/// one behind it.
pub(crate) const HEAD_AND_NEXT: u32 = 2;

/// `heads`, those of the sequences `queues` as a hand-on left them, each
/// remembered with its disk barrier: the one heading it now asks the Ledger
/// nothing more, and knows who is behind it.
pub(crate) fn remember(queues: &[u128], heads: Vec<persist::storage::Head>) {
    for (queue, head) in queues.iter().zip(heads) {
        let read = HeadRead::of(*queue, head);
        if let Some(first) = read.first {
            let heading = Observed::Heads(read.moving, read.second);
            headed().remember((*queue, first), heading);
        }
    }
}

/// The head of the sequence `queue`, read from the Ledger.
///
/// # Errors
/// Xmip Storage did not answer, in words.
pub fn read_head(storage: &dyn XmipStorage, queue: u128) -> Result<HeadRead, String> {
    read_with(storage, queue, 1)
}

fn read_with(storage: &dyn XmipStorage, queue: u128, most: u32) -> Result<HeadRead, String> {
    let read = storage
        .read_head(queue, most)
        .map_err(|why| why.to_string())?;
    Ok(HeadRead::of(queue, read))
}

impl HeadRead {
    pub(super) fn of(queue: u128, read: persist::storage::Head) -> Self {
        let page = &read.held;
        Self {
            first: page.held.first().map(|first| first.hold.journey.value()),
            second: page.held.get(1).map(|second| second.hold.journey.value()),
            holds: page.count != 0,
            at: Position {
                watched: Watched::Head(queue),
                at: page.next.saturating_sub(page.count),
            },
            moving: read.moving,
        }
    }
}

impl HeadRead {
    /// Where its head stood as read: how many places were ever let go of
    /// there, which only one let go of moves.
    #[must_use]
    pub const fn at(&self) -> u64 {
        self.at.at
    }

    /// Its head as read, to wait on.
    #[must_use]
    pub const fn position(&self) -> Position {
        self.at
    }

    /// Who held its first place as read, where one did.
    #[must_use]
    pub const fn first(&self) -> Option<u128> {
        self.first
    }

    /// Where `member` stands in the sequence `queue`, as this read found
    /// its head.
    ///
    /// A page that reads nothing while the queue still holds places is no
    /// head: only an empty queue is (corrected 2026-10-27; an empty page read
    /// mid-write let a Message overtake under load). A place seen heading
    /// retains its disk barrier. A Behind position is a one-use wait hint,
    /// never permission to proceed. An empty queue proves nothing for later.
    #[must_use]
    pub fn stands(&self, queue: u128, member: u128) -> Stands {
        let standing = match self.first {
            Some(first) if first == member => Stands::Heads(self.moving.clone()),
            Some(_) => Stands::Behind(self.at),
            None if self.holds => Stands::Behind(self.at),
            None => Stands::Heads(self.moving.clone()),
        };
        if self.first.is_some() || self.holds {
            let observed = match &standing {
                Stands::Heads(moving) => Observed::Heads(moving.clone(), None),
                Stands::Behind(at) => Observed::Behind {
                    at: Some(*at),
                    next_to: (self.second == Some(member))
                        .then_some(self.first)
                        .flatten(),
                },
            };
            headed().remember((queue, member), observed);
        }
        standing
    }
}

/// Each sequence the Message of `journey` holds a place in and does not
/// head ([`held_by`]), with where its head was last read: what it
/// waits on, taken up the moment any node moves one (open problem 46,
/// 2026-11-12). None where it heads them all.
///
/// # Errors
/// Xmip Storage did not answer, in words.
pub fn behind(storage: &dyn XmipStorage, journey: &XmipJourney) -> Result<Vec<Position>, String> {
    let mut behind = Vec::new();
    for (queue, holder) in held_by(journey) {
        let observed = headed().take_wait(&(queue, holder));
        behind.extend(match observed {
            Some(position) => Some(position),
            None => waits_on(storage, queue, holder)?,
        });
    }
    Ok(behind)
}

/// Whether the Stream the Message of `journey` was born from heads every
/// sequence it holds a place in end to end: work on it may go on.
///
/// # Errors
/// Xmip Storage did not answer.
pub fn stream_heads(storage: &dyn XmipStorage, journey: &XmipJourney) -> Result<bool, String> {
    let Some(received) = journey.received() else {
        return Ok(true);
    };
    for queue in &received.sequences {
        if !heads(storage, *queue, received.origin)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// What this process has seen head its sequence, carrying the disk barrier
/// until it succeeds. A failed barrier evicts the proof. A place heads until it is let
/// go, and nothing asks of a place once it is let go — its Stream or its
/// Journey has ended — so what is remembered here is never wrong, and a
/// Stream's later steps on this node ask the Ledger nothing (the owner,
/// 2026-10-22: a Receive Location's own sequence costs as little as the
/// Location can make it, never the cluster-wide promise).
struct Headed(std::sync::Mutex<std::collections::HashMap<(u128, u128), Observed>>);

enum Observed {
    // Who a hand-on left behind it, a one-use hint for a local wait.
    Heads(Option<Durable>, Option<u128>),
    // Both are one-use wait hints, never authorization to proceed.
    Behind {
        at: Option<Position>,
        next_to: Option<u128>,
    },
}

/// The most places remembered at once; the oldest are forgotten together.
const REMEMBERED: usize = 65_536;

impl Headed {
    fn get(&self, place: &(u128, u128)) -> Option<(Stands, Option<u128>)> {
        let mut known = self.lock();
        let Observed::Heads(moving, next) = known.get_mut(place)? else {
            return None;
        };
        let proof = match moving.as_ref().and_then(Durable::told) {
            Some(false) => {
                known.remove(place);
                None
            }
            Some(true) => {
                *moving = None;
                Some((Stands::Heads(None), next.take()))
            }
            None => Some((Stands::Heads(moving.clone()), next.take())),
        };
        drop(known);
        proof
    }

    fn take_wait(&self, place: &(u128, u128)) -> Option<Position> {
        match self.lock().get_mut(place) {
            Some(Observed::Behind { at, .. }) => at.take(),
            _ => None,
        }
    }

    fn remember(&self, place: (u128, u128), standing: Observed) {
        let mut known = self.lock();
        if known.len() >= REMEMBERED {
            known.clear();
        }
        known.insert(place, standing);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, std::collections::HashMap<(u128, u128), Observed>> {
        self.0.locked()
    }
}

/// Who `member` was observed immediately behind. Used only to wait beside
/// that local send; its eventual send still checks the head and disk barrier.
pub(crate) fn seen_next_to(queue: u128, member: u128) -> Option<u128> {
    match headed().lock().get_mut(&(queue, member)) {
        Some(Observed::Behind { next_to, .. }) => next_to.take(),
        _ => None,
    }
}

/// Whether this process saw `member` head the sequence `queue`, its disk
/// barrier retained where pending: it heads until let go, and nothing
/// waits on a place let go — as [`stands`] reads it before the Ledger.
pub(super) fn seen_heading(queue: u128, member: u128) -> bool {
    headed().get(&(queue, member)).is_some()
}

fn headed() -> &'static Headed {
    static HEADED: std::sync::LazyLock<Headed> = std::sync::LazyLock::new(|| {
        Headed(std::sync::Mutex::new(std::collections::HashMap::new()))
    });
    &HEADED
}
