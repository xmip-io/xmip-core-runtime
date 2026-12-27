//! A scan of a queue the node sends: what is due in it that no live claim
//! holds, claimed in the order it fell due, each under a place the Send
//! pool admits, and none past the last place it has. Only what is due is
//! read (the owner, 2026-10-19). A Message that failed stays in its queue
//! for an operator, in a part of the queue's index of its own, never read,
//! and counted in the queue's index of failed Messages; a Resume moves it to
//! a new place. What goes one at a time per key is the sequence's: a
//! Message that does not head its sequence is passed by its send and taken
//! up again once it does (`crate::sequence`). Every claim a scan takes
//! reads the Message's place again under it, its due time with it, and
//! sends only what is still there, due and to be sent; and a scan takes
//! nothing this node settled after its read began (`super::settles`).
//!
//! **A queue is read on from where its reads have gone** (ADR-0018,
//! amendment 2026-12-05; open problems 101 and 328): a scan asked by a
//! Publication, a wake or a place freed reads what arrived since its reads
//! last went, and the retries that are due; only the scan of every queue,
//! at `[tuning] send_scan`, reads one from its start. What waits behind the
//! head of a sequence its Stream holds end to end is kept by the head
//! (`crate::sequence::Heads`), never claimed or read again, and handed over
//! the moment the head moves, read once under its claim (`super::handing`). Until
//! 2026-12-05 every Stream that ended read every queue from its start, and
//! 2,000 files of a Receive Location going one at a time cost 5.6 to 6.6 ms
//! of processor time each with Xmip Storage in memory, against 0.8 ms side
//! by side; read on, and each head read where it lies, 0.94 ms against
//! 0.75.

use std::collections::HashSet;

use route::Subscriber;
use schedule::due::Due;
use xcore::clock::{between, nanos};
use xcore::lock::Locked;

use super::Departure;
use super::claimed::{Spot, Unclaimed, placed};
use super::handing::handing;
use super::reading::Reading;
use super::settles::ScanRead;
use super::steps::{Step, Steps};
use crate::message_path::Runtime;
use crate::queue_watch::Woken;
use crate::sequence::{Met, Positions, Queued, TakenUp};

/// What is due in `queue`, bound for `to`, that this node is to send now —
/// each under a place its Send pool admits, and where none is left the
/// queue starved until one frees: first each Message now heading a
/// sequence whose head moved, handed over by its place; then, where `read`
/// says — `whole` from its start, else on from where its reads went —
/// what is due, in the order it fell due ([`Reading`]), from what a wake
/// brought of it where `woken` says, with when its read began, each that
/// no live claim holds and that heads its sequences claimed. On a
/// Sequential Send Port only the oldest of each sequence that nothing is in
/// flight, waiting or blocked before it, read before it is claimed and
/// again once it is, its queue read in its order with what waits for a
/// retry and, where it blocks, what failed. A retry not yet due is passed
/// over unclaimed, the queue woken for its due time ([`Due`]); a read to
/// the end of what is due forgets every place passed over that is gone
/// from it.
///
/// Each is told by `ready` the moment it is found, never kept until the read
/// ends: on a Sequential Send Port each is claimed here before the next is
/// read, a disk's sync and a standby's receipt each beside a witness, and
/// until 2026-12-27 the first of a page of 64 waited for the last (open
/// problem 718).
pub(super) fn scan(
    runtime: &Runtime<'_>,
    to: &Subscriber,
    queue: u128,
    woken: Option<(Woken, i128)>,
    (read, whole): (bool, bool),
    ready: &dyn Fn(Ready),
) {
    if handing(runtime, (to, queue), ready).is_none() || !read {
        return;
    }
    runtime.send.reconcile_receipt();
    let mut waits = Due::of(to.name());
    // Its read, from now, and from as a wake's wait was asked where it reads
    // the page that wake brought: what this node settles after that it
    // never takes. A page read before a settle it can no longer tell apart
    // is read again (`super::settles`).
    let mut read = ScanRead::begun(runtime.send, queue);
    let from = runtime.send.reads_from(queue, whole);
    let woken = woken.map(|(mut woken, at)| {
        if woken.due.is_some() && !read.reads_wake(woken.asked) {
            woken.due = None;
        }
        (woken, at)
    });
    // Begun as its first page was read: where a wake brought it, as that
    // wait was asked (`super::due`).
    let brought = woken.as_ref().map(|(woken, _)| woken);
    let began = runtime.send.reading(queue, brought);
    let went = scanning(
        runtime,
        (to, queue, from),
        &mut waits,
        (woken, &read),
        ready,
    );
    runtime.send.went(queue, went.fresh());
    // Read to its end, it read every retry the queue keeps, whatever it
    // read from: those sort after every Message due since it was held.
    runtime
        .send
        .waited(queue, (waits, began), matches!(went, Went::End(_)));
}

/// How a read of a queue went, for where its reads go on from
/// ([`super::SendStep::went`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Went {
    /// Read to the end of what is due: its reads go on from this place,
    /// after the last Message due since it was held that it passed.
    End(u64),
    /// Stopped — no place in the Send pool for what it met, as many as are
    /// kept behind heads, or Xmip Storage did not answer a head's read: its
    /// reads go on from this place, the first Message due since it was held
    /// that it did not pass.
    Stopped(u64),
    /// Xmip Storage did not answer: read on from where its reads had gone.
    Unanswered,
}

impl Went {
    /// Where the reads of a queue go on from after it: `None` where they
    /// stay where they were.
    const fn fresh(self) -> Option<u64> {
        match self {
            Self::End(fresh) | Self::Stopped(fresh) => Some(fresh),
            Self::Unanswered => None,
        }
    }
}

/// [`scan`]'s reading of `queue` from `from`, the retries it found not yet
/// due kept in `waits`, under `read`, each it found to send told by
/// `ready`: how its read went.
fn scanning(
    runtime: &Runtime<'_>,
    (to, queue, from): (&Subscriber, u128, (u64, u64)),
    waits: &mut Due,
    (woken, read): (Option<(Woken, i128)>, &ScanRead<'_>),
    ready: &dyn Fn(Ready),
) -> Went {
    let step = runtime.send;
    let whole = from == (0, 0);
    // Before its first entry: a head that moves from here on is the next
    // read's to take up (`super::behind`).
    let began = step.lock().behind.began();
    let mut present = HashSet::new();
    // What each it finds took so far: the wake reaching this read.
    let mut steps = Steps::default();
    if let Some((woken, read)) = &woken {
        steps.set(Step::Woken, between(woken.at, *read));
    }
    let mut reading = Reading::of(step, queue, from, woken.map(|(woken, _)| woken));
    let mut answered = false;
    // The place after the last Message due since it was held that it passed.
    let mut passed = from.1;
    // What it waits on, named to the watch once it is read.
    let mut heads = Positions::new();
    let went = loop {
        let next = match reading.next(waits) {
            Ok(next) => next,
            Err(why) => {
                step.queue_read(to.name(), Some(why.to_string()));
                break Went::Unanswered;
            }
        };
        if !answered {
            answered = true;
            step.queue_read(to.name(), None);
        }
        let Some((held, due_in, asked)) = next else {
            step.read_to_end(queue, whole.then_some(&present));
            break Went::End(passed);
        };
        let at = (held.due_at(), held.sequence);
        present.insert((held.hold.journey, held.sequence));
        if !held.failed {
            if let Some(left) = due_in {
                // Its retry is not due: nothing claims it.
                waits.wakes_at(asked.saturating_add(nanos(left)));
            } else {
                let entry = Entry::read(&held, steps.clone(), reading.took());
                let met = (Some((read, began)), false);
                match offer(runtime, (to, queue), entry, met, ready) {
                    Some(mut ahead) => heads.append(&mut ahead),
                    // What is due since it was held comes first, in its
                    // places' order: one stopped at is the first not passed.
                    None => break Went::Stopped(if at.0 == 0 { at.1 } else { passed }),
                }
            }
        }
        if at.0 == 0 {
            passed = at.1.saturating_add(1);
        }
    };
    if !heads.is_empty() {
        step.wait_on_remote(&heads, queue);
    }
    went
}

/// A queue entry offered for admission. A hand-over needs only the bounded
/// identifiers already kept by its head; the entry itself is read under
/// its claim, including its current identity and due time.
pub(super) struct Entry {
    pub(super) id: xcore::JourneyId,
    pub(super) at: (u64, u64),
    pub(super) queued: Option<Queued>,
    pub(super) since: i64,
    pub(super) steps: Steps,
    pub(super) due: Option<std::time::Duration>,
}

impl Entry {
    fn read(held: &persist::storage::Held, steps: Steps, due: Option<std::time::Duration>) -> Self {
        Self {
            id: held.hold.journey,
            at: (held.due_at(), held.sequence),
            queued: Queued::of(held)
                .ok()
                .filter(|queued| !queued.places.is_empty()),
            since: crate::pressure::since(held),
            steps,
            due,
        }
    }

    pub(super) fn handed(queued: Queued) -> Self {
        Self {
            id: queued.journey,
            at: queued.at,
            since: queued.since,
            queued: Some(queued),
            steps: Steps::default(),
            due: None,
        }
    }
}

/// `entry`, offered to be sent from `queue`, bound for
/// `to`: passed where this node sends it already or claimed it in a
/// Publication not yet handed to its send step, is claiming it, passed it
/// over, or — where `read` says, the scan's read under way — settled it
/// since that read began; where its Stream holds a place in a sequence and
/// it was not `handed` over, met by what the step keeps of its queue's
/// heads (`crate::sequence::Heads`), kept there where it waits behind one —
/// each head newly found ahead of it said — and passed; else admitted to a
/// place in the Send pool, told by `ready` and claimed, its claim taken on a send thread or,
/// on a Destination naming a Correlation, here, so the places it takes
/// follow its queue's order. `None` where the pool has no place for it.
pub(super) fn offer(
    runtime: &Runtime<'_>,
    (to, queue): (&Subscriber, u128),
    entry: Entry,
    (read, handed): (Option<(&ScanRead<'_>, u64)>, bool),
    ready: &dyn Fn(Ready),
) -> Option<Positions> {
    let step = runtime.send;
    let Entry {
        id,
        at,
        queued,
        since,
        steps,
        due,
    } = entry;
    let place = (id, at.1);
    // In a send here, or to be handed to one — where it is kept as met, so
    // a pass that lets it go knows its place, and one handed over by the
    // step's heads is ended with that send — taken, passed over, or settled
    // here since this read began, which is that pass's past.
    let (known, kept) = {
        let mut state = step.lock();
        let met = if let Some(owned) = state.owned.get_mut(&id) {
            owned.at = Some(at);
            let keeps = handed && owned.kept.is_none();
            if keeps {
                owned.kept.clone_from(&queued);
            }
            (true, keeps)
        } else {
            // Claimed in a Publication not yet handed here: this node's, its
            // place kept for the pass it is handed to (open problem 443).
            let publishing = state.publishing.get_mut(&id).map(|met| *met = Some(at));
            let known = publishing.is_some()
                || state.taking.contains_key(&id)
                || state
                    .passed
                    .get(&queue)
                    .is_some_and(|set| set.contains(&place))
                || read.is_some_and(|(read, began)| {
                    let settled = read.settled_since(&state, id);
                    if settled == Some(true) {
                        // This scan can itself have consumed the settle's
                        // request while reading a page older than the settle.
                        state.revisit(queue, at);
                    }
                    // Known to wait behind a head no Stream of it holds — its
                    // Send Port's, its Group's — that has not moved, or behind
                    // the one this read took up first (`super::behind`).
                    settled.is_some() || !state.behind.takes(id, queue, began)
                });
            (known, false)
        };
        drop(state);
        met
    };
    if known {
        if handed
            && !kept
            && let Some(queued) = &queued
        {
            // Handed over, yet being claimed or passed over: let go of.
            step.recheck(queue, queued, TakenUp::Gone);
        }
        return Some(Positions::new());
    }
    // Behind a head its Stream waits on: kept, never claimed or read again
    // until the head moves.
    if let Some(queued) = queued.as_ref().filter(|_| !handed) {
        let met = step
            .heads
            .locked()
            .entry(queue)
            .or_default()
            .met(step.storage.as_ref(), queued);
        match met {
            Ok((Met::Goes, _)) => {}
            Ok((Met::Waits, ahead)) => return Some(ahead),
            Ok((Met::Known | Met::Unkept, _)) => return Some(Positions::new()),
            // As many as a queue keeps, or Xmip Storage did not answer: read
            // on from here once it is asked again.
            Ok((Met::Full, _)) | Err(_) => return None,
        }
    }
    let lane = runtime.sends.lane(to);
    if step.admit(lane, 1) == 0 {
        // The pool is full: the rest waits unclaimed, read again once a
        // place frees, so nothing claimed lapses behind a backlog and
        // nothing waits in memory.
        if let Some(queued) = &queued {
            step.ended(queue, queued, TakenUp::Back);
        }
        step.starve(queue, Some((lane, since)));
        return None;
    }
    step.lock().taking.insert(id, lane);
    let mut unclaimed = Unclaimed {
        to: to.clone(),
        lane,
        spot: Spot {
            id,
            queue,
            at,
            kept: queued,
        },
        steps,
    };
    if let Some(due) = due {
        unclaimed.steps.set(Step::Due, due);
    }
    unclaimed.steps.ready();
    let sequenced = !crate::sequence::points_of(runtime.sends, to).is_empty()
        || crate::sequence::grouped(runtime.sends, to);
    if sequenced {
        // Claimed here, in the queue's order, so the places a Message
        // takes once its Stream heads follow the Ledger's order: no
        // two send threads race for them (`crate::sequence::heading`).
        match placed(runtime, &unclaimed) {
            Ok(mut departure) => {
                departure.steps.ready();
                ready(Ready::Claimed(Box::new(departure)));
            }
            Err(untaken) => step.untake(&unclaimed.spot, untaken),
        }
    } else {
        // Claimed on a send thread, so a backlog's claims share their
        // commits rather than wait one by one here.
        ready(Ready::Unclaimed(Box::new(unclaimed)));
    }
    Some(Positions::new())
}

/// What a scan found to send, told as it is found.
pub(super) enum Ready {
    /// Under a place admitted, to be claimed and read on a send thread.
    Unclaimed(Box<Unclaimed>),
    /// Claimed already, in the queue's order, its places taken.
    Claimed(Box<Departure>),
}
