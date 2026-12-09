//! What a node's send step counts per Send Port, the last Message that
//! failed there with its reason, and the Messages that failed waiting in
//! its queue for an operator: what its snapshot publishes at the Port's
//! scope (`crate::running::publication`), so every surface shows it.
//!
//! **Now, and what was.** `failing`, `oldest_failing` and `blocked` are the
//! queue as it stands, as Xmip Storage keeps it: the count and the oldest
//! of the queue's index of failed Messages in the Ledger, written with each
//! failure and each act on one, whichever node failed it
//! (`persist::storage::FailedQueue`); `sent`, `failed` and `last_failure`
//! are history since the node started. Until 2026-10-06 `last_failure` was
//! filled from the queue where the node had seen none fail, so history and
//! now were one figure.
//!
//! **The node keeps a window, not the backlog.** Of each Port's index it
//! keeps how many wait and the oldest `[tuning] failed_window` of them, read
//! again only where the index's places moved since the last read; the rest
//! are read from Xmip Storage a page at a time ([`SendStep::failed_messages`]).
//! Until 2026-10-16 the node kept every one a scan had read Failed, so its
//! memory grew with the failures (open problem 34).

use std::collections::{BTreeMap, HashSet};
use std::fmt;

use observe::{FailedMessages, LastFailure};
use persist::storage::Failed;
use xcore::JourneyId;

use super::SendStep;

/// The oldest failed Messages of one Send Port the node keeps and its
/// publication carries, where `[tuning] failed_window` does not say: a
/// hundred; the rest are read from Xmip Storage a page at a time
/// ([`super::SendStep::failed_messages`]).
pub const FAILED_WINDOW: usize = 100;

/// One Send Port's figures.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PortFigures {
    /// Messages sent since the node started: written Completed.
    pub sent: u64,
    /// Messages whose every Send Location failed its tries since the node
    /// started: written Failed.
    pub failed: u64,
    /// Messages waiting now for a retry's due time, as the last read of its
    /// queue found them in the Ledger, whichever node they wait for.
    pub waiting: u64,
    /// The last that failed here since the node started: its Journey and
    /// why, in words. History: it may since have been resumed or dismissed.
    pub last_failure: Option<(String, String)>,
    /// How many Messages that failed wait in its queue for an operator now,
    /// as Xmip Storage counts them — those that failed before a restart, or
    /// on another node, among them.
    pub failing: u64,
    /// Whether one of them blocks its sequence now: a Sequential Send Port
    /// whose `on_failure` is `block`.
    pub blocked: bool,
    /// The oldest of them, at most `[tuning] failed_window`.
    pub oldest_failing: Vec<FailedMessage>,
    /// Claims of its Messages this node holds whose renewal Xmip Storage
    /// has not answered, now: the Port is Done while any is.
    pub unconfirmed: u64,
    /// When the oldest of those renewals was asked, in nanoseconds since
    /// the Unix epoch: since when Xmip Storage has not answered.
    pub unanswered_since: Option<i128>,
    /// Messages whose claim this node found another's, or presumed lapsed,
    /// since it started, and let go of without sending them further.
    pub lost: u64,
    /// Since when, in nanoseconds since the Unix epoch, Xmip Storage has
    /// not answered a read of its queue, and its last answer, in words: the
    /// Port is Done while it has not, since what waits in its queue cannot
    /// be found. Gone at the first read answered.
    pub unread: Option<(i128, String)>,
    /// The median of each step of its latest sends on this node, handed in
    /// memory and taken from its queue apart, in words (`super::Steps`);
    /// empty before one was sent.
    pub steps: String,
    /// The median from a document's drop to its arrival over its latest
    /// sends on this node, in microseconds (`super::steps::Kept`); none
    /// before one was sent (ADR-0072, amendment 2026-12-09).
    pub latency_us: Option<u64>,
}

/// A Message that failed, waiting in its Send Port's queue for an
/// operator's Resume or Dismiss.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailedMessage {
    pub journey: JourneyId,
    /// Its place in its Send Port's queue: oldest lowest.
    pub place: u64,
    /// Why it failed, as its last entry says.
    pub reason: String,
}

/// The Port's state in one line, as its snapshot says it, written once
/// into whatever it is written to.
impl fmt::Display for PortFigures {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "sent {}, failed {}, waiting {}, failed in its queue {}",
            self.sent, self.failed, self.waiting, self.failing
        )?;
        if self.blocked {
            f.write_str(", its sequence blocked behind them")?;
        }
        if self.unconfirmed > 0 {
            write!(
                f,
                ", Xmip Storage has not answered the renewal of its claims {}",
                self.unconfirmed
            )?;
            if let Some(since) = self.unanswered_since {
                write!(f, " since {}", codec::civil::rfc3339_nanos(since))?;
            }
        }
        if let Some((since, why)) = &self.unread {
            write!(
                f,
                ", Xmip Storage has not answered a read of its queue since {} ({why})",
                codec::civil::rfc3339_nanos(*since)
            )?;
        }
        if self.lost > 0 {
            write!(f, ", claims lost to another holder {}", self.lost)?;
        }
        if let Some((journey, why)) = &self.last_failure {
            write!(f, "; the Message of the Journey {journey} failed: {why}")?;
        }
        if !self.steps.is_empty() {
            write!(f, "; {}", self.steps)?;
        }
        Ok(())
    }
}

impl PortFigures {
    /// The Port's state in one line, as its snapshot says it.
    #[must_use]
    pub fn evidence(&self) -> String {
        self.to_string()
    }

    /// The last Message that failed here since the node started, as every
    /// publication of it says it: history, apart from what fails now.
    #[must_use]
    pub fn last(&self) -> Option<LastFailure> {
        self.last_failure
            .as_ref()
            .map(|(journey, reason)| LastFailure {
                journey: journey.clone(),
                reason: reason.clone(),
            })
    }

    /// The Messages that failed at the Send Port `port` of the node at
    /// `node`, as its snapshot publishes them: how many wait in its queue
    /// now — zero where none, so a surface says *none now* from the record
    /// rather than from its absence — whether they block its sequence, the
    /// oldest with why, and apart from them the last that failed there since
    /// the node started, as history. Until 2026-10-06 only a Port with some
    /// waiting was published.
    #[must_use]
    pub fn published(&self, node: &str, port: &str) -> FailedMessages {
        FailedMessages {
            node: node.to_string(),
            send_port: port.to_string(),
            count: self.failing,
            blocked: self.blocked,
            messages: self
                .oldest_failing
                .iter()
                .map(FailedMessage::published)
                .collect(),
            last_failure: self.last(),
        }
    }
}

/// The Message as its queue's index of failed Messages keeps it.
impl From<Failed> for FailedMessage {
    fn from(failed: Failed) -> Self {
        Self {
            journey: failed.journey,
            place: failed.place,
            reason: failed.reason,
        }
    }
}

/// The Message as a publication, and every list of failed Messages, says
/// it.
impl From<FailedMessage> for observe::FailedMessage {
    fn from(failed: FailedMessage) -> Self {
        Self {
            journey: failed.journey.to_string(),
            sequence: failed.place,
            reason: failed.reason,
        }
    }
}

impl FailedMessage {
    /// The Message as a publication, and every list of failed Messages,
    /// says it, where it is kept on.
    #[must_use]
    pub fn published(&self) -> observe::FailedMessage {
        self.clone().into()
    }
}

impl SendStep {
    /// The figures of every Send Port this node sends or has sent through.
    #[must_use]
    #[expect(
        clippy::iter_over_hash_type,
        reason = "what is read by queue and by Journey is summed and its minimum taken, the same \
                  in any order"
    )]
    pub fn figures(&self) -> BTreeMap<String, PortFigures> {
        let state = self.lock();
        let mut figures = state.figures.clone();
        for port in state.ports.keys() {
            at(&mut figures, port, |_| {});
        }
        for due in state.due.values() {
            at(&mut figures, &due.port, |figures| {
                figures.waiting += due.waiting;
            });
        }
        let (now, wall) = (
            self.clock.monotonic_nanos(),
            self.clock.unix_timestamp_nanos(),
        );
        for owned in state.owned.values() {
            if let Some(asked) = owned.standing.unanswered_since() {
                let since = wall - now.saturating_sub(asked).max(0);
                at(&mut figures, &owned.port, |figures| {
                    figures.unconfirmed += 1;
                    figures.unanswered_since =
                        Some(figures.unanswered_since.map_or(since, |was| was.min(since)));
                });
            }
        }
        for (port, window) in &state.failing {
            let blocked = window.count > 0 && state.ports.get(port) == Some(&true);
            at(&mut figures, port, |figures| {
                figures.failing = window.count;
                figures.oldest_failing.clone_from(&window.oldest);
                figures.blocked = blocked;
            });
        }
        for (port, timed) in &state.timed {
            at(&mut figures, port, |figures| {
                figures.steps = timed.words();
                figures.latency_us = timed.latency_us();
            });
        }
        drop(state);
        figures
    }

    /// `port`'s window on its queue's index of failed Messages, `queue`,
    /// read again from Xmip Storage where the index moved since the last
    /// read — one read of its places where it did not — or, with `afresh`,
    /// whatever it last read. Where Xmip Storage does not answer, the last
    /// read stands: the read of the queue itself says it is unanswered.
    pub(crate) fn read_failed(&self, (port, queue): (&str, u128), afresh: bool) {
        let Ok(places) = self.storage.read_failed(queue, 0, 0) else {
            return;
        };
        let at = (places.next, places.count);
        let unchanged = |state: &super::State| {
            state
                .failing
                .get(port)
                .is_some_and(|w| w.read_at == Some(at))
        };
        if !afresh && unchanged(&self.lock()) {
            return;
        }
        let most = u32::try_from(self.window).unwrap_or(u32::MAX);
        let Ok(read) = self.storage.read_failed(queue, 0, most) else {
            return;
        };
        let window = Window {
            count: read.count,
            read_at: Some((read.next, read.count)),
            oldest: read.failed.into_iter().map(FailedMessage::from).collect(),
        };
        self.keep_failing(port, window);
    }

    /// `window`, a read of `port`'s index of failed Messages, kept — unless
    /// what it keeps was read after it. Reads made side by side, a hand-on's
    /// each, land in any order, and one landing late kept a count already
    /// passed (found 2026-11-15: 39 of 40 failed shown after the fortieth).
    fn keep_failing(&self, port: &str, window: Window) {
        let mut state = self.lock();
        let failing = &mut state.failing;
        match failing.get_mut(port) {
            Some(kept) if kept.after(&window) => {}
            Some(kept) => *kept = window,
            None => {
                failing.insert(port.to_owned(), window);
            }
        }
        drop(state);
    }

    /// A read of `queue` reached its end: nothing in it waits for a place
    /// any more; and, where it read the queue from its start and found only
    /// `present`, by Journey and place, every place passed over that is gone
    /// from it forgotten.
    pub(crate) fn read_to_end(&self, queue: u128, present: Option<&Present>) {
        let mut state = self.lock();
        state.waiting.remove(&queue);
        if let Some(present) = present
            && let Some(passed) = state.passed.get_mut(&queue)
        {
            passed.retain(|place| present.contains(place));
        }
    }

    /// `port`'s queue read, or, with why in words, not answered: kept as
    /// since when Xmip Storage has not answered, and audited the first time.
    pub(crate) fn queue_read(&self, port: &str, unanswered: Option<String>) {
        let mut state = self.lock();
        let said = at(&mut state.figures, port, |figures| {
            let began = figures.unread.is_none();
            let since = figures.unread.as_ref().map(|(since, _)| *since);
            figures.unread = unanswered.map(|why| {
                let since = since.unwrap_or_else(|| self.clock.unix_timestamp_nanos());
                (since, why)
            });
            // Said the first time it is not answered.
            figures
                .unread
                .as_ref()
                .filter(|_| began)
                .map(|(_, why)| why.clone())
        });
        drop(state);
        if let Some(why) = said {
            self.failed(&format!(
                "Xmip Storage did not answer a read of the queue of {port}, so what waits \
                 in it is not found: {why}"
            ));
        }
    }
}

/// What `kept` holds for the Send Port `port` changed by `change`, and what
/// that says: made first where the Port has nothing yet, so its name is
/// copied only then, never at every count.
pub(super) fn at<V: Default, R>(
    kept: &mut BTreeMap<String, V>,
    port: &str,
    change: impl FnOnce(&mut V) -> R,
) -> R {
    if let Some(held) = kept.get_mut(port) {
        return change(held);
    }
    let mut made = V::default();
    let said = change(&mut made);
    kept.insert(port.to_owned(), made);
    said
}

/// Messages by their Journey and their place in a queue.
pub(super) type Present = HashSet<(JourneyId, u64)>;

/// What the node keeps of one Send Port's queue's index of failed Messages:
/// how many wait and the oldest, at most its window, as Xmip Storage last
/// answered — however many failed, never more.
#[derive(Debug, Default)]
pub(super) struct Window {
    count: u64,
    /// The index's next place and count as that answer had them: while they
    /// stand, nothing failed there or left it since.
    read_at: Option<(u64, u64)>,
    oldest: Vec<FailedMessage>,
}

impl Window {
    /// Whether this was read after `other`: the index's next place, and
    /// how many ever left it — its next place less its count — only grow,
    /// so a later read has both at least as far, and one of them further.
    fn after(&self, other: &Self) -> bool {
        let (Some(this), Some(that)) = (self.read_at, other.read_at) else {
            return false;
        };
        let left = |(next, count): (u64, u64)| next.saturating_sub(count);
        this != that && this.0 >= that.0 && left(this) >= left(that)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(next: u64, count: u64) -> Window {
        Window {
            count,
            read_at: Some((next, count)),
            oldest: Vec::new(),
        }
    }

    #[test]
    fn a_read_of_the_failed_landing_after_a_later_one_keeps_the_later() {
        let step = super::super::fixture::step();
        let failing = |step: &SendStep| step.figures().get("Out").map(|f| f.failing);
        step.keep_failing("Out", read(40, 40));
        step.keep_failing("Out", read(39, 39));
        assert_eq!(failing(&step), Some(40), "the read of 39 was made before");
        step.keep_failing("Out", read(41, 38));
        assert_eq!(
            failing(&step),
            Some(38),
            "a later read: three left it since"
        );
        step.keep_failing("Out", read(41, 38));
        assert_eq!(failing(&step), Some(38), "the same read again");
    }
}
