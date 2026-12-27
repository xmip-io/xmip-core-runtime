//! How much a Receive Location takes each second (`receive_locations.limits`;
//! open problem 698): its Messages and its bytes, counted as they pass.
//!
//! **A limit slows and refuses nothing.** The Location asks its transport
//! for no more while the second has no room ([`Flow::room`]), and a Stream
//! under way is read no further ([`Paced`]): its far end is held back by its
//! own connection, and no Message is held whole to be counted. What waits
//! rests on the node's stop, which ends it at once; past the stop no limit
//! holds, so what arrived is carried to its end.
//!
//! **Health says when a limit is what holds a Location back.** A flow is at
//! its limit from the first wait until half a second's worth is left unused,
//! and its health at `<node>/pressure/<resource>` names the setting that
//! raises it.

use std::collections::BTreeMap;
use std::io::{self, Read};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use configure::{ConfiguredLocation, ReceiveLimits};
use observe::health::Health;
use observe::pressure::said;
use observe::pressure::sustained::Mood;
use xcore::clock::between;
use xcore::lock::Locked;
use xcore::rate::Rate;
use xcore::{Clock, SystemClock};

use crate::stopping::Stopping;

/// What a flow counts, and the setting that says how much of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Counts {
    Messages,
    Bytes,
}

/// One limit of one Receive Location, shared by the threads that carry what
/// it takes.
pub struct Flow {
    counts: Counts,
    location: String,
    /// How much of it a second.
    most: u64,
    clock: Arc<dyn Clock>,
    state: Mutex<State>,
}

struct State {
    rate: Rate,
    /// The monotonic reading it reached its limit at, while it is there.
    since: Option<i128>,
}

impl std::fmt::Debug for Flow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Flow")
            .field("counts", &self.counts)
            .field("location", &self.location)
            .field("most", &self.most)
            .finish_non_exhaustive()
    }
}

impl Flow {
    pub(crate) fn new(counts: Counts, location: &str, most: u64, clock: Arc<dyn Clock>) -> Self {
        let rate = Rate::a_second(most, clock.monotonic_nanos());
        Self {
            counts,
            location: location.to_string(),
            most,
            clock,
            state: Mutex::new(State { rate, since: None }),
        }
    }

    /// Count `taken` as passed.
    pub fn take(&self, taken: u64) {
        let now = self.clock.monotonic_nanos();
        self.state.locked().rate.take(taken, now);
    }

    /// Wait until the second has room, or `stopping` is raised; then how
    /// much may be asked for at once, `wanted` at most.
    pub fn room(&self, wanted: usize, stopping: &Stopping) -> usize {
        while let Some(owed) = self.owed()
            && !stopping.rest(owed, None)
        {}
        wanted.min(usize::try_from(self.most).unwrap_or(usize::MAX))
    }

    /// How long until it is within its limit, where it is past it.
    fn owed(&self) -> Option<Duration> {
        let now = self.clock.monotonic_nanos();
        let mut state = self.state.locked();
        let owed = state.rate.owed(now);
        if owed.is_zero() {
            return None;
        }
        state.since.get_or_insert(now);
        drop(state);
        Some(owed)
    }

    /// How long it has been at its limit, where it is.
    fn held_back(&self) -> Option<Duration> {
        let now = self.clock.monotonic_nanos();
        let mut state = self.state.locked();
        if state.rate.available(now) > self.most / 2 {
            state.since = None;
        }
        state.since.map(|since| between(since, now))
    }

    /// The resource its health is published as, beneath the node's
    /// pressure.
    #[must_use]
    pub fn resource(&self) -> String {
        let kind = match self.counts {
            Counts::Messages => "receive-messages",
            Counts::Bytes => "receive-bytes",
        };
        format!("{kind}/{}", self.location)
    }

    /// Its mood: Fine within its limit, Working while it is at it, and
    /// Stressed where it has been there for `window`.
    #[must_use]
    pub fn mood(&self, window: Duration) -> Mood {
        let (what, setting) = match self.counts {
            Counts::Messages => ("Messages", ReceiveLimits::MESSAGES),
            Counts::Bytes => ("bytes", ReceiveLimits::BYTES),
        };
        let Some(held) = self.held_back() else {
            return Mood {
                health: Health::Fine,
                severity: 0,
                evidence: format!("within its limit of {} {what} a second", self.most),
            };
        };
        let health = if held >= window {
            Health::Stressed
        } else {
            Health::Working
        };
        Mood {
            health,
            severity: 100,
            evidence: format!(
                "the Receive Location '{}' has been at its limit of {} {what} a second for {}, \
                 and holds its far end back; its limits.{setting} raises it",
                self.location,
                self.most,
                said(held)
            ),
        }
    }
}

/// A Receive Location's two limits.
#[derive(Clone, Debug)]
pub struct Flows {
    pub messages: Arc<Flow>,
    pub bytes: Arc<Flow>,
}

impl Flows {
    /// Of the limits `configured` says, counted on `clock`.
    #[must_use]
    pub fn of(configured: &ConfiguredLocation, clock: &Arc<dyn Clock>) -> Self {
        let (name, limits) = (&configured.name, &configured.limits);
        let flow = |counts, most| Arc::new(Flow::new(counts, name, most, Arc::clone(clock)));
        Self {
            messages: flow(Counts::Messages, limits.messages_per_second()),
            bytes: flow(Counts::Bytes, limits.bytes_per_second()),
        }
    }
}

/// The limits of every Receive Location the node runs, by its name: made as
/// it starts to receive, and read by the publisher.
#[derive(Debug, Default)]
pub struct Limited(Mutex<BTreeMap<String, Flows>>);

impl Limited {
    /// The limits of the Location `configured`, made anew as it starts.
    #[must_use]
    pub fn start(&self, configured: &ConfiguredLocation) -> Flows {
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let flows = Flows::of(configured, &clock);
        self.0
            .locked()
            .insert(configured.name.clone(), flows.clone());
        flows
    }

    /// Every limit, in its Location's order.
    #[must_use]
    pub fn each(&self) -> Vec<Arc<Flow>> {
        let flows = self.0.locked();
        flows
            .values()
            .flat_map(|of| [Arc::clone(&of.messages), Arc::clone(&of.bytes)])
            .collect()
    }
}

/// What a body is read at the pace of: its Location's limit in bytes, and
/// the stop that ends its waits.
pub(crate) type Pacing = (Arc<Flow>, Stopping);

/// A body read no faster than its Location's limit: each read waits until
/// the second has room, and what it read is counted.
pub(crate) struct Paced<R> {
    body: R,
    bytes: Arc<Flow>,
    stopping: Stopping,
}

impl<R> Paced<R> {
    pub(crate) fn new(body: R, bytes: &Arc<Flow>, stopping: &Stopping) -> Self {
        Self {
            body,
            bytes: Arc::clone(bytes),
            stopping: stopping.clone(),
        }
    }
}

impl<R: Read> Read for Paced<R> {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        let room = self.bytes.room(into.len(), &self.stopping);
        let read = self.body.read(&mut into[..room])?;
        self.bytes.take(read as u64);
        Ok(read)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xcore::clock::Stepped;

    const WINDOW: Duration = Duration::from_mins(1);

    fn flow(counts: Counts, most: u64) -> (Arc<Flow>, Arc<Stepped>) {
        let clock = Arc::new(Stepped::default());
        let told = Arc::clone(&clock) as Arc<dyn Clock>;
        (Arc::new(Flow::new(counts, "in", most, told)), clock)
    }

    #[test]
    fn a_location_at_its_limit_says_so_and_names_the_setting() {
        let (flow, clock) = flow(Counts::Messages, 1_000);
        flow.take(1_000);
        assert_eq!(flow.owed(), None, "a second's worth goes at once");
        assert_eq!(flow.mood(WINDOW).health, Health::Fine);
        flow.take(1);
        assert_eq!(flow.owed(), Some(Duration::from_millis(1)));
        assert_eq!(flow.mood(WINDOW).health, Health::Working);
        // A minute at a thousand a second, never faster and never slower.
        for _ in 0..60 {
            clock.pass(Duration::from_secs(1));
            flow.take(1_000);
            assert_eq!(flow.owed(), Some(Duration::from_millis(1)));
        }
        let mood = flow.mood(WINDOW);
        assert_eq!(mood.health, Health::Stressed);
        for word in ["'in'", "1000 Messages", "limits.messages_per_second"] {
            assert!(mood.evidence.contains(word), "{}", mood.evidence);
        }
        clock.pass(Duration::from_secs(1));
        assert_eq!(flow.mood(WINDOW).health, Health::Fine, "it rested");
        assert_eq!(flow.resource(), "receive-messages/in");
    }

    #[test]
    fn a_body_is_read_in_pieces_and_waits_for_its_second() {
        let (bytes, clock) = flow(Counts::Bytes, 10);
        let stopping = Stopping::default();
        let mut body = Paced::new(io::repeat(7).take(25), &bytes, &stopping);
        let mut into = [0; 64];
        assert_eq!(body.read(&mut into).expect("read"), 10, "a second's worth");
        assert_eq!(body.read(&mut into).expect("read"), 10, "then in debt");
        assert_eq!(bytes.owed(), Some(Duration::from_secs(1)));
        clock.pass(Duration::from_secs(1));
        assert_eq!(body.read(&mut into).expect("read"), 5);
        assert_eq!(bytes.owed(), Some(Duration::from_millis(500)));
    }

    #[test]
    fn a_stop_ends_the_wait_and_what_arrived_is_read_to_its_end() {
        let (bytes, _) = flow(Counts::Bytes, 1);
        bytes.take(1_000_000);
        let stopping = Stopping::default();
        std::thread::scope(|scope| {
            let read = scope.spawn(|| {
                let mut read = Vec::new();
                let mut body = Paced::new(&b"order"[..], &bytes, &stopping);
                body.read_to_end(&mut read).map(|_| read)
            });
            stopping.raise();
            assert_eq!(read.join().expect("ends").expect("read"), b"order");
        });
    }
}
