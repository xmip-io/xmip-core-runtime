//! The pressure a running node reads on each resource it bounds (ADR-0076
//! clause 1), and the mood said from it sustained (clause 2;
//! `observe::pressure`).
//!
//! **Reading costs the message path nothing.** A pool and a byte budget
//! keep their pressure in a [`Gauge`] of atomics, written under the lock
//! each already takes as its work or its charge changes, and the
//! publisher reads the atomics alone; each pool's gauge is the node's,
//! kept beside its budgets ([`Pools`], `crate::budget::NodeBudget`). Only
//! work that waits for room writes when it began, and it is waiting
//! already. The Send pool's and the Work pool's places are read with their
//! figures, under the lock those are read under, once a publication
//! (`crate::send_step`, `crate::work_step`).
//!
//! **Where each is published**, beneath `<node>/pressure`, each with its
//! four figures (`observe::Pressure::counts`) and its mood:
//!
//! ```text
//! receive-pool/<Location>    a Receive Location's pool: threads
//! send-pool, work-pool       the Send and the Work pool: threads
//! send-admission/<lane>      the Send pool's places in a lane, and the
//!                            oldest Message waiting for one
//! work-admission             the Work pool's turns, and the oldest
//!                            Message waiting for one
//! carries/<lane>             arrivals a lane carries at once
//! received-bytes/<lane>      bytes those carries hold
//! sent-bytes/<lane>          bytes the lane's sends hold
//! ```
//!
//! A lane is `small` or `large`; the large lane's are published where the
//! node runs a Location that takes large Messages. Beside them, at
//! `<node>/storage`, the Ledger's sync time and the room left where Xmip
//! Storage keeps its files ([`room`]); those have no mood of their own.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use observe::{Count, Counted, HealthRecord, Pressure, Snapshot, Sustained, Unit};
use xcore::lock::Locked;

use crate::budget::Lane;

/// The segment beneath a node every resource's pressure is published at.
pub const SEGMENT: &str = "pressure";

/// Fraction of a bounded resource for display. Admission uses the exact integers.
#[expect(
    clippy::cast_precision_loss,
    reason = "a display fraction rounds counts above 2^53; no admission depends on it"
)]
pub(crate) fn share(held: u64, most: u64) -> f64 {
    held.min(most) as f64 / most.max(1) as f64
}

/// One resource's pressure, kept in atomics: what it holds and its most,
/// the work queued for it and since when the oldest of it waits, and since
/// when the one step that asks it for room has waited.
#[derive(Debug, Default)]
pub struct Gauge {
    held: AtomicU64,
    peak: AtomicU64,
    most: AtomicU64,
    queued: AtomicU64,
    /// Unix nanoseconds; zero while nothing is queued.
    queued_since: AtomicI64,
    /// Unix nanoseconds; zero while it does not wait.
    asking_since: AtomicI64,
}

impl Gauge {
    /// A gauge of a resource that holds at most `most`.
    #[must_use]
    pub fn of(most: u64) -> Self {
        let gauge = Self::default();
        gauge.bounds(most);
        gauge
    }

    /// It holds at most `most`: what the resource says as it is made.
    pub fn bounds(&self, most: u64) {
        self.most.store(most, Ordering::Relaxed);
    }

    /// It holds `held` now.
    pub fn holds(&self, held: u64) {
        self.held.store(held, Ordering::Relaxed);
        if held > self.peak.load(Ordering::Relaxed) {
            self.peak.fetch_max(held, Ordering::Relaxed);
        }
    }

    /// Only topology publication consumes peaks. Count continuing work in both intervals.
    pub(crate) fn peak_share(&self) -> f64 {
        let current = self.held.load(Ordering::Relaxed);
        let held = self.peak.swap(current, Ordering::Relaxed).max(current);
        let most = self.most.load(Ordering::Relaxed);
        share(held, most)
    }

    /// `count` wait for room in it, the oldest since `since`: written under
    /// the lock that keeps them.
    pub fn queued(&self, count: usize, since: Option<i64>) {
        self.queued.store(count as u64, Ordering::Relaxed);
        self.queued_since
            .store(since.unwrap_or(0), Ordering::Relaxed);
    }

    /// The one step that asks it for room waits since `since`, or does not.
    pub fn asking(&self, since: Option<i64>) {
        self.asking_since
            .store(since.unwrap_or(0), Ordering::Relaxed);
    }

    /// Its pressure at `now`, unix nanoseconds.
    #[must_use]
    pub fn read(&self, now: i64) -> Pressure {
        let asking = self.asking_since.load(Ordering::Relaxed);
        let queued = self.queued.load(Ordering::Relaxed);
        let since = [self.queued_since.load(Ordering::Relaxed), asking]
            .into_iter()
            .filter(|since| *since != 0)
            .min();
        Pressure {
            held: self.held.load(Ordering::Relaxed),
            most: self.most.load(Ordering::Relaxed),
            waiting: queued + u64::from(asking != 0),
            waited_ms: since.map_or(0, |since| waited_ms(since, now)),
        }
    }
}

/// Since when the Message `held` in a queue waits there for a place, unix
/// nanoseconds: since its retry fell due, where it waited for one, or
/// since Xmip Storage held it. Xmip Storage's clock, read against the
/// node's own at publication; one it cannot say is the newest of all.
#[must_use]
pub fn since(held: &persist::storage::Held) -> i64 {
    held.due_unix_nanos
        .and_then(|due| i64::try_from(due).ok())
        .or_else(|| i64::try_from(held.held_unix_nanos).ok())
        .unwrap_or(i64::MAX)
}

/// How long, in milliseconds, what waits since `since` has waited at `now`.
#[must_use]
pub fn waited_ms(since: i64, now: i64) -> u64 {
    u64::try_from(now.saturating_sub(since) / 1_000_000).unwrap_or(0)
}

/// The work waiting for room in one resource, kept under the lock that
/// already keeps it: when each began, so the oldest is known exactly.
#[derive(Debug, Default)]
pub struct Waiters(Vec<i64>);

impl Waiters {
    /// One more waits, from now: its ticket, which it leaves by.
    pub fn arrive(&mut self, gauge: &Gauge) -> i64 {
        let began = observe::now_unix_nanos();
        self.0.push(began);
        self.tell(gauge);
        began
    }

    /// The one waiting since `ticket` has room now.
    pub fn leave(&mut self, ticket: i64, gauge: &Gauge) {
        if let Some(at) = self.0.iter().position(|began| *began == ticket) {
            self.0.swap_remove(at);
        }
        self.tell(gauge);
    }

    fn tell(&self, gauge: &Gauge) {
        gauge.queued(self.0.len(), self.0.iter().min().copied());
    }
}

/// Each pool's gauge, by the resource it is published as
/// (`receive-pool/<Location>`, `send-pool`, `work-pool`): made as the pool
/// is, and read by the publisher. Locked only as a pool is made and as a
/// publication reads them, never on the message path.
#[derive(Debug, Default)]
pub struct Pools(Mutex<BTreeMap<String, Arc<Gauge>>>);

impl Pools {
    /// The gauge of the pool published as `resource`: the one it had, where
    /// it ran before.
    #[must_use]
    pub fn gauge(&self, resource: &str) -> Arc<Gauge> {
        Arc::clone(self.0.locked().entry(resource.to_string()).or_default())
    }

    /// Every pool's gauge, by its resource, in order.
    #[must_use]
    pub fn each(&self) -> Vec<(String, Arc<Gauge>)> {
        self.0
            .locked()
            .iter()
            .map(|(at, gauge)| (at.clone(), Arc::clone(gauge)))
            .collect()
    }
}

/// The word a lane's resources are published beneath.
#[must_use]
pub const fn lane(lane: Lane) -> &'static str {
    match lane {
        Lane::Small => "small",
        Lane::Large => "large",
    }
}

/// `pressure` of the resource at `<node>/pressure/<resource>`, held in
/// `unit` and read at `now`, recorded in `snapshot`: its four figures, and
/// the mood `sustained` says of it across its window.
pub fn record(
    snapshot: &mut Snapshot,
    (node, resource): (&str, &str),
    (unit, pressure): (Unit, Pressure),
    (now, sustained): (i64, &mut Sustained),
) {
    let scope = format!("{node}/{SEGMENT}/{resource}");
    for (counted, value) in pressure.counts(unit) {
        snapshot.record_count(gauged(&scope, counted, value, now));
    }
    let mood = sustained.read(&scope, unit, now, pressure);
    snapshot.record_health(HealthRecord {
        scope,
        health: mood.health,
        severity: mood.severity,
        evidence: mood.evidence,
        observed_unix_nanos: now,
    });
}

/// A level `counted` reads `value` at `scope`, observed at `now`.
#[must_use]
pub fn gauged(scope: &str, counted: Counted, value: u64, now: i64) -> Count {
    Count {
        scope: scope.to_string(),
        counted,
        value,
        window_start_unix_nanos: now,
        window_end_unix_nanos: now,
        observed_unix_nanos: now,
    }
}

/// The bytes the node's process may still write where `directory` is
/// kept, as its operating system says, within any quota on it; `None`
/// where it cannot say, never a guess (ADR-0076: what is not read is
/// absent).
#[must_use]
pub fn room(directory: &Path) -> Option<u64> {
    cfg_select! {
        windows => { crate::ffi::room::room(directory) }
        unix => { unix_room(directory) }
        _ => {
            let _ = directory;
            None
        }
    }
}

/// [`room`] on Unix: the blocks free to an unprivileged process, in the
/// filesystem's fragment size (`statvfs`).
#[cfg(unix)]
fn unix_room(directory: &Path) -> Option<u64> {
    let read = nix::sys::statvfs::statvfs(directory).ok()?;
    widened(read.blocks_available()).checked_mul(widened(read.fragment_size()))
}

/// A figure `statvfs` gives as 64 bits: its types are unsigned, of 64 bits
/// on Linux and of 32 on some other Unix targets, and each widens whole.
#[cfg(unix)]
fn widened(figure: impl Into<u64>) -> u64 {
    figure.into()
}

/// The bytes the files beneath `directory` take, every folder beneath it
/// walked once: what the node's own Xmip Storage keeps where `directory`
/// is where it keeps its files (ADR-0072, amendment 2026-12-09). A file a
/// compaction removes while it is walked is not counted; `None` where
/// `directory` cannot be read.
#[must_use]
pub fn stored(directory: &Path) -> Option<u64> {
    let mut total = 0_u64;
    let mut folders = vec![directory.to_path_buf()];
    let mut first = true;
    while let Some(folder) = folders.pop() {
        let entries = match std::fs::read_dir(&folder) {
            Ok(entries) => entries,
            Err(_) if !first => continue,
            Err(_) => return None,
        };
        first = false;
        for entry in entries.flatten() {
            match entry.file_type() {
                Ok(kind) if kind.is_dir() => folders.push(entry.path()),
                Ok(kind) if kind.is_file() => {
                    let length = entry.metadata().map_or(0, |meta| meta.len());
                    total = total.saturating_add(length);
                }
                _ => {}
            }
        }
    }
    Some(total)
}

/// How fast what was `was` bytes at `since` grew to `is` bytes at `now`,
/// each moment in nanoseconds since the epoch, in bytes an hour: zero
/// where it did not grow, `None` where no time has passed between them.
#[must_use]
pub fn growth((since, was): (i64, u64), (now, is): (i64, u64)) -> Option<u64> {
    let elapsed = u128::try_from(now.checked_sub(since)?)
        .ok()
        .filter(|elapsed| *elapsed > 0)?;
    let grew = u128::from(is.saturating_sub(was));
    Some(u64::try_from(grew * 3_600_000_000_000 / elapsed).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topology_keeps_bursts_without_changing_live_pressure() {
        let gauge = Gauge::of(8);
        gauge.holds(6);
        gauge.holds(2);
        assert_eq!(gauge.read(0).held, 2);
        assert_eq!(gauge.peak_share(), 0.75);
        assert_eq!(gauge.peak_share(), 0.25);
        gauge.holds(0);
        assert_eq!(gauge.peak_share(), 0.25);
        assert_eq!(gauge.peak_share(), 0.0);
        gauge.holds(12);
        assert_eq!(gauge.peak_share(), 1.0);
        assert_eq!(Gauge::default().peak_share(), 0.0);
    }

    #[test]
    fn what_storage_keeps_is_every_file_beneath_it_and_its_growth_an_hour() {
        let folder = file::temporary::Folder::new("runtime-pressure-stored");
        let beneath = folder.join("beneath");
        std::fs::create_dir_all(&beneath).expect("made");
        std::fs::write(folder.join("a"), [0_u8; 300]).expect("written");
        std::fs::write(beneath.join("b"), [0_u8; 200]).expect("written");
        assert_eq!(stored(&folder), Some(500));
        assert_eq!(stored(&folder.join("none")), None, "unreadable");
        let hour = 3_600_000_000_000;
        assert_eq!(growth((0, 1_000), (hour / 2, 1_500)), Some(1_000));
        assert_eq!(growth((0, 1_500), (hour, 1_000)), Some(0), "shrank");
        assert_eq!(growth((5, 1_000), (5, 2_000)), None, "no time passed");
    }

    #[test]
    fn a_gauge_reads_what_waits_the_longest_of_its_queue_and_its_asker() {
        let gauge = Gauge::of(8);
        gauge.holds(8);
        assert_eq!(gauge.read(5_000_000_000).waiting, 0);
        gauge.queued(3, Some(2_000_000_000));
        gauge.asking(Some(1_000_000_000));
        let read = gauge.read(5_000_000_000);
        assert_eq!(
            (read.held, read.most, read.waiting, read.waited_ms),
            (8, 8, 4, 4000)
        );
        gauge.asking(None);
        assert_eq!(gauge.read(5_000_000_000).waited_ms, 3000);
        gauge.queued(0, None);
        assert_eq!(gauge.read(5_000_000_000).waited_ms, 0);
    }

    #[test]
    fn waiters_leave_in_any_order_and_the_oldest_is_always_known() {
        let gauge = Gauge::of(1);
        let mut waiters = Waiters::default();
        let first = waiters.arrive(&gauge);
        let second = waiters.arrive(&gauge);
        assert_eq!(gauge.read(first).waiting, 2);
        waiters.leave(first, &gauge);
        assert_eq!(gauge.queued_since.load(Ordering::Relaxed), second);
        waiters.leave(second, &gauge);
        assert_eq!(gauge.read(second).waiting, 0);
    }

    #[test]
    fn a_resource_is_recorded_beneath_its_node_as_four_levels_and_a_mood() {
        let node = configure::fixture::test_cluster().node_scope(0);
        let mut snapshot = Snapshot::new();
        let mut sustained = Sustained::new(observe::Limits::default());
        let pressure = Pressure {
            held: 3,
            most: 4,
            waiting: 2,
            waited_ms: 15,
        };
        let at = (node.as_str(), "send-admission/small");
        record(
            &mut snapshot,
            at,
            (Unit::Places, pressure),
            (7, &mut sustained),
        );
        let scope = format!("{node}/{SEGMENT}/send-admission/small");
        let counts: Vec<(Counted, u64)> = snapshot
            .all_counts()
            .map(|count| (count.counted, count.value))
            .collect();
        assert_eq!(
            counts,
            [
                (Counted::Places, 3),
                (Counted::PlacesMost, 4),
                (Counted::Waiting, 2),
                (Counted::Waited, 15)
            ]
        );
        let moods = snapshot.health(&scope);
        assert_eq!(
            moods
                .iter()
                .map(|mood| (mood.scope.as_str(), mood.health, mood.severity))
                .collect::<Vec<_>>(),
            [(scope.as_str(), observe::Health::Working, 75)]
        );
        assert_eq!(gauged(&scope, Counted::Room, 9, 7).window_end_unix_nanos, 7);
    }

    #[test]
    fn the_room_where_the_node_keeps_its_files_is_read_or_absent() {
        let here = std::env::current_dir().expect("a directory");
        if cfg!(any(windows, unix)) {
            assert!(room(&here).is_some_and(|room| room > 0));
        }
        assert_eq!(room(Path::new("/no/such/directory/at/all")), None);
    }
}
