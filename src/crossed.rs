//! What this node attempted across the firewall: each crossing's attempts,
//! how many were refused, and when the first and the last were (ADR-0072,
//! amendment 2026-12-08; the owner, 2026-12-08: *Open and closed, what are
//! Xmip banging*).
//!
//! **Counted where the attempt is made.** A send is counted as its
//! transport is tried (`crate::departure`), refused where a refusal was met
//! on its way (`transport::refusal`): a connection refused, a host
//! unreachable, a permission the operating system denies, which is how a
//! machine's firewall meets an outbound connect and how a run as local
//! processes meets one on a folder. A Stream is counted as it arrives at a
//! Receive Location (`crate::arrival`): what reached the node was let
//! through; an attempt the firewall refused before it reached the node is
//! the firewall's to log, never the node's (open problem, Part 2b). Each
//! crossing is told by its direction, its address's scheme and host — the
//! protocol and the peer — and the path its Location's name folds to, the
//! one the firewall's opening names (`configure::placed::far_ends::folded`).
//!
//! **Carried, never synced for itself.** The counts are kept here and
//! written to Xmip Storage's `crossing` table with a commit the node makes
//! anyway — a Publication, a send's hand-on — at most once a [`CARRIED`],
//! the changed ones alone, unsynced and durable with that commit
//! (`persist::storage::XmipStorage::write_crossings`); an attempt costs a
//! count in memory and no write of its own (the millisecond rule). The
//! node's counts from before it started are read once, at its first carry,
//! and added to its own. A node publishes them all with its snapshot
//! (`observe::Crossing`), so a surface reads them as it reads the rest.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use persist::storage::{CrossingRecord, XmipStorage};
use xcore::lock::Locked;
use xfirewall::Direction;

/// How often at most a node's counts ride a commit it makes: once a
/// second, in nanoseconds.
pub const CARRIED: u64 = 1_000_000_000;

/// One crossing as it is told apart: its direction's word, its protocol,
/// its place and its peer.
type Key = (&'static str, String, String, String);

/// What was counted of one crossing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Counts {
    attempts: u64,
    refused: u64,
    first: u64,
    last: u64,
}

impl Counts {
    /// `other` added: the attempts and refusals summed, the first the
    /// earlier and the last the later.
    fn add(&mut self, other: Self) {
        self.attempts += other.attempts;
        self.refused += other.refused;
        self.first = match (self.first, other.first) {
            (0, first) | (first, 0) => first,
            (one, two) => one.min(two),
        };
        self.last = self.last.max(other.last);
    }
}

/// What the node holds of its crossings.
#[derive(Debug, Default)]
struct Held {
    counts: BTreeMap<Key, Counts>,
    /// Counted since they were last carried.
    changed: BTreeSet<Key>,
    /// Whether its counts from before it started were read.
    seeded: bool,
    /// When they were last carried, on the node's monotonic clock.
    carried_at: Option<i128>,
}

/// One attempt: which way, the address it crossed to or arrived from, the
/// name of the Location it crossed for, and whether it was refused.
#[derive(Clone, Copy, Debug)]
pub struct Attempt<'a> {
    pub direction: Direction,
    pub address: &'a str,
    pub location: &'a str,
    pub refused: bool,
}

/// One node's crossings.
#[derive(Debug)]
pub struct Crossed {
    /// The node: `xmip:///<cluster>/node/<name>`.
    node: String,
    held: Mutex<Held>,
}

impl Crossed {
    /// The crossings of the node `node`, none counted yet.
    #[must_use]
    pub fn new(node: &str) -> Self {
        Self {
            node: node.to_string(),
            held: Mutex::default(),
        }
    }

    /// `attempt` counted, made at `at_unix_nanos`, the node's clock.
    pub fn attempted(&self, attempt: &Attempt<'_>, at_unix_nanos: i128) {
        let protocol = net::scheme_of(attempt.address);
        let peer = if protocol == net::PATH_SCHEME {
            String::new()
        } else {
            host(attempt.address)
        };
        let key = (
            attempt.direction.word(),
            protocol,
            configure::placed::far_ends::folded(attempt.location),
            peer,
        );
        let at = u64::try_from(at_unix_nanos).unwrap_or_default();
        let counted = Counts {
            attempts: 1,
            refused: u64::from(attempt.refused),
            first: at,
            last: at,
        };
        let mut held = self.held.locked();
        // One it has counted before is found by its key, and copies none of it.
        match held.counts.get_mut(&key) {
            Some(counts) => counts.add(counted),
            None => held.counts.entry(key.clone()).or_default().add(counted),
        }
        held.changed.insert(key);
    }

    /// The counts changed since they were last carried, written to
    /// `storage` unsynced, to be durable with the commit the caller makes
    /// next — unless they were carried less than a [`CARRIED`] before
    /// `now`, the node's monotonic clock. The node's counts from before it
    /// started are read first, once. A write not taken leaves them changed,
    /// for the next carry.
    pub fn carried(&self, storage: &dyn XmipStorage, now: i128) {
        let seeded = self.held.locked().seeded;
        if !seeded {
            let earlier = storage.read_crossings().ok();
            let mut held = self.held.locked();
            if !held.seeded {
                held.seeded = earlier.is_some();
                let name = name_of(&self.node);
                for record in earlier.iter().flatten().filter(|one| one.node == name) {
                    if let Some(key) = key_of(record) {
                        held.counts
                            .entry(key.clone())
                            .or_default()
                            .add(counts_of(record));
                        held.changed.insert(key);
                    }
                }
            }
        }
        let records: Vec<CrossingRecord> = {
            let mut held = self.held.locked();
            let due = held
                .carried_at
                .is_none_or(|at| now.saturating_sub(at) >= i128::from(CARRIED));
            // Never before its earlier counts are read: what it wrote would
            // replace them.
            if !held.seeded || held.changed.is_empty() || !due {
                return;
            }
            held.carried_at = Some(now);
            let changed = std::mem::take(&mut held.changed);
            let carried = changed
                .iter()
                .filter_map(|key| held.counts.get(key).map(|counts| (key, *counts)))
                .map(|(key, counts)| self.record(key, counts))
                .collect();
            drop(held);
            carried
        };
        if storage.write_crossings(&records).is_err() {
            let mut held = self.held.locked();
            for record in &records {
                if let Some(key) = key_of(record) {
                    held.changed.insert(key);
                }
            }
        }
    }

    /// Every crossing counted, as the node publishes it.
    #[must_use]
    pub fn published(&self) -> Vec<observe::Crossing> {
        let held = self.held.locked();
        held.counts
            .iter()
            .map(
                |((direction, protocol, place, peer), counts)| observe::Crossing {
                    node: self.node.clone(),
                    direction: (*direction).to_string(),
                    protocol: protocol.clone(),
                    place: place.clone(),
                    peer: peer.clone(),
                    attempts: counts.attempts,
                    refused: counts.refused,
                    first_unix_nanos: counts.first,
                    last_unix_nanos: counts.last,
                },
            )
            .collect()
    }

    fn record(&self, (direction, protocol, place, peer): &Key, counts: Counts) -> CrossingRecord {
        CrossingRecord {
            node: name_of(&self.node).to_string(),
            direction: (*direction).to_string(),
            protocol: protocol.clone(),
            place: place.clone(),
            peer: peer.clone(),
            attempts: counts.attempts,
            refused: counts.refused,
            first_unix_nanos: counts.first,
            last_unix_nanos: counts.last,
        }
    }
}

/// A node's name in the cluster's file, from its scope (`node::Scope`).
fn name_of(node: &str) -> &str {
    node::Scope::new(node).node().unwrap_or(node)
}

/// The host an address names, or none.
fn host(address: &str) -> String {
    net::Target::parse(address)
        .ok()
        .and_then(|target| target.host_and_port().ok())
        .map_or_default(|(host, _)| host.to_string())
}

/// A record's key, where its direction is one of the two.
fn key_of(record: &CrossingRecord) -> Option<Key> {
    let direction = [Direction::Inbound, Direction::Outbound]
        .into_iter()
        .find(|one| one.word() == record.direction)?;
    Some((
        direction.word(),
        record.protocol.clone(),
        record.place.clone(),
        record.peer.clone(),
    ))
}

const fn counts_of(record: &CrossingRecord) -> Counts {
    Counts {
        attempts: record.attempts,
        refused: record.refused,
        first: record.first_unix_nanos,
        last: record.last_unix_nanos,
    }
}

#[cfg(test)]
mod tests;
