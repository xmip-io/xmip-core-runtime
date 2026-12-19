//! What a node says of its membership, at `<node>/membership`, and the one
//! rule that flags a save not its peers' (ADR-0031, amendment 2026-11-06,
//! point 3: *the Monitor flags one whose save is not its peers'*). Every
//! surface reads the record from the snapshot, so none keeps words of its
//! own.

use std::collections::BTreeMap;

use codec::civil::CivilTime;
use observe::Health;
use persist::storage::MemberRecord;

use super::Followed;

/// Where beneath its node a node says its membership.
pub const MEMBERSHIP: &str = "membership";

/// The save the running members run, where one is theirs: the one most of
/// them run, alone at the most. None where none runs, or two saves are run
/// by as many members each — no save is then the peers'.
#[must_use]
pub fn peers_save(members: &[MemberRecord]) -> Option<&str> {
    let mut runs: BTreeMap<&str, usize> = BTreeMap::new();
    for member in members.iter().filter(|member| member.runs()) {
        *runs.entry(member.save.as_str()).or_default() += 1;
    }
    let most = runs.values().copied().max()?;
    let mut at_most = runs.iter().filter(|(_, count)| **count == most);
    let (save, _) = at_most.next()?;
    at_most.next().is_none().then_some(*save)
}

impl Followed {
    /// The node's membership as `<node>/membership` says it, handed to
    /// `record`: Working until its row reaches Xmip Storage; Done where a
    /// later start of its node is the member — its own refused as
    /// superseded, or registered before a successor that runs beside it
    /// (ADR-0056, amendment 2026-11-20); Stressed where the save it runs is
    /// not its peers' ([`peers_save`]); Fine otherwise.
    pub fn publish(&self, node: &str, mut record: impl FnMut(String, Health, String)) {
        let scope = format!("{node}/{MEMBERSHIP}");
        let (health, evidence) = self.said();
        record(scope, health, evidence);
    }

    fn said(&self) -> (Health, String) {
        let row = self.row();
        if let Some(refused) = self.refused() {
            return (Health::Done, format!("not a member: {refused}"));
        }
        if !self.written() {
            let why = self.problem().unwrap_or_else(|| "writing it".to_string());
            return (
                Health::Working,
                format!("not a member yet: its row is not in Xmip Storage: {why}"),
            );
        }
        let members = self.rows();
        if let Some(later) = members.iter().find(|member| {
            member.node == row.node && member.process != row.process && member.start >= row.start
        }) {
            return (Health::Done, superseded(&row, later));
        }
        if members
            .iter()
            .any(|member| member.node == row.node && member.start < row.start)
        {
            return (
                Health::Working,
                "membership view predates this start; re-registering".into(),
            );
        }
        let own = members
            .iter()
            .find(|member| member.process == row.process)
            .unwrap_or(&row);
        let said = format!(
            "a member since {}, as process {:032x}, start {}: {}; runs serial {} of save {}",
            CivilTime::from_unix_nanos(i128::from(own.started_unix_nanos)).rfc3339(),
            row.process,
            row.start,
            listening(&row),
            row.serial,
            row.save
        );
        let running: Vec<&MemberRecord> = members.iter().filter(|m| m.runs()).collect();
        let peers = peers_save(&members);
        let others = running.len().saturating_sub(1);
        if others == 0 || peers == Some(row.save.as_str()) {
            let on = running.len();
            return (
                Health::Fine,
                format!("{said}; {on} member(s) run, on this save"),
            );
        }
        let elsewhere: Vec<String> = running
            .iter()
            .filter(|member| member.save != row.save)
            .map(|member| format!("{} on {}", member.node, member.save))
            .collect();
        let elsewhere = elsewhere.join(", ");
        (
            Health::Stressed,
            format!("{said}; this save is not its peers': {elsewhere}"),
        )
    }
}

/// Why the start `row` is not its node's member, in words: `later`, a later
/// start of its node, registered after it and is.
fn superseded(row: &MemberRecord, later: &MemberRecord) -> String {
    let runs = if later.runs() {
        "runs"
    } else {
        "stopped in order"
    };
    format!(
        "not its node's member: start {} of this node, as process {:032x}, registered after \
         this start {}, as process {:032x}, and {runs}",
        later.start, later.process, row.start, row.process
    )
}

/// Where the node answers, in words: its operate listener on the network,
/// its sync listener and its place among the Storage nodes.
fn listening(row: &MemberRecord) -> String {
    let operate = row.operate.as_ref().map_or_else(
        || "no operate listener on the network".to_string(),
        |at| format!("operated at {at}"),
    );
    let sync = row.sync.as_ref().map_or_else(
        || "no sync listener".to_string(),
        |at| format!("synced at {at}"),
    );
    let place = row
        .storage_place
        .map_or_default(|place| format!(", Storage node {} of those listed", place + 1));
    format!("{operate}, {sync}{place}")
}
