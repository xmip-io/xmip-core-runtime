//! What a node publishes of each stage: a record for each Location it
//! started, or knows and did not start, and for each Send Port it sends,
//! with its health and its evidence.

use std::collections::BTreeMap;

use node::Stage;
use node::artifact::{self, ArtifactKind};
use observe::Health;

use crate::budget::Lane;
use crate::send_step::PortFigures;

/// The record of each Location the node started, at its scope by kind and
/// name beneath its Port, `<node>/ReceivePort/<Port>/ReceiveLocation/<Location>`
/// (`ExecutionTree::scoped`; ADR-0027, amendment 2026-12-09) — Fine while
/// it serves, Done with why once it stopped, as `failures` says — and of
/// each Send Port it sends, at `<node>/SendPort/<Port>`, with what `figures`
/// counted there. A Send Port is its own artifact, its Send Locations
/// beneath it, so its figures are published at its own scope however many
/// Locations it has, one sharing its name among them. Until 2026-10-05 the
/// figures were looked up by each Send Location's name, so a Port of
/// several Locations had none published; until 2026-12-09 a Port sharing
/// its name with a Send Location added to that Location's record.
///
/// **A Port with overdue failed Messages in its queue is Done** —
/// blocked or failed, the pain an operator's Resume or Dismiss solves — and
/// one whose sequence is blocked behind them the most severe; what failed
/// before and was acted on since is history in its figures and leaves it
/// Fine. Until 2026-10-06 a Port was Fine whatever waited in its queue, so
/// a surface's list of what needs attention left it out. **A Port with a
/// claim whose renewal Xmip Storage has not answered is Done** from the
/// first, its evidence naming Xmip Storage, how many and since when — the
/// owner, 2026-10-06: *Storage is not here is a flat-out error*. Its sends
/// go on only while each claim surely holds, a lease from its last
/// confirmation, and stop once it may not (`crate::send_step`); that window
/// bounds attempts and softens nothing. Until 2026-10-06 it was Stressed.
/// **A Port whose queue Xmip Storage does not answer a read of is Done**
/// too, its evidence saying since when and Xmip Storage's answer: what
/// waits in it cannot be found, so nothing says it is empty. Until
/// 2026-10-08 a failed read left such a Port Fine.
pub(super) fn stage_records(
    node: &str,
    locations: &[Started],
    failures: &[(String, String)],
    figures: &BTreeMap<String, PortFigures>,
    cutoff: i128,
) -> Vec<StageRecord> {
    let fine = (Health::Fine, Health::Fine.severity());
    let mut records: Vec<StageRecord> = locations
        .iter()
        .map(|(_, scoped, location, lane)| {
            // A Location beneath its Port (`ExecutionTree::scoped`).
            let scope = format!("{node}/{scoped}");
            match failures.iter().find(|(name, _)| name == &location.name) {
                Some((_, why)) => (scope, (Health::Done, Health::Done.severity()), why.clone()),
                None => (scope, fine, started(location, *lane)),
            }
        })
        .collect();
    for (port, sent) in figures {
        let scope = artifact::beneath(node, ArtifactKind::SendPort, port);
        let unread = sent.unread.is_some();
        let mood = match (sent.failing, sent.blocked, sent.unconfirmed) {
            (_, _, 0)
                if !unread
                    && sent
                        .oldest_failing
                        .first()
                        .is_some_and(|one| one.since_unix_nanos > cutoff) =>
            {
                fine
            }
            (0, _, 0) if !unread => fine,
            (0, _, _) | (_, false, _) => (Health::Done, Health::Done.severity()),
            (_, true, _) => (Health::Done, BLOCKED_SEVERITY),
        };
        match records.iter_mut().find(|(at, _, _)| *at == scope) {
            Some((_, standing, evidence)) if *standing == fine => {
                *standing = mood;
                evidence.push_str("; ");
                evidence.push_str(&sent.evidence());
            }
            Some(_) => {}
            None => records.push((scope, mood, format!("Send Port; {}", sent.evidence()))),
        }
    }
    records
}

/// The record of each Location the node knows and did not start, at its
/// scope by kind and name beneath its node: Done, as a stopped one is, with
/// no severity, saying [`configure::NOT_STARTED`] (the owner, 2026-10-13).
pub(super) fn not_started_records(node: &str, known: &[String]) -> Vec<StageRecord> {
    let said = configure::NOT_STARTED.to_string();
    let record = |scoped: &String| (format!("{node}/{scoped}"), (Health::Done, 0), said.clone());
    known.iter().map(record).collect()
}

/// `record` with whom to ask of what it is about, among `contacts`, each
/// where it is published beneath `node`: a Send Port's Send Locations with
/// it.
pub(super) fn asking(
    node: &str,
    contacts: &[(String, String)],
    mut record: StageRecord,
) -> StageRecord {
    let (scope, _, evidence) = &mut record;
    let about = |at: &str| {
        scope
            .strip_prefix(node)
            .and_then(|rest| rest.strip_prefix('/')?.strip_prefix(at))
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    };
    if let Some((_, asked)) = contacts.iter().find(|(at, _)| about(at)) {
        evidence.push_str("; ");
        evidence.push_str(asked);
    }
    record
}

/// The severity of a Send Port whose sequence is blocked behind a Message
/// that failed: above every other Done, since nothing more of that order
/// key goes until an operator acts.
pub(super) const BLOCKED_SEVERITY: u8 = 95;

/// One stage record: its scope, its mood with its severity, its evidence.
pub(super) type StageRecord = (String, (Health, u8), String);

/// A Location the node started: its stage, where it is published beneath
/// its node by kind and name (`ExecutionTree::scoped`), its configuration
/// and its lane (`ExecutionTree::lane`).
pub(crate) type Started = (Stage, String, configure::ConfiguredLocation, Lane);

/// The evidence of a Location serving: where it started, and whether it
/// takes large Messages (`allow_large_message`; open problem 256), so every
/// operator view says which endpoints take them.
fn started(location: &configure::ConfiguredLocation, lane: Lane) -> String {
    let large = if lane.large() {
        "; takes large Messages"
    } else {
        ""
    };
    format!("started at {}{large}", location.address)
}
