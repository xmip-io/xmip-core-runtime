//! What `<node>/reached` says of a member of the cluster: reached at where
//! it is, did not answer and why, or stopped in order and when — the one
//! rule, which the gatherer states for every member of the view it
//! assembles and which a caller merging what was heard into a view of its
//! own states through it (`Gathered::merged`). A cluster's drawing reads it
//! for each relation's mood (`observe::topology::relate`). Until
//! 2026-11-13 the System Tests' roll held it (ADR-0028 and ADR-0052,
//! amendments 2026-11-13).
//!
//! A member that did not answer is Done, as ADR-0041 has it: no answer is
//! a fault to find, not a load to carry, and more capacity would hide it.
//! Until 2026-12-03 it was said Exhausted (ADR-0041, amendment
//! 2026-12-03; ADR-0076).

use codec::civil::CivilTime;
use observe::{Health, HealthRecord};

use super::gathered::{Heard, Said};

/// The leaf beneath a member's scope its reach is said at.
const REACHED: &str = "reached";

/// What `<root>/node/<member>/reached` says of `heard` at `now`: Fine at
/// where it is reached where it published; Done, the same place and why,
/// where it did not answer; Paused, a deliberate stop, where it stopped in
/// order, and when, as RFC 3339. Each carries the severity a node's own
/// record of its mood carries.
#[must_use]
pub fn reached(root: &str, heard: &Heard, now: i64) -> HealthRecord {
    let (health, evidence) = match &heard.said {
        Said::Published { .. } => (Health::Fine, heard.at.clone()),
        Said::Nothing(why) => (Health::Done, format!("{}, did not answer: {why}", heard.at)),
        Said::Stopped(at) => {
            let when = CivilTime::from_unix_nanos(i128::from(*at)).rfc3339();
            let evidence = format!("{}, stopped in order at {when}", heard.at);
            (Health::Paused, evidence)
        }
    };
    HealthRecord {
        scope: [root, "/node/", heard.node.as_str(), "/", REACHED].concat(),
        health,
        severity: health.severity(),
        evidence,
        observed_unix_nanos: now,
    }
}
