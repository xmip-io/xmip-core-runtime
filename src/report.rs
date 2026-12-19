//! `xmip_operate.h` section 25 for a node's build: every Report listed,
//! a Quest probing a node's configuration (ADR-0072, amendment
//! 2026-11-10), and a Report of data that already exists read from it
//! (amendment 2026-12-09).
//!
//! The list's seam, each entry's kind and every answer are
//! `xmip-core-report`'s (`report::catalog`, `report::answer`). The runtime
//! lists exactly the Reports carried into it, alphabetically by name
//! ([`carry`], through the seam `report::Report`), and names none itself:
//! each Report built is a module of its own beneath the capability, a
//! technology a platform service does not depend on, so Xmip's own are
//! composed above them and carried in by xmip-core-operate before it acts
//! (`operate::reports`; amendment 2026-12-09). The runtime hands in the
//! two things the capability cannot know (ADR-0068). When each Quest last
//! probed is read back from the audit its probe was recorded in, through
//! the audit capability's one reader and query ([`AuditProbes`]); no second
//! store keeps it. What a Report reads and a Quest probes is composed in
//! `composed`: a node's configuration read from a path — a node's own, or
//! a cluster's `cluster.xmip` sliced for one node — each Location's wire
//! as its technology declares it, which no transport does yet (ADR-0072
//! Open 1), each data domain kept where `storage::keeping` decides, the
//! certificates it presents, what it publishes now, and the cluster's file
//! it was sliced from with the mechanisms this program links, which a
//! Report reading the file whole is handed (amendment 2026-12-09); and, of
//! a cluster's file, every crossing the node makes behind the firewall the
//! file names, what the publication handed in says the nodes attempted,
//! and the proxy settings beside it. A module adds a Report or a Quest with
//! [`carry`], and a regulation with [`regulate`]. The export is
//! xmip-core-operate's `ffi/report.rs`, which hands in the audit a probe is
//! recorded in ([`Audited`]): the sink is the program's, never the
//! runtime's (ADR-0062, amendment 2026-11-16).

mod composed;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::RwLock;
use std::time::Duration;

use configure::DocumentKind;
use report::{Kind, LastProbes, Regulation, Report, Reports, answer};
use serde::Deserialize;
use xaudit::audit_query::AuditQuery;
use xaudit::audit_store;
use xaudit::program_audit::ProgramAudit;
use xcore::lock::ReadWriteLocked;
use xcore::{ExecutionPhase, Severity};

use composed::{Composed, base_of, configuration};

/// The action a probe is audited under, and its last one read back by.
pub const PROBED: &str = "quest.probe";

/// The action a Report section 25 reads, quick, is audited under
/// (ADR-0072, amendment 2026-12-09): nothing is read back from it, as a
/// quick Report has no time to expect.
pub const READ: &str = "report.read";

/// The audit of `program` whose records go to the directory stated, or
/// where the audit capability's rule says with none stated: made by the
/// program that runs, with the sink it links.
pub type Audited<'a> = &'a dyn Fn(&str, Option<&Path>) -> ProgramAudit;

/// Every Report carried, in the order carried: none until the first is.
static CARRIED: RwLock<Option<Reports>> = RwLock::new(None);

/// Why an act was not answered.
#[derive(Debug, PartialEq, Eq)]
pub enum Unanswered {
    /// Refused, in one sentence opening REFUSED: `XMIP_E_INVALID`.
    Refused(String),
    /// A file could not be read, or the probe's record was kept nowhere,
    /// in one sentence opening FAILED: `XMIP_E_IO`.
    Failed(String),
}

/// Carry `report`: from now on it is listed alphabetically by name
/// and opened as the others are. Xmip's own are carried first, by whatever
/// composes them above the Reports (`operate::reports::carried`).
///
/// # Errors
/// Where a Report of its name is listed already, saying so.
pub fn carry(report: Box<dyn Report>) -> Result<(), String> {
    CARRIED
        .write_locked()
        .get_or_insert_with(Reports::default)
        .hold(report)
}

/// Carry `regulation`, a module's: from now on the Regulation Report
/// carried takes it after every regulation it takes, on every surface
/// (ADR-0072, amendment 2026-12-09).
///
/// # Errors
/// Where no Regulation Report is carried, or it takes a regulation of its
/// name already, saying so.
pub fn regulate(regulation: Box<dyn Regulation>) -> Result<(), String> {
    CARRIED
        .write_locked()
        .get_or_insert_with(Reports::default)
        .regulate(regulation)
}

/// `read` over every Report this runtime lists.
fn listed<Read>(read: impl FnOnce(&Reports) -> Read) -> Read {
    let carried = CARRIED.read_locked();
    match carried.as_ref() {
        Some(reports) => read(reports),
        None => read(&Reports::default()),
    }
}

/// The act `act` on `arguments`, a JSON object, as section 25 answers it,
/// for a caller with `room` bytes for the answer. An `open` whose answer
/// is longer than `room` is answered for its length alone, and its probe is
/// not audited: the caller asks again with room for it (section 5), and
/// that call's probe is the one recorded, in the audit `audited` makes.
///
/// # Errors
/// As [`Unanswered`] says, for an act that is none, arguments that do not
/// read, and what `list` and `open` refuse or fail at.
pub fn act(
    act: &str,
    arguments: &str,
    room: usize,
    audited: Audited<'_>,
) -> Result<String, Unanswered> {
    let arguments = if arguments.trim().is_empty() {
        "{}"
    } else {
        arguments
    };
    match act {
        "list" => list(&given(arguments)?),
        "open" => open(&given(arguments)?, room, audited),
        other => Err(Unanswered::Refused(format!(
            "REFUSED: {other:?} is no act on the Reports; list or open."
        ))),
    }
}

/// What `list` reads.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Listing {
    /// The one Report to list, by its name; every one where none is named.
    report: Option<String>,
    /// The audit directory, by section 9's rule: empty for the one
    /// `XMIP_AUDIT_DIRECTORY` names.
    #[serde(default)]
    directory: String,
}

/// What `open` reads.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Opening {
    report: String,
    parameter: Option<String>,
    row: Option<String>,
    /// A node's configuration, or a cluster's `cluster.xmip`, by path.
    configuration: String,
    /// The node a `cluster.xmip` is sliced for.
    node: Option<String>,
    /// The program the probe is audited under.
    program: String,
    #[serde(default)]
    directory: String,
    /// A publication the surface holds, as its file says it, a node's own
    /// or its cluster's: what the nodes attempted across the firewall, set
    /// beside the crossings by the Permission, Firewall & Proxy Report; none counted where
    /// none.
    #[serde(default)]
    publication: Option<String>,
}

fn given<'a, Read: Deserialize<'a>>(arguments: &'a str) -> Result<Read, Unanswered> {
    serde_json::from_str(arguments).map_err(|failure| {
        Unanswered::Refused(format!("REFUSED: the arguments do not read: {failure}."))
    })
}

fn stated(directory: &str) -> Option<&Path> {
    (!directory.trim().is_empty()).then(|| Path::new(directory))
}

/// Every Report, or the one asked for, each Quest with its last probe.
fn list(asked: &Listing) -> Result<String, Unanswered> {
    let probes = AuditProbes::read(stated(&asked.directory));
    listed(|reports| answer::listed(reports, &probes, asked.report.as_deref()))
        .map_err(Unanswered::Refused)
}

/// Each Report's last probe as the audit holds it: the newest finished
/// [`PROBED`] record of each; or, where the audit cannot be read, none and
/// why.
struct AuditProbes {
    last: BTreeMap<String, (u64, String)>,
    unread: Option<String>,
}

impl AuditProbes {
    /// The records in `directory`, by section 9's rule.
    fn read(directory: Option<&Path>) -> Self {
        let mut last = BTreeMap::new();
        let Some(file) = audit_store::stated(directory) else {
            return Self { last, unread: None };
        };
        let asked = AuditQuery::from_pairs([
            ("action", PROBED),
            ("sort", "at"),
            ("order", "descending"),
            ("limit", "1000"),
        ])
        .and_then(|query| audit_store::ask(&file, &query).map_err(|failure| failure.to_string()));
        let page = match asked {
            Ok(page) => page,
            Err(failure) => {
                let unread = Some(format!(
                    "FAILED: the last probes could not be read from {}: {failure}.",
                    file.display()
                ));
                return Self { last, unread };
            }
        };
        let finished = page
            .records
            .iter()
            .filter(|entry| ExecutionPhase::worded(&entry.phase) == Some(ExecutionPhase::Finished));
        for entry in finished {
            let report = entry.properties.get("report");
            let took = entry
                .properties
                .get("took_ms")
                .and_then(|took| took.parse().ok());
            if let (Some(report), Some(took)) = (report, took) {
                last.entry(report.clone())
                    .or_insert_with(|| (took, entry.at.clone()));
            }
        }
        Self { last, unread: None }
    }
}

impl LastProbes for AuditProbes {
    fn last(&self, report: &str) -> Option<(u64, String)> {
        self.last.get(report).cloned()
    }

    fn unread(&self) -> Option<&str> {
        self.unread.as_deref()
    }
}

/// The Report asked for opened: what opens it — a Report section 25 reads,
/// or its Quest — reads or probes the configuration at the path given, and
/// the opening is audited where its answer fits `room`. A Report that
/// cannot be opened is refused before anything is read.
fn open(asked: &Opening, room: usize, audited: Audited<'_>) -> Result<String, Unanswered> {
    let refused = |said: String| Unanswered::Refused(format!("REFUSED: {said}."));
    if asked.program.trim().is_empty() {
        return Err(refused(
            "open names no program to audit the opening under".to_string(),
        ));
    }
    let kind = listed(|reports| {
        answer::probe_of(reports, &asked.report, asked.parameter.as_deref()).map(|(kind, _)| kind)
    })
    .map_err(Unanswered::Refused)?;
    let path = Path::new(&asked.configuration);
    let text = std::fs::read_to_string(path).map_err(|failure| {
        Unanswered::Failed(format!(
            "FAILED: {} could not be read: {failure}.",
            path.display()
        ))
    })?;
    let configuration = configuration(&text, asked.node.as_deref())
        .map_err(|said| refused(format!("{}: {said}", path.display())))?;
    let base = base_of(path, &text, &configuration.service.node_name);
    let cluster = (configure::document_kind(&text) == DocumentKind::Cluster).then_some(text);
    let installation = Composed::of(configuration, &base, cluster)
        .map_err(refused)?
        .crossed(path)
        .published(asked.publication.as_deref())
        .map_err(|said| refused(format!("the publication given does not read: {said}")))?;
    let (answer, took) = listed(|reports| {
        answer::opened(
            reports,
            &asked.report,
            asked.parameter.as_deref(),
            asked.row.as_deref(),
            &installation,
        )
    })
    .map_err(Unanswered::Refused)?;
    if answer.len() <= room {
        record(asked, kind, &installation, took, audited)?;
    }
    Ok(answer)
}

/// One opening audited: the program's record of it, finished, in the audit
/// `audited` makes; a Quest's as [`PROBED`], which the list reads back, a
/// Report of data that already exists as [`READ`].
fn record(
    asked: &Opening,
    kind: Kind,
    installation: &Composed,
    took: Duration,
    audited: Audited<'_>,
) -> Result<(), Unanswered> {
    let node = installation.node();
    let took_ms = answer::milliseconds(took);
    let mut properties = BTreeMap::from([
        ("report".to_string(), asked.report.clone()),
        ("node".to_string(), node.to_string()),
        ("took_ms".to_string(), took_ms.to_string()),
    ]);
    let mut probed = format!("node {node}");
    if let Some(parameter) = &asked.parameter {
        properties.insert("parameter".to_string(), parameter.clone());
        probed = format!("{probed} for {parameter}");
    }
    let (action, said) = match kind {
        Kind::Quest => (
            PROBED,
            format!(
                "The {} Report's Quest probed {probed} in {took_ms} ms and changed nothing.",
                asked.report
            ),
        ),
        Kind::ExistingData => (
            READ,
            format!(
                "The {} Report read {probed} in {took_ms} ms and changed nothing.",
                asked.report
            ),
        ),
    };
    audited(&asked.program, stated(&asked.directory))
        .record(
            action,
            ExecutionPhase::Finished,
            Severity::Information,
            Some(&said),
            properties,
        )
        .map(|_| ())
        .map_err(|failure| {
            Unanswered::Failed(format!(
                "FAILED: the probe was answered and its record was kept nowhere: {failure}."
            ))
        })
}

#[cfg(test)]
mod tests;
