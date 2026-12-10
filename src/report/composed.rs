//! What a Report reads and a Quest probes, as section 25 composes it
//! (ADR-0072, amendments 2026-11-10 and 2026-12-09): a node's
//! configuration read from a path — a node's own, or a cluster's
//! `cluster.xmip` sliced for one node by `configure::slice`, the two told
//! apart by what each holds and never by the file's name — its paths read
//! relative to the node's folder, each certificate it presents read now,
//! each data domain kept where [`storage::keeping`] decides, the one
//! decision a node starts by, what the node running on this computer
//! publishes now, asked at its local endpoint, the cluster's file the
//! configuration was sliced from where it was, and the mechanisms the
//! authenticate capability declares, the ones this program names a
//! mechanism by (ADR-0022, amendment 2026-12-09).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use configure::{ConfiguredLocation, DocumentKind, XmipConfigurationDocument};
use observe::Publication;
use provision::renewal::Standing;
use report::{AtRest, HeldCertificate, Installation, ReadCertificate, Wire};
use tls::certificate::Certificate;
use xcore::settings::Applies;
use xcore::{Mechanism, Mechanisms};

use crate::plane::remote::Remote;
use crate::storage::{self, Keeping};

/// The node's configuration `text` holds: its own, or, of a cluster's,
/// the slice for `node`.
pub(super) fn configuration(
    text: &str,
    node: Option<&str>,
) -> Result<XmipConfigurationDocument, String> {
    let node = node.map(str::trim).filter(|node| !node.is_empty());
    match (configure::document_kind(text), node) {
        (DocumentKind::Cluster, Some(node)) => {
            configure::parse_toml(&configure::slice(text, node)?)
        }
        (DocumentKind::Cluster, None) => Err(format!(
            "a cluster's cluster.xmip is opened for one of its nodes; name one of {}",
            configure::cluster::nodes(text)?.join(", ")
        )),
        (DocumentKind::Node, node) => {
            let document = configure::parse_toml(text)?;
            match node {
                Some(node) if node != document.service.node_name => Err(format!(
                    "this is the configuration of node {}, not of {node}",
                    document.service.node_name
                )),
                _ => Ok(document),
            }
        }
    }
}

/// The folder the paths of the node's configuration read from `path` are
/// relative to: a node's own file's folder, as a node starting by it reads
/// them; for a cluster's `cluster.xmip` sliced for `node`, that node's
/// folder beside it, where a slice is delivered as `<node>/node.xmip`
/// (`deployment-model.md` section 8), where there is one, else the cluster
/// file's own.
pub(super) fn base_of(path: &Path, text: &str, node: &str) -> PathBuf {
    let beside = path
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
    let sliced = beside.join(node);
    if matches!(configure::document_kind(text), DocumentKind::Cluster) && sliced.is_dir() {
        sliced
    } else {
        beside
    }
}

/// What a Report reads and a Quest probes, as the runtime composes it from
/// a node's configuration.
pub(super) struct Composed {
    configuration: XmipConfigurationDocument,
    kept: [(&'static str, Keeping); 3],
    certificates: Vec<HeldCertificate>,
    cluster: Option<String>,
    mechanisms: Vec<Mechanism>,
}

impl Composed {
    /// The installation `configuration` describes, its paths relative to
    /// `base`, each certificate it names read now, sliced from the
    /// cluster's file `cluster` where one is; refused where it does not say
    /// where its data domains are kept, or a domain's table names none its
    /// database may be kept on, in the words a node starting by it is
    /// refused in.
    pub(super) fn of(
        configuration: XmipConfigurationDocument,
        base: &Path,
        cluster: Option<String>,
    ) -> Result<Self, String> {
        let mut problems = Vec::new();
        let kept = storage::keeping(&configuration)?.map(|(word, kept)| {
            let kept = kept.unwrap_or_else(|problem| {
                problems.push(problem);
                Keeping::Listed
            });
            (word, kept)
        });
        if !problems.is_empty() {
            return Err(problems.join("; "));
        }
        let certificates = certificates(&configuration, base);
        Ok(Self {
            configuration,
            kept,
            certificates,
            cluster,
            mechanisms: authenticate::mechanism::declared(),
        })
    }

    /// The node it is of.
    pub(super) fn node(&self) -> &str {
        &self.configuration.service.node_name
    }
}

/// Each certificate `configuration` names for the node to present, read
/// now where it names it, relative to `base` — the one naming the node's
/// health takes (`running::certificate_standing::named`) — with the
/// standing the capability says of it, or why it did not read.
fn certificates(configuration: &XmipConfigurationDocument, base: &Path) -> Vec<HeldCertificate> {
    let now = provision::now();
    crate::running::certificate_standing::named(configuration)
        .into_iter()
        .map(|(presented_for, setting, path)| {
            let path = base.join(path);
            let read = std::fs::read_to_string(&path)
                .map_err(|failure| failure.to_string())
                .and_then(|text| Certificate::first(&text).map_err(|failure| failure.message))
                .map(|leaf| ReadCertificate {
                    subject: leaf.common_name().ok().flatten().unwrap_or_default(),
                    serial: leaf.serial_hex(),
                    standing: Standing::at(&leaf, now),
                });
            HeldCertificate {
                presented_for: presented_for.to_string(),
                setting: setting.to_string(),
                path: path.display().to_string(),
                read,
            }
        })
        .collect()
}

impl Installation for Composed {
    fn configuration(&self) -> &XmipConfigurationDocument {
        &self.configuration
    }

    /// Undeclared: no transport declares its wire yet (ADR-0072 Open 1).
    fn wire(&self, _: &ConfiguredLocation, _: Applies) -> Wire {
        Wire::Undeclared
    }

    fn certificates(&self) -> Vec<HeldCertificate> {
        self.certificates.clone()
    }

    /// What the node publishes now, read from it running on this computer
    /// at its local endpoint, by the one rule its registration names that
    /// endpoint by (`registration::local_endpoint`), asked once and never
    /// again: a node not running here is said at once.
    fn publication(&self) -> Result<Publication, String> {
        let node = &self.configuration.service.node_name;
        let configured = self
            .configuration
            .operate
            .as_ref()
            .and_then(|operate| operate.local.as_deref());
        let endpoint = crate::registration::local_endpoint(node, configured);
        let clock: Arc<dyn xcore::Clock> = Arc::new(xcore::SystemClock);
        let remote = Remote::local_retrying(&endpoint, Duration::ZERO, Vec::new(), clock)
            .map_err(|failure| format!("node {node}'s local endpoint {endpoint}: {failure}"))?;
        // Nothing is connected until the node is asked: a node not running
        // here is told by the one asking, at once, on every platform.
        let read = remote.publication();
        remote.end();
        let (_, text) = read.map_err(|failure| {
            format!(
                "node {node} is not running here, or did not answer at its local endpoint \
                 {endpoint}: {failure}"
            )
        })?;
        Publication::read(&text)
            .map_err(|failure| format!("what node {node} published does not read: {failure}"))
    }

    fn at_rest(&self, domain: &str) -> AtRest {
        let kept = self.kept.iter().find(|(word, _)| *word == domain);
        // A word that names no data domain is kept on no node of its own.
        kept.map_or(AtRest::StorageNodes, |(_, kept)| match kept {
            Keeping::Own => AtRest::Sealed,
            Keeping::Server(server) => AtRest::Server(server.word()),
            Keeping::Listed => AtRest::StorageNodes,
        })
    }

    fn cluster(&self) -> Option<&str> {
        self.cluster.as_deref()
    }

    fn mechanisms(&self) -> &dyn Mechanisms {
        &self.mechanisms
    }
}

#[cfg(test)]
mod tests;
