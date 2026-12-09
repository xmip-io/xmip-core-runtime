//! What a Quest probes, as the runtime composes it from the file a Report
//! is opened over (ADR-0068): a node's configuration — its own, or a
//! cluster's `cluster.xmip` sliced for one node by `configure::slice`, the
//! two told apart by what each holds and never by the file's name — each
//! Location's wire as its technology declares it, which no transport does
//! yet (ADR-0072 Open 1), each data domain kept where [`storage::keeping`]
//! decides, the one decision a node starts by, and, of a cluster's file,
//! every crossing each of its nodes makes behind the firewall the file names
//! beside it (`xmip-core-firewall`; ADR-0072, amendments 2026-12-08 and
//! 2026-12-09), and what the nodes attempted across it, as the publication
//! handed in says; the proxy settings the file names beside it and each
//! node's own `[proxy]` (`xmip-core-proxy`; ADR-0078), each crossing through a
//! proxy probed through it from here.

use std::path::Path;
use std::time::Duration;

use configure::{ConfiguredLocation, DocumentKind, ProxyConfiguration, XmipConfigurationDocument};
use report::{AtRest, Installation, Wire};
use xcore::settings::Applies;
use xfirewall::{Crossing, Firewall};
use xproxy::{Judged, Probed, Proxies};

use crate::storage::{self, Keeping};

/// How long a probe waits on each step through a proxy, the proxy's
/// answer and the tunnel's, before it says the proxy did not answer: a
/// bound on an unanswering proxy, never a wait on one that answers.
const PROBED_WITHIN: Duration = Duration::from_secs(3);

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
            "a cluster's cluster.xmip is probed for one of its nodes; name one of {}",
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

/// What a Quest probes, as the runtime composes it from a node's
/// configuration.
pub(super) struct Composed {
    pub(super) configuration: XmipConfigurationDocument,
    kept: [(&'static str, Keeping); 3],
    crossings: Result<Vec<Crossing>, String>,
    attempted: Option<Vec<observe::Crossing>>,
    firewall: Option<Firewall>,
    proxies: Result<Option<Proxies>, String>,
    proxied: Vec<(String, ProxyConfiguration)>,
}

impl Composed {
    /// The installation `configuration` describes; refused where it does
    /// not say where its data domains are kept, or a domain's table names
    /// none its database may be kept on, in the words a node starting by it
    /// is refused in.
    pub(super) fn of(configuration: XmipConfigurationDocument) -> Result<Self, String> {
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
        // A node's own file holds its own [proxy]; a cluster's gives each
        // node's (crossed).
        let own = configuration.service.node_name.clone();
        let proxied = configuration.proxy.clone().map(|proxy| (own, proxy));
        Ok(Self {
            configuration,
            kept,
            crossings: Ok(Vec::new()),
            attempted: None,
            firewall: None,
            proxies: Ok(None),
            proxied: proxied.into_iter().collect(),
        })
    }

    /// The same, with every crossing each node makes where `text`, read
    /// from `path`, is a cluster's file: behind the firewall the file names
    /// in `[environment]`, read from beside it, where it names one. A node's
    /// own file names no far end, and makes none. Where the firewall's file
    /// cannot be read or does not read, or the cluster's work is not placed,
    /// the crossings say why, which the Firewall Quest alone refuses over: a
    /// copy of a cluster's file without its firewall beside it is probed by
    /// every other Quest all the same. The proxy settings beside it and
    /// each node's own `[proxy]` the same way, the Proxy Quest's alone to
    /// refuse over.
    pub(super) fn crossed(mut self, text: &str, path: &Path) -> Self {
        if !matches!(configure::document_kind(text), DocumentKind::Cluster) {
            return self;
        }
        self.proxies = xproxy::beside(text, path);
        match xproxy::configured(text) {
            Ok(proxied) => self.proxied = proxied,
            Err(unread) => self.proxies = Err(unread),
        }
        let read = xfirewall::beside(text, path);
        self.crossings = read.and_then(|firewall| {
            let crossings = xfirewall::every_crossing(text, firewall.as_ref())?;
            self.firewall = firewall;
            Ok(crossings)
        });
        self
    }

    /// The same, with what the nodes attempted as `publication`, a
    /// publication's file, says; nothing counted where none is handed in.
    ///
    /// # Errors
    /// Where the publication does not read.
    pub(super) fn published(mut self, publication: Option<&str>) -> Result<Self, String> {
        if let Some(text) = publication {
            self.attempted = Some(observe::Publication::read(text)?.crossings);
        }
        Ok(self)
    }
}

impl Installation for Composed {
    fn configuration(&self) -> &XmipConfigurationDocument {
        &self.configuration
    }

    /// Undeclared: no transport declares its wire yet (ADR-0072 Open 1).
    fn wire(&self, _: &ConfiguredLocation, _: Applies) -> Wire {
        Wire::Undeclared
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

    fn crossings(&self) -> Result<&[Crossing], &str> {
        self.crossings.as_deref().map_err(String::as_str)
    }

    fn firewall(&self) -> Option<&Firewall> {
        self.firewall.as_ref()
    }

    fn attempted(&self) -> Option<&[observe::Crossing]> {
        self.attempted.as_deref()
    }

    fn proxies(&self) -> Result<Option<&Proxies>, &str> {
        self.proxies
            .as_ref()
            .map(Option::as_ref)
            .map_err(String::as_str)
    }

    fn proxied(&self) -> &[(String, ProxyConfiguration)] {
        &self.proxied
    }

    /// Through the proxy, from here, the far end's certificate held to the
    /// operating system's trust store, as a transport holds it.
    fn probed_through(&self, judged: &Judged) -> Probed {
        xproxy::probed(judged, None, Some(PROBED_WITHIN))
    }
}
