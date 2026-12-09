//! What a Report reads or a Quest probes, as the runtime composes it from a
//! node's configuration (ADR-0072, amendments 2026-11-10 and 2026-12-09):
//! each Location's wire as its technology declares it, which no transport
//! does yet (ADR-0072 Open 1), each data domain kept where
//! [`storage::keeping`] decides, the one decision a node starts by, the
//! cluster's file the configuration was sliced from where it was, and the
//! mechanisms the authenticate capability declares, the ones this program
//! names a mechanism by (ADR-0022, amendment 2026-12-09).

use configure::{ConfiguredLocation, XmipConfigurationDocument};
use report::{AtRest, Installation, Wire};
use xcore::settings::Applies;
use xcore::{Mechanism, Mechanisms};

use crate::storage::{self, Keeping};

/// The installation a Report is opened on.
pub(super) struct Composed {
    pub(super) configuration: XmipConfigurationDocument,
    kept: [(&'static str, Keeping); 3],
    cluster: Option<String>,
    mechanisms: Vec<Mechanism>,
}

impl Composed {
    /// The installation `configuration` describes, sliced from the
    /// cluster's file `cluster` where one is; refused where it does not say
    /// where its data domains are kept, or a domain's table names none its
    /// database may be kept on, in the words a node starting by it is
    /// refused in.
    pub(super) fn of(
        configuration: XmipConfigurationDocument,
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
        Ok(Self {
            configuration,
            kept,
            cluster,
            mechanisms: authenticate::mechanism::declared(),
        })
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

    fn cluster(&self) -> Option<&str> {
        self.cluster.as_deref()
    }

    fn mechanisms(&self) -> &dyn Mechanisms {
        &self.mechanisms
    }
}
