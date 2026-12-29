//! A node running: ADR-0018's nine startup phases over its configuration and
//! the technologies its program linked, the message path on every Receive
//! Location it starts, and a stop that drains.
//!
//! ```text
//! 1 read-configuration     the node's document and the Applications it binds
//! 2 build-execution-tree   what this node starts, bound
//! 3 validate-startup       every Location held to its technology's declaration;
//!                          every technology, accepted mechanism and filter name
//!                          one this node was built with — refused here, not at
//!                          the first Message
//! 4 plan-host-services     the Host Services the started Modules need
//! 5 start-host-services    this process is the in-process one
//! 6 load-modules           each technology used loaded once, its declaration
//!                          carried into the catalogue; each library opened once
//! 7 register-capabilities  each capability once, by the Module serving it
//! 8 verify-extensions      the execution tree's, verified and not loaded
//! 9 accept-work            each Location's transport built once; Xmip Storage
//!                          reached; the Runtime built once; every Receive
//!                          Location serving; the send step dispatching, its
//!                          queues read first for what the Ledger left
//! ```
//!
//! Phase 3 also holds how the node reaches Xmip Storage to what its program
//! linked, and phase 9 reaches it (`crate::storage`): every Stream a
//! Receive Location takes in is written to the Ledger through it.
//!
//! [`Running::start`] runs the phases over one slice and serves nothing;
//! [`Running::activate`] begins serving. Which slices a node tries, and in
//! what order, is [`activation`]'s (ADR-0031, amendment 2026-11-12).

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::JoinHandle;

use configure::LocationSettings;
use xaudit::origin::Origin;
use xaudit::program_audit::ProgramAudit;

use crate::capability_registry::CapabilityRegistry;
use crate::host::HostService;
use crate::outcome::{Outcomes, Tally};
use crate::pickup::Pickup;
use crate::scope_pause::ScopePause;
use crate::send_step::SendStep;
use crate::service::StartupPhase;
use crate::stopping::Stopping;
use crate::storage::Reached;

pub mod activation;
pub(crate) mod certificate_standing;
mod deployment;
mod gathering;
mod lifecycle;
mod operate;
pub mod publication;
pub mod revocation_list;
mod serving;
mod starting;

/// Why a node did not start: the phase that refused it, and every problem it
/// found there, one sentence each (ADR-0055: refused at the door, in words).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub phase: StartupPhase,
    pub problems: Vec<String>,
}

impl Refusal {
    /// Refused at `phase`, for `problems`: the runtime's phases, and the
    /// program's own steps before the node accepts work (`activation`).
    #[must_use]
    pub const fn at(phase: StartupPhase, problems: Vec<String>) -> Self {
        Self { phase, problems }
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "refused at {}: {}", self.phase, self.problems.join("; "))
    }
}

/// A node, started, serving once activated, until [`Running::stop`], or
/// until it is dropped.
pub struct Running {
    /// One identity for the lifetime of these cumulative counters.
    publisher_started_ns: u64,
    cluster: String,
    /// Its cluster's short name, as its slice gives it.
    short_name: Option<configure::ShortName>,
    node: String,
    /// Its Node capabilities, as its configuration declares them and its
    /// start read them: `online` among them where it may reach the internet
    /// (ADR-0045; ADR-0056, amendment 2026-11-24).
    node_capabilities: Vec<String>,
    capabilities: CapabilityRegistry,
    deployment: observe::publication::Deployment,
    host_services: Vec<HostService>,
    /// Each Location it started: its stage, where it is published beneath
    /// its node by kind and name (`ExecutionTree::scoped`), its
    /// configuration and its lane (`ExecutionTree::lane`).
    locations: Vec<publication::Started>,
    /// Each Send Location it started that delivers to a Party a level names,
    /// by its name and that Party's (`configure::presenting::delivers_to`).
    delivered: Vec<(String, String)>,
    /// Each Location it knows and did not start, where it is published
    /// beneath its node.
    not_started: Vec<String>,
    /// Whom to ask about each Receive Location and Send Port, where one is
    /// named, by where it is published beneath its node
    /// (`ExecutionTree::contacts`).
    contacts: Vec<(String, String)>,
    stopping: Arc<Stopping>,
    /// What the serving thread owns, held from the start to the activation.
    served: Option<serving::Served>,
    serving: Option<JoinHandle<()>>,
    tally: Arc<Tally>,
    /// Its budgets and its pools' gauges: the pressure on what it bounds
    /// (`crate::pressure`; ADR-0076 clause 1).
    budget: Arc<crate::budget::NodeBudget>,
    /// The nodes the cluster's bindings place a Location on: the only ones
    /// its Storage node draws traffic from and to
    /// (`configure::binding::bound_nodes`).
    bound: Vec<String>,
    /// The roles its configuration declares, `[nodes.<name>] roles`: what
    /// its drawing says it is related, stands and is for by (ADR-0052 and
    /// ADR-0056, amendments 2026-11-13).
    roles: Vec<node::NodeRole>,
    pickup: Arc<Pickup>,
    /// The scopes an operator paused on it (`crate::scope_pause`).
    pause: Arc<ScopePause>,
    send: Arc<SendStep>,
    /// Its Work Process step: what its publication says of the Instances of
    /// each Work Process it runs (open problem 192).
    work: Arc<crate::work_step::WorkStep>,
    populations: lifecycle::Populations,
    data: PathBuf,
    /// When the node first measured what its own Xmip Storage keeps, in
    /// nanoseconds since the epoch, and the bytes then: what how fast it
    /// grows is told from (ADR-0072, amendment 2026-12-09).
    stored_since: std::sync::OnceLock<(i64, u64)>,
    /// Which start of the node this is: the process its membership row is
    /// keyed by, drawn as it starts (`crate::membership::process`), and the
    /// start every Location's transport was built on (ADR-0024, amendment
    /// 2026-11-22).
    process: u128,
    /// Which start of the node this is, numbered as its process's first act
    /// (`activation::started`), until it joins; none where it was started
    /// otherwise, and numbered as it joins (ADR-0056, amendment 2026-11-24).
    numbered: Option<Result<u64, String>>,
    /// The slice it runs and how it came to, and, once activated, what its
    /// record at `<node>/configuration` says (`activation`).
    attempt: activation::Attempt,
    standing: Option<activation::Standing>,
    /// `[provision]`, as the slice it runs says it: what its program serves
    /// the cluster's authority from ([`Running::provision`]).
    provision: BTreeMap<String, LocationSettings>,
    /// The cluster's nodes, as the slice it runs lists them, itself among
    /// them ([`Running::nodes`]).
    nodes: Vec<String>,
    storage: Reached,
    /// Its membership of the cluster once activated: its row written to
    /// Xmip Storage and the members followed (`crate::membership`).
    membership: Option<crate::membership::Joined>,
    /// Where its stop left its membership row saying it runs, why.
    unregistered: Option<&'static str>,
    /// `[operate]`, and the file it was read from ([`Running::operate`]).
    operate: Option<configure::OperateConfiguration>,
    /// Where its operate listener answers on the network, once
    /// [`Running::operate`] bound it: what its membership row says.
    operated: std::sync::OnceLock<String>,
    /// Its gathering of the cluster, where its roles include monitoring,
    /// once [`Running::operate`] handed its listeners the cluster's
    /// publication (`running::gathering`).
    monitoring: std::sync::OnceLock<gathering::Gathering>,
    /// Its act watch, once [`Running::operate`] started it: what takes
    /// every act asked of it through Xmip Storage (`crate::act_watch`).
    acts: std::sync::Mutex<Option<crate::act_watch::ActWatching>>,
    /// When each certificate it presents is due for renewal (ADR-0034,
    /// amendment 2026-10-22).
    certificates: certificate_standing::CertificateStanding,
    /// `[tuning]`: how long a surface's local call waits, what bounds the
    /// operate listeners.
    tuning: crate::tuning::Tuning,
    configuration: PathBuf,
    /// The node's one Clock, which its decisions on a span are counted on
    /// (ADR-0068, amendment 2026-11-15).
    clock: Arc<dyn xcore::Clock>,
    #[cfg(feature = "dynamic-loading")]
    libraries: Option<crate::library::Libraries>,
}

impl fmt::Debug for Running {
    /// Which node of which cluster, and which start of it, without what it
    /// runs.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Running")
            .field("cluster", &self.cluster)
            .field("node", &self.node)
            .field("process", &self.process)
            .finish_non_exhaustive()
    }
}

impl Running {
    /// The cluster the node belongs to, `service.cluster_name`.
    #[must_use]
    pub fn cluster(&self) -> &str {
        &self.cluster
    }

    /// How the node's cluster is named for a person: the short name its
    /// slice gives; the file it was sliced from a node does not know
    /// (ADR-0028, amendment 2026-11-28).
    #[must_use]
    pub fn naming(&self) -> observe::Naming {
        observe::Naming {
            short_name: self.short_name.as_ref().map_or_default(ToString::to_string),
            ..observe::Naming::default()
        }
    }

    /// The node's name, `service.node_name`.
    #[must_use]
    pub fn node(&self) -> &str {
        &self.node
    }

    /// Every capability loaded, once each, by the Module serving it.
    #[must_use]
    pub const fn capabilities(&self) -> &CapabilityRegistry {
        &self.capabilities
    }

    /// What the node declares: the roles its slice declares, `[nodes.<name>]
    /// roles`, and its Node capabilities, which its start read as words
    /// (`node::Capability::node_capabilities`), so none is refused here. The
    /// one declaration its capability record and its membership row both
    /// say, whatever stages it serves: a Storage node declares storage, an
    /// operational node operational (ADR-0056; ADR-0018, amendment
    /// 2026-11-25).
    fn declared(&self) -> node::Capability {
        let roles = node::Capability::of(&self.roles);
        roles
            .clone()
            .with_declared(&self.node_capabilities)
            .unwrap_or(roles)
    }

    /// The Host Services the node's Modules needed, as started.
    #[must_use]
    pub fn host_services(&self) -> &[HostService] {
        &self.host_services
    }

    /// The node's Subscriptions, their standing and what they hold, which
    /// an operator pauses and resumes (ADR-0013, amendment 2026-09-30).
    #[must_use]
    pub fn pickup(&self) -> &Pickup {
        &self.pickup
    }

    /// The scopes an operator paused on the node, which take no new work
    /// until they are resumed (ADR-0014, amendment 2026-12-09).
    #[must_use]
    pub fn pause(&self) -> &ScopePause {
        &self.pause
    }

    /// The node's send step: what it sends from the Ledger, and its figures
    /// per Send Port.
    #[must_use]
    pub fn send(&self) -> &SendStep {
        &self.send
    }

    /// Its data directory (`configure::ServiceConfiguration::data`):
    /// where the orders an operator leaves for it and its last snapshot
    /// are kept.
    #[must_use]
    pub fn data(&self) -> &Path {
        &self.data
    }

    /// `[provision]`, as the slice the node runs says it, never as the file
    /// beside it says now: the purposes its certificates are issued for,
    /// and the cluster's authority its program serves (ADR-0034).
    #[must_use]
    pub const fn provision(&self) -> &BTreeMap<String, LocationSettings> {
        &self.provision
    }

    /// The cluster's nodes, as the slice the node runs lists them, itself
    /// among them (`configure::ServiceConfiguration::cluster_nodes`): the
    /// only names the cluster's authority its program serves issues a
    /// node's certificate to (ADR-0034, amendment 2026-12-06).
    #[must_use]
    pub fn nodes(&self) -> &[String] {
        &self.nodes
    }

    /// How the node reaches Xmip Storage, which its receives write the
    /// Ledger through.
    #[must_use]
    pub const fn storage(&self) -> &Reached {
        &self.storage
    }

    /// The members of its cluster as it follows them in Xmip Storage, once
    /// it is activated: `xcluster::Membership`, the one seam every follower
    /// of the members takes (`crate::membership`).
    #[must_use]
    pub fn membership(&self) -> Option<Arc<crate::membership::Followed>> {
        self.membership
            .as_ref()
            .map(|joined| Arc::clone(joined.followed()))
    }

    /// What became of every Stream so far.
    #[must_use]
    pub fn outcomes(&self) -> Outcomes {
        self.tally.outcomes()
    }

    /// Stop: every Receive Location takes nothing more once its current
    /// receive returns — one whose far end already let go of what it
    /// handed over first drains what is queued for it (ADR-0018, amendment
    /// 2026-10-15) — what it took is carried whole, and then the
    /// transports and the loaded Modules are let go (ADR-0018 clause 12).
    /// Returns what became of every Stream.
    pub fn stop(mut self) -> Outcomes {
        self.halt();
        Outcomes {
            membership: self.unregistered,
            ..self.tally.outcomes()
        }
    }

    fn halt(&mut self) {
        self.stopping.raise();
        self.pickup.close();
        if let Some(serving) = self.serving.take()
            && serving.join().is_err()
        {
            self.tally
                .fail(&self.node, "the node's serving thread panicked".to_string());
        }
        for service in &mut self.host_services {
            service.stop();
        }
        // It takes no act more once its own work stopped.
        let acts = xcore::lock::Locked::locked(&self.acts).take();
        if let Some(acts) = acts {
            xcore::told::told(acts.stop(), "the node's act watch stopped");
        }
        // It gathers no more before it stops following its members.
        self.stop_gathering();
        // Its row says it stopped in order while its Storage still serves,
        // where its Storage answers by what its client already knows.
        if let Some(mut membership) = self.membership.take() {
            self.unregistered = membership.stop(self.storage.answers());
        }
        // The node's own work stopped, what it serves the others stops: a
        // primary Storage node hands its standbys what it wrote first.
        self.storage.stop();
        #[cfg(feature = "dynamic-loading")]
        drop(self.libraries.take());
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.halt();
    }
}

/// Who a running node's audit records say they came from: the program's
/// origin where it audits, this process as the runtime otherwise, and the
/// node's location on each (ADR-0062, amendment 2026-09-29).
#[must_use]
pub fn origin(program: Option<&ProgramAudit>, node: &str) -> Origin {
    Origin {
        location: Some(node.to_string()),
        ..program.map_or_else(
            || Origin::here(env!("CARGO_PKG_NAME")),
            ProgramAudit::origin,
        )
    }
}

#[cfg(test)]
mod accepted;
