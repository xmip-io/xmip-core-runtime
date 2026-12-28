//! The technologies a program was built with, handed to the node it starts.
//!
//! The runtime names no technology: `architecture.toml` lets a platform
//! service depend on no technology repository. The program that starts a node
//! does — `xmip-service` links the technologies a deployment needs by build
//! feature (ADR-0018, amendment 2026-09-26), a test links the ones it
//! exercises — and hands them over here. The node takes from them only what
//! its configuration names (ADR-0025): a Location's transport, a filter's
//! route technology, an accepted mechanism's authenticator, the retry guard
//! a Send Port's `retry` is built as.
//!
//! A module loaded from its library instead is named in the configuration's
//! `[[modules]]`, and the node opens it through the C ABI (ADR-0057); this is
//! the other way a Module is in a process.

mod technology;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use authenticate::Authenticator;
use authenticate::present::Presenters;
use authorize::Authorizer;
use configure::ConfiguredLocation;
use identify::{MessageIdentifier, TransportIdentifier};
use persist::storage::XmipStorage;
use persist::{Engine, PersistError};
use route::Source;
use secret::KeyStore;
use transport::{Guard, NodeStart, Pinned, Presenting, Sharing, Transport};

use crate::receiving::ReceiveGate;
use xaudit::program_audit::ProgramAudit;
use xcore::Mechanism;
use xcore::mechanism::Declared;

pub use technology::{LinkedTransport, Listens, Open, built_on, open};

/// A transport built for one Location: the one kept instance its receives or
/// sends go through.
pub type Opened = transport::Result<Box<dyn Transport + Send + Sync>>;

/// The node a Location's transport is built on: its location and this start of it, the same
/// for every Location of the start (ADR-0024, amendment 2026-11-22), the guard its receives
/// terminate TLS with, where its configuration gives one (`crate::receive_certificate`), the
/// keys its far ends are held to, pinned on first contact under its data directory (`PINNED`),
/// the identities the Location presents, each secret read as it connects, and the presenters
/// the program links, which its own secret goes out by (ADR-0019 clause 3, amendments
/// 2026-12-03 and 2026-12-04; `crate::presenting`), the most one caller's turn on its receives
/// takes, `[tuning] receive_turn` (ADR-0018, amendment 2026-11-14), and the node's Clock its
/// spans count on (ADR-0068), and the Location itself as the cluster knows it, the same on every
/// node it runs on (`transport::Configured::at_location`).
pub type OnNode<'a> = (
    &'a NodeStart,
    Option<&'a Guard>,
    &'a Arc<Pinned>,
    &'a Arc<dyn Sharing>,
    (Option<Presenting>, &'a Presenters),
    Duration,
    &'a Arc<dyn xcore::Clock>,
    &'a str,
);

/// The file under a node's data directory its far ends' pinned keys are
/// kept in (`transport::pinned`; ADR-0019, amendment 2026-10-28).
pub const PINNED: &str = "pinned-keys";

/// How an engine opens its store at a place: a directory for `RocksDB`, a
/// file for `SQLite`.
pub type OpenEngine = fn(&Path) -> Result<Box<dyn Engine>, PersistError>;

/// An engine linked into the program, by its module name: the runtime
/// database's, `xmip-core-persist-rocksdb` (`configure::store::ENGINE`),
/// or the administration database's, `xmip-core-persist-sqlite`
/// (`crate::storage::ADMINISTRATION`) — the two engines of an embedded
/// Storage node (ADR-0015, amendment 2026-10-01).
#[derive(Debug)]
pub struct LinkedEngine {
    technology: &'static str,
    open: OpenEngine,
}

impl LinkedEngine {
    /// The engine called `technology`, opened by `open`.
    #[must_use]
    pub const fn new(technology: &'static str, open: OpenEngine) -> Self {
        Self { technology, open }
    }

    /// Its module name.
    #[must_use]
    pub const fn technology(&self) -> &'static str {
        self.technology
    }

    /// Open it at `place`.
    ///
    /// # Errors
    /// The engine's refusal: the place cannot be opened, or another
    /// process holds it.
    pub fn open(&self, place: &Path) -> Result<Box<dyn Engine>, PersistError> {
        (self.open)(place)
    }
}

/// How a key store is built over the place it keeps its keys.
pub type OpenKeyStore = fn(&Path) -> Box<dyn KeyStore>;

/// A key store linked into the program (`xmip-core-secret`'s technologies),
/// by the module name a node's `[store]` names it by.
#[derive(Debug)]
pub struct LinkedKeyStore {
    technology: &'static str,
    open: OpenKeyStore,
}

impl LinkedKeyStore {
    /// The key store called `technology`, built by `open`.
    #[must_use]
    pub const fn new(technology: &'static str, open: OpenKeyStore) -> Self {
        Self { technology, open }
    }

    /// Its module name.
    #[must_use]
    pub const fn technology(&self) -> &'static str {
        self.technology
    }

    /// Build it over `keys`.
    #[must_use]
    pub fn open(&self, keys: &Path) -> Box<dyn KeyStore> {
        (self.open)(keys)
    }
}

/// How a program opens an archive of a technology at its place.
pub type OpenArchive = fn(&Path) -> Box<dyn archive::ArchiveStore>;

/// An archive technology a program carries, which a Storage node's
/// `[retention]` names (ADR-0040, amendment 2026-12-28).
#[derive(Debug)]
pub struct LinkedArchive {
    technology: &'static str,
    open: OpenArchive,
}

impl LinkedArchive {
    #[must_use]
    pub const fn new(technology: &'static str, open: OpenArchive) -> Self {
        Self { technology, open }
    }

    /// Its module name.
    #[must_use]
    pub const fn technology(&self) -> &'static str {
        self.technology
    }

    /// The archive at `place`.
    #[must_use]
    pub fn open(&self, place: &Path) -> Box<dyn archive::ArchiveStore> {
        (self.open)(place)
    }
}

/// The Locations a node starts, as a policy set up from them reads them:
/// each Receive Location as its gate declares it
/// (`crate::receiving::ReceiveGate`), and each Send Location by its name.
#[derive(Clone, Copy, Debug)]
pub struct Started<'a> {
    pub receive: &'a [ReceiveGate],
    pub send: &'a [ConfiguredLocation],
}

/// How an authorization policy is set up from the Locations a node starts
/// ([`Started`]): what the `location` policy admits is what each Receive
/// Location declares it accepts, and each Send Location the node starts
/// (ADR-0050 section 5; the owner, 2026-10-19).
pub type LocationPolicy = fn(Started<'_>) -> Box<dyn Authorizer>;

/// How the retry guard the program linked is built for a Send Port's
/// `retry` (ADR-0048, amendment 2026-11-14): its tries in all, and how long
/// after each one that failed the next is due.
pub type RetryGuard = fn(u32, Duration) -> Box<dyn resilience::Guard>;

/// Everything a program linked that a node may use.
///
/// Each list is what the program was built with, not what the node runs: the
/// node takes the transports its Locations name, the route technologies its
/// filters name and the authenticators its Receive Locations accept. The
/// policies and identifiers are each consulted at every gate, so every one
/// linked is taken — no configuration selects among them yet — and each of
/// [`Linked::location_policies`] is set up from the Locations the node
/// starts.
#[derive(Default)]
pub struct Linked {
    /// Contract technologies supplied by the program starting this node.
    pub contracts: &'static [&'static dyn contract::ContractFactory],
    /// Path units compiled by the program with its selected path languages.
    pub promotion: Option<&'static node::unit::Unit<promote::Promotion>>,
    pub demotion: Option<&'static node::unit::Unit<demote::PayloadDemotion>>,
    pub transports: Vec<LinkedTransport>,
    /// Route technologies, each the source a filter's prefix names
    /// (ADR-0046).
    pub sources: Vec<Box<dyn Source>>,
    pub authenticators: Vec<Box<dyn Authenticator>>,
    /// The outward side of each mechanism the program links, its module's:
    /// what a Location presents an identity by (`authenticate::present`;
    /// ADR-0019 clause 3 and ADR-0068, amendments 2026-12-04).
    pub presenters: Presenters,
    /// The mechanisms the program's modules declare, each by the module
    /// that implements it, a name declared twice refused as the node
    /// starts ([`Linked::clashes`]; ADR-0068, amendment 2026-12-04): what a Party's
    /// identity names its mechanism by.
    pub mechanisms: Vec<Mechanism>,
    pub policies: Vec<Box<dyn Authorizer>>,
    /// Policies set up from the Locations the node starts, added to
    /// [`Linked::policies`] as it starts.
    pub location_policies: Vec<LocationPolicy>,
    /// The retry guard the program linked, which each Send Port stating
    /// `retry` is given as the node starts (`crate::sending::guards`); a
    /// node whose program linked none refuses such a Port.
    pub retry: Option<RetryGuard>,
    pub transport_identifiers: Vec<Box<dyn TransportIdentifier>>,
    pub message_identifiers: Vec<Box<dyn MessageIdentifier>>,
    /// The runtime database's engine, where the program was built with
    /// it: with [`Linked::administration`], what a node that is its own
    /// Storage node opens Xmip Storage over (`crate::storage`, ADR-0018,
    /// amendments 2026-09-30 and 2026-10-01).
    pub engine: Option<LinkedEngine>,
    /// The administration database's engine, where the program was built
    /// with it, and the audit database's, a store of its own: with
    /// [`Linked::engine`], what a node that is its own Storage node opens
    /// Xmip Storage over (`crate::storage`).
    pub administration: Option<LinkedEngine>,
    /// The key stores the program was built with, one of which wraps an
    /// embedded Storage node's data keys.
    pub key_stores: Vec<LinkedKeyStore>,
    /// The archives a Storage node may hand its audit to once it is past
    /// its retention window.
    pub archives: Vec<LinkedArchive>,
    /// Xmip Storage the program opened itself — a test's Storage node, or a
    /// client of the Storage nodes the program reaches with the identity it
    /// presents — which the node writes the Ledger through instead of the
    /// one its configuration leads to (`crate::storage`).
    pub storage: Option<Arc<dyn XmipStorage>>,
    /// The program's own audit, where an operator's act on a Subscription
    /// is recorded (ADR-0062).
    pub audit: Option<ProgramAudit>,
}

impl std::fmt::Debug for Linked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Linked")
            .field("transports", &self.transports)
            .field("sources", &self.sources.len())
            .field("authenticators", &self.authenticators.len())
            .field("mechanisms", &self.mechanisms)
            .field("policies", &self.policies.len())
            .field("location_policies", &self.location_policies.len())
            .field("retry", &self.retry.is_some())
            .field("transport_identifiers", &self.transport_identifiers.len())
            .field("message_identifiers", &self.message_identifiers.len())
            .field("engine", &self.engine)
            .field("administration", &self.administration)
            .field("key_stores", &self.key_stores)
            .field("archives", &self.archives)
            .field("storage", &self.storage.is_some())
            .field("audit", &self.audit.is_some())
            .finish_non_exhaustive()
    }
}

impl Linked {
    /// The linked transport `location`'s address chooses, by the scheme it
    /// is entered with ([`ConfiguredLocation::scheme`]).
    #[must_use]
    pub fn transport(&self, location: &ConfiguredLocation) -> Option<&LinkedTransport> {
        self.transports
            .iter()
            .find(|linked| linked.chosen_by(location))
    }

    /// What a Location presents by: the presenters, and the mechanisms the
    /// program's modules declare (`crate::presenting::resolved`).
    #[must_use]
    pub fn linking(&self) -> crate::presenting::Linking<'_> {
        (&self.presenters, &self.mechanisms)
    }

    /// Every linked transport's declaration, by each scheme it is chosen
    /// with: what `configure` holds a Location's settings to.
    #[must_use]
    pub fn declarations(&self) -> configure::Declarations {
        self.transports
            .iter()
            .flat_map(|linked| {
                linked
                    .schemes()
                    .iter()
                    .map(|scheme| (*scheme, linked.settings()))
            })
            .collect()
    }

    /// Every mechanism the program's modules declare, each once: the
    /// authenticators' and presenters' ([`Linked::mechanisms`]) and the
    /// identifiers'. What a Party's identity names its mechanism by
    /// (`crate::parties`); a name two modules declare is a clash
    /// ([`Linked::clashes`]).
    #[must_use]
    pub fn declared(&self) -> Vec<Mechanism> {
        let transport = self.transport_identifiers.iter().map(|one| one.mechanism());
        let message = self.message_identifiers.iter().map(|one| one.mechanism());
        let mut declared: Vec<Mechanism> = Vec::new();
        for mechanism in self
            .mechanisms
            .iter()
            .cloned()
            .chain(transport)
            .chain(message)
        {
            if !declared.contains(&mechanism) {
                declared.push(mechanism);
            }
        }
        declared
    }

    /// One sentence for each name two linked modules both declare: a
    /// scheme two transports declare, which an address entered with could
    /// choose either by, and a mechanism two modules declare, which a
    /// Party's identity could name either by (`xcore::mechanism::Declared`).
    #[must_use]
    pub fn clashes(&self) -> Vec<String> {
        let mut problems = Vec::new();
        for (at, first) in self.transports.iter().enumerate() {
            for second in &self.transports[at + 1..] {
                for scheme in first
                    .schemes()
                    .iter()
                    .filter(|s| second.schemes().contains(s))
                {
                    problems.push(format!(
                        "the scheme '{scheme}' is declared by both {} and {}",
                        first.technology(),
                        second.technology()
                    ));
                }
            }
        }
        if let Err(clash) = Declared::collect(self.declared()) {
            problems.push(clash);
        }
        problems
    }

    /// The linked archive a `[retention]` names.
    #[must_use]
    pub fn archive(&self, technology: &str) -> Option<&LinkedArchive> {
        self.archives
            .iter()
            .find(|linked| linked.technology() == technology)
    }

    /// The linked key store a `[store]` names.
    #[must_use]
    pub fn key_store(&self, technology: &str) -> Option<&LinkedKeyStore> {
        self.key_stores
            .iter()
            .find(|linked| linked.technology() == technology)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tcp::TcpTransport;
    use transport::Configured;
    use transport::{Arrivals, Arrived, Directions, Outgoing, Sending, Taking, Waiting};
    use xcore::settings::{Read, Settings};

    /// A technology whose address names a broker and whose settings name
    /// the topic on it, as Kafka's do.
    struct Brokered;

    impl Transport for Brokered {
        fn name(&self) -> &'static str {
            "brokered"
        }
        fn directions(&self) -> Directions {
            Directions::SEND
        }
        fn receive_up_to(&self, _most: usize) -> transport::Result<Vec<Arrived>> {
            Ok(Vec::new())
        }
        fn arrivals(&self) -> Arrivals {
            Arrivals::Unordered("it receives nothing")
        }
        fn waiting(&self) -> Waiting {
            Waiting::Polled("it looks and finds nothing")
        }
        fn sending(&self) -> Sending {
            Sending::Streamed("nothing is held, as nothing is sent")
        }

        fn taking(&self) -> Taking {
            Taking::Streamed("nothing is held, as nothing arrives")
        }
        fn send_from(&self, _target: &str, _outgoing: Outgoing<'_>) -> transport::Result<()> {
            Ok(())
        }
    }

    impl Configured for Brokered {
        const SETTINGS: &'static Settings = &Settings::none("brokered");
        const SCHEMES: &'static [&'static str] = &["brokered"];

        fn own_target(_address: &str) -> &str {
            transport::destination::OWN
        }

        fn configured(_address: &str, _settings: &Read) -> transport::Result<Self> {
            Ok(Self)
        }
    }

    /// A technology whose Receive Location waits for datagrams, as UDP's,
    /// syslog's and CoAP's do.
    struct Datagrams;

    impl Transport for Datagrams {
        fn name(&self) -> &'static str {
            "datagrams"
        }
        fn directions(&self) -> Directions {
            Directions::RECEIVE
        }
        fn receive_up_to(&self, _most: usize) -> transport::Result<Vec<Arrived>> {
            Ok(Vec::new())
        }
        fn arrivals(&self) -> Arrivals {
            Arrivals::Unordered("each datagram stands alone")
        }
        fn waiting(&self) -> Waiting {
            Waiting::Waits("it waits for a datagram")
        }
        fn listens_over(&self) -> transport::Carrier {
            transport::Carrier::Udp
        }
        fn sending(&self) -> Sending {
            Sending::Streamed("nothing is held, as nothing is sent")
        }

        fn taking(&self) -> Taking {
            Taking::Streamed("nothing is held, as nothing arrives")
        }
        fn send_from(&self, _target: &str, _outgoing: Outgoing<'_>) -> transport::Result<()> {
            Ok(())
        }
    }

    impl Configured for Datagrams {
        const SETTINGS: &'static Settings = &Settings::none("datagrams");
        const SCHEMES: &'static [&'static str] = &["datagrams"];

        fn configured(_address: &str, _settings: &Read) -> transport::Result<Self> {
            Ok(Self)
        }
    }

    fn at(address: &str) -> ConfiguredLocation {
        ConfiguredLocation {
            connection: None,
            from_party: None,
            external_peer: None,
            name: "Out".to_string(),
            start: true,
            address: address.to_string(),
            secret: None,
            party: None,
            contract: None,
            settings: configure::LocationSettings::default(),
            contract_settings: configure::LocationSettings::default(),
            accept: configure::Accept::default(),
            limits: configure::ReceiveLimits::default(),
            prepare: Vec::new(),
            transform: None,
            promote: None,
            demote: None,
            debatch: None,
            correlation: None,
        }
    }

    #[test]
    fn a_send_names_the_target_its_technology_says() {
        let brokered = LinkedTransport::of::<Brokered>();
        assert_eq!(
            brokered.target(&at("brokered://host:9092")),
            transport::destination::OWN,
            "a broker's Send Location sends to the topic its settings name"
        );
        let tcp = LinkedTransport::of::<TcpTransport>();
        assert_eq!(tcp.target(&at("tcp://host:9000")), "host:9000");
    }

    #[test]
    fn a_receive_location_listens_over_what_its_technology_says() {
        use transport::Carrier;
        let tcp = LinkedTransport::of::<TcpTransport>();
        assert_eq!(tcp.listens(&at("tcp://0.0.0.0:9000")), Some(Carrier::Tcp));
        let datagrams = LinkedTransport::of::<Datagrams>();
        assert_eq!(
            datagrams.listens(&at("datagrams://0.0.0.0:5683")),
            Some(Carrier::Udp),
            "a Location waiting for datagrams is said to listen over UDP, not TCP"
        );
        let brokered = LinkedTransport::of::<Brokered>();
        assert_eq!(
            brokered.listens(&at("brokered://host:9092")),
            None,
            "a Location that goes to look listens on nothing"
        );
        let opened = LinkedTransport::opened_by::<Datagrams>(open::<Datagrams>);
        assert_eq!(
            opened.listens(&at("datagrams://0.0.0.0:5683")),
            Some(Carrier::Udp),
            "built by a test's own open, it still says what it listens over"
        );
    }
}
