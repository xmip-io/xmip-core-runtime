//! The gates' stand-ins the runtime's tests run a node with, and Xmip
//! Storage that fails on demand ([`Failing`]), once: its unit tests and its
//! integration tests (`tests/ledger`) both take them from here. Behind the
//! `test-support` feature, which only a dev-dependency enables, so they are
//! never in a production build.

use std::fmt;
use std::sync::{Arc, Mutex};
use xcore::lock::Locked;

use crate::generation::ReceivedWork;

use context::{IdentityFacts, Verified};
use identity::authenticate::mechanism;
use identity::authenticate::{AuthenticateError, Authenticator};
use identity::authorize::{Attempt, Authorizer, Decision};
use identity::identify::Presented;
use persist::storage::XmipStorage;
use xcore::{Layer, Mechanism};

pub mod authority;
mod drain;
mod failing;
mod lines;
mod published;
mod signed;
mod steps;

pub use authority::Authority;
pub use drain::{Drain, Stall};
pub use failing::{Failing, Interleaved, Operation};
pub use lines::{Lines, LinesUnits};
pub use published::{published, subscription};
pub use signed::{configuration_folder, started, unsigned, write_signed};
pub use steps::steps;

/// A test's Journey written with the Ledger's production metadata rules.
#[must_use]
pub fn journey_record(journey: &journey::XmipJourney) -> persist::storage::XmipJourneyRecord {
    crate::ledger::journey_record(journey)
}

/// `message` with a Journey opened over it, as a Subscription `test` that
/// matched it opens one.
#[must_use]
pub fn work(message: message::XmipMessage) -> ReceivedWork {
    let over = journey::XmipJourneyMessageRef {
        message_id: message.message_id(),
        stream_id: message.sections()[0].stream().id(),
    };
    let id = xcore::XmipJourneyId::new(message.message_id().value() + 1);
    let cause = journey::ChainCause::subscription("test");
    let opening = journey::XmipJourneyOpening::matched(id, cause, over);
    ReceivedWork {
        journey: journey::XmipJourney::open(opening).into(),
        message,
    }
}

/// The next entry of a test's Journey, saying `step`: where the Journey
/// stands with it, and the entry as the Ledger keeps it.
#[must_use]
pub fn entered(
    journey: &journey::XmipJourneyStanding,
    step: journey::XmipJourneyStep,
) -> (
    journey::XmipJourneyStanding,
    persist::storage::XmipJourneyEntryRecord,
) {
    crate::ledger::entered(journey, step)
}

/// Where the Journey `id` stands, as `storage` keeps it.
///
/// # Panics
/// Where it is not there or does not read.
#[must_use]
pub fn standing(
    storage: &dyn XmipStorage,
    id: xcore::XmipJourneyId,
) -> journey::XmipJourneyStanding {
    let kept = storage.read_journey_standing(id).expect("read");
    crate::ledger::standing(&kept.expect("there")).expect("a Journey")
}

/// The unit the runtime's example design, `examples/approval_unit.bpmn`,
/// declares: its process's name as a developer may write one, with quotes,
/// a backslash, backticks, a character beyond ASCII and a line break (open
/// problem 251). The library's tests and the strict unit both name it so.
pub const EXAMPLE_UNIT: &str = "Approval \"unit\" \\ `\u{e9}`\n";

/// Verifies every claim of its mechanism with the verdict it was given.
#[derive(Debug)]
pub struct Always(pub Mechanism, pub Verified);

impl Always {
    /// ADR-0019 clause 7: where nothing was presented, the circumstance is
    /// the transport identity, and is authenticated as that — claimed,
    /// since nothing cryptographic stands behind a loopback connection.
    #[must_use]
    pub fn circumstance() -> Self {
        Self(mechanism::circumstance(), Verified::Claimed)
    }
}

impl Authenticator for Always {
    fn mechanism(&self) -> Mechanism {
        self.0.clone()
    }

    fn verify(&self, _presented: &Presented) -> Result<Verified, AuthenticateError> {
        Ok(self.1)
    }
}

/// Allows what the gates authenticated. The estate's real policies are
/// technologies; this is the smallest thing that is not "nothing
/// configured", which permits nothing.
#[derive(Debug)]
pub struct Open;

impl Authorizer for Open {
    fn name(&self) -> &'static str {
        "open"
    }

    fn layer(&self) -> Layer {
        Layer::Transport
    }

    fn decide(&self, _identity: &IdentityFacts, _attempt: &Attempt) -> Option<Decision> {
        Some(Decision::Allowed)
    }
}

/// What a test's far end answers a send of these bytes.
pub type Answer = Box<dyn Fn(&[u8]) -> transport::Result<()> + Send + Sync>;

/// A Send Location's far end in a test: every Stream it took, in the order
/// it took them, the deduplication key and the fence every send carried,
/// and the answer it gives each send; and, where it holds its delivery
/// back, what is written and not yet let out ([`FarEnd::holding`]).
pub struct FarEnd {
    taken: Arc<Mutex<Vec<Vec<u8>>>>,
    keys: Arc<Mutex<Vec<String>>>,
    fences: Arc<Mutex<Vec<u64>>>,
    receipt: Option<Receipt>,
    answer: Answer,
    prefix: Option<usize>,
    prepared: Option<Arc<Mutex<Vec<Vec<u8>>>>>,
}

/// Observe each Stream with its own deduplication key even for concurrent sends.
pub type Receipt = Box<dyn Fn(&str, &[u8]) + Send + Sync>;

impl fmt::Debug for FarEnd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FarEnd")
            .field("holding", &self.prepared.is_some())
            .finish_non_exhaustive()
    }
}

impl FarEnd {
    /// A far end answering as `answer` says, and what it takes.
    #[must_use]
    pub fn answering(answer: Answer) -> (Self, Arc<Mutex<Vec<Vec<u8>>>>) {
        let taken = Arc::new(Mutex::new(Vec::new()));
        let far = Self {
            taken: Arc::clone(&taken),
            keys: Arc::default(),
            fences: Arc::default(),
            receipt: None,
            answer,
            prefix: None,
            prepared: None,
        };
        (far, taken)
    }

    /// It holds its delivery back (`transport::Transport::holds_back`), as
    /// the file transport does: each send written where no reader of the
    /// far end sees it, in `prepared`, until its Message is kept
    /// (`transport::Outgoing::kept`), then taken — or abandoned, never
    /// taken, where it is not.
    #[must_use]
    pub const fn refusing_after(mut self, bytes: usize) -> Self {
        self.prefix = Some(bytes);
        self
    }

    #[must_use]
    pub fn holding(mut self) -> (Self, Arc<Mutex<Vec<Vec<u8>>>>) {
        let prepared = Arc::new(Mutex::new(Vec::new()));
        self.prepared = Some(Arc::clone(&prepared));
        (self, prepared)
    }

    /// Record the key and payload together at the receiving boundary.
    #[must_use]
    pub fn recording(mut self, receipt: Receipt) -> Self {
        self.receipt = Some(receipt);
        self
    }

    /// The deduplication key of every send it was asked, taken or not, in
    /// the order asked.
    #[must_use]
    pub fn keys(&self) -> Arc<Mutex<Vec<String>>> {
        Arc::clone(&self.keys)
    }

    /// The fence every send it was asked carried, in the order asked; the
    /// same list `fences` where it is given one.
    #[must_use]
    pub fn fences(&self) -> Arc<Mutex<Vec<u64>>> {
        Arc::clone(&self.fences)
    }

    /// It keeps the fences it is asked in `fences`, a list the answer may
    /// read before it answers.
    #[must_use]
    pub fn fencing(mut self, fences: Arc<Mutex<Vec<u64>>>) -> Self {
        self.fences = fences;
        self
    }

    /// The Send Location `name` sending to it.
    #[must_use]
    pub fn at(self, name: &str) -> crate::sending::Sending {
        crate::sending::Sending {
            configured: configure::ConfiguredLocation {
                connection: None,
                name: name.to_string(),
                start: true,
                address: "far-end://".to_string(),
                from_party: None,
                external_peer: None,
                encoding: None,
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
            },
            target: "far-end://".to_string(),
            encoding: None,
            presents: crate::presenting::Presentation::none_by("far-end"),
            transport: Box::new(self),
        }
    }
}

impl transport::Transport for FarEnd {
    fn name(&self) -> &'static str {
        "far-end"
    }

    fn directions(&self) -> transport::Directions {
        transport::Directions::SEND
    }

    fn receive_up_to(&self, _most: usize) -> transport::Result<Vec<transport::Arrived>> {
        Ok(Vec::new())
    }

    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Unordered("it receives nothing")
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Polled("it looks and finds nothing")
    }

    fn sending(&self) -> transport::Sending {
        if self.prefix.is_some() {
            return transport::Sending::Streamed("the peer breaks off after a prefix");
        }
        transport::Sending::Gathered("a test's far end keeps every body it takes whole")
    }

    fn taking(&self) -> transport::Taking {
        transport::Taking::Whole("a test's far end has the whole Message before it says so")
    }

    fn holds_back(&self) -> Option<&'static str> {
        self.prepared
            .as_ref()
            .map(|_| "a test's far end takes what it was written only once it is kept")
    }

    fn send_from(&self, _target: &str, outgoing: transport::Outgoing<'_>) -> transport::Result<()> {
        self.keys
            .locked()
            .push(outgoing.key().unwrap_or_default().to_string());
        self.fences.locked().push(outgoing.fence());
        if let Some(prefix) = self.prefix {
            outgoing.pieces(prefix, |piece| {
                (self.answer)(piece)?;
                Err(transport::TransportError {
                    message: "peer disconnected".into(),
                    retryable: false,
                })
            })?;
        }
        let bytes: &[u8] = &outgoing.gather()?;
        (self.answer)(bytes)?;
        if let Some(record) = &self.receipt {
            record(outgoing.key().unwrap_or_default(), bytes);
        }
        if let Some(prepared) = &self.prepared {
            // Written where no reader sees it, let out once kept: its last step.
            prepared.locked().push(bytes.to_vec());
            let kept = outgoing.kept();
            // Moved, or abandoned, at once: never seen in both or in neither.
            let mut held = prepared.locked();
            if let Some(at) = held.iter().position(|one| one.as_slice() == bytes) {
                held.remove(at);
            }
            drop(held);
            kept?;
            self.taken.locked().push(bytes.to_vec());
            return Ok(());
        }
        self.taken.locked().push(bytes.to_vec());
        Ok(())
    }
}

/// The scope of a node the test cluster does not have
/// (`configure::fixture::TestCluster::absent`): what a test asks of a node
/// no process runs, by a name taken from the cluster and never invented.
#[must_use]
pub fn absent_node() -> String {
    let cluster = configure::fixture::test_cluster();
    format!("{}/node/{}", cluster.scope(), cluster.absent())
}

/// The node budget the default `[tuning]` gives, for a test's Runtime to
/// borrow for the test's length.
#[must_use]
pub fn node_budget() -> &'static crate::budget::NodeBudget {
    Box::leak(Box::new(crate::budget::NodeBudget::of(
        &crate::tuning::Tuning::default(),
    )))
}

/// A send step over `storage` of the test cluster's first node, run by the
/// default `[tuning]`, for a test's Runtime to borrow for the test's
/// length: one that dispatches only where the test runs it.
#[must_use]
pub fn send_step(storage: &Arc<dyn XmipStorage>) -> &'static crate::send_step::SendStep {
    send_step_of(
        storage,
        &configure::fixture::test_cluster().node_scope(0),
        &crate::tuning::Tuning::default(),
    )
}

/// A Work Process step over `storage` of the test cluster's first node,
/// running no Work Process.
#[must_use]
pub fn work_step(storage: &Arc<dyn XmipStorage>) -> &'static crate::work_step::WorkStep {
    let cluster = configure::fixture::test_cluster();
    Box::leak(Box::new(crate::work_step::WorkStep::new(
        (&cluster.scope(), &cluster.node_scope(0)),
        Arc::clone(storage),
        (
            crate::pool::Limits::per_hardware_thread(1, std::time::Duration::from_mins(1)),
            crate::work_step::WORK_SCAN,
        ),
        None,
        Vec::new(),
    )))
}

/// A send step over `storage` of the test cluster's node at `node`
/// (`xmip:///<cluster>/node/<name>`), run as `tuning` says.
#[must_use]
pub fn send_step_of(
    storage: &Arc<dyn XmipStorage>,
    node: &str,
    tuning: &crate::tuning::Tuning,
) -> &'static crate::send_step::SendStep {
    let cluster = configure::fixture::test_cluster().scope();
    Box::leak(Box::new(crate::send_step::SendStep::new(
        (&cluster, node),
        Arc::clone(storage),
        tuning,
        (None, Arc::new(xcore::SystemClock)),
    )))
}
