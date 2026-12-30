//! What arrival asks of a Receive Location: the gate it holds, read from its
//! configuration once, as the node starts.

use std::time::Duration;

use codec::encoding::Encoding;
use configure::{ConfiguredLocation, PartyConfiguration, ReceiveLimits};
use identity::authenticate::{Acceptance, Authenticator};
use receive::IdentityPolicy;

use crate::budget::{Ceiling, Lane};
use crate::sequence::Point;
use crate::tuning::Tuning;

/// What arrival asks of the Receive Location a Stream came in at: its name,
/// the closed set of mechanisms and Parties it accepts (ADR-0019 clause 1)
/// and what it does when the two identity layers disagree (clause 7). Read
/// from the Location's configuration once, as the node starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceiveGate {
    /// The Location's name, what an authorization attempt names.
    pub location: String,
    pub accept: Acceptance,
    pub identity: IdentityPolicy,
    /// Its Receive Port, where it has one.
    pub port: String,
    /// Opened once, external first and shared second.
    pub contracts: super::Contracts,
    /// The sequences its Streams hold a place in end to end: its own by
    /// default, one Stream at a time (`crate::sequence`).
    pub points: Vec<Point>,
    /// The node's ceiling, as it starts; of a node whose `[tuning]` says
    /// nothing until then. A Message above it is large: refused in words
    /// before its sender is told where the Location takes none, and taken
    /// where it does — the ceiling lifted for it — while a step that must
    /// hold one whole still holds it only to this (`crate::arrival`).
    pub ceiling: Ceiling,
    /// The lane its arrivals take: the large lane where it takes large
    /// Messages, it and its Receive Port switched on (open problem 256;
    /// `crate::budget::Lane`), the small lane otherwise.
    pub lane: Lane,
    /// The encoding its text arrives in, where the Location says one: it is
    /// believed before anything the Stream says (`crate::encoding`).
    pub encoding: Option<Encoding>,
    /// How long the receipt of an arrival is kept at least: a record its
    /// source sends again within it is known (`receipts_kept`).
    pub receipts_kept: Duration,
}

impl ReceiveGate {
    /// The gate `configured` declares, each accepted mechanism taken from the
    /// authenticator that verifies it, and each accepted Party by the
    /// identifier the node knows it by among `parties`.
    ///
    /// # Errors
    /// Every accepted mechanism no authenticator in `authenticators`
    /// verifies, and every accepted Party `parties` does not declare, one
    /// sentence each: a Location that accepts what nothing can verify, or
    /// whom nobody is, is refused as the node starts, not at its first
    /// Stream.
    pub fn of(
        configured: &ConfiguredLocation,
        authenticators: &[&dyn Authenticator],
        parties: &[PartyConfiguration],
    ) -> Result<Self, Vec<String>> {
        let mut accept = Acceptance::closed();
        let mut problems = configure::party::accepted_problems(parties, configured);
        for party in configured
            .accept
            .party
            .iter()
            .filter_map(|name| configure::party::named(parties, name))
        {
            accept = accept.from_party(party);
        }

        for name in &configured.accept.mechanism {
            match authenticators
                .iter()
                .map(|authenticator| authenticator.mechanism())
                .find(|mechanism| mechanism.name() == name)
            {
                Some(mechanism) => accept = accept.accepting(&mechanism),
                None => problems.push(format!(
                    "the Receive Location '{}' accepts '{name}', and no authenticator this \
                     node was built with verifies it",
                    configured.name
                )),
            }
        }

        let encoding = configured.text_encoding().unwrap_or_else(|why| {
            problems.push(why);
            None
        });
        if problems.is_empty() {
            Ok(Self {
                encoding,
                location: configured.name.clone(),
                accept,
                identity: IdentityPolicy {
                    minimum: configured.accept.minimum(),
                    ..IdentityPolicy::default()
                },
                port: String::new(),
                contracts: super::Contracts::default(),
                points: vec![Point::receive_location(&configured.name)],
                ceiling: Ceiling::node(&Tuning::default()),
                lane: Lane::Small,
                receipts_kept: configured.limits.receipts_kept(),
            })
        } else {
            Err(problems)
        }
    }

    /// A gate named `location` accepting `accept`, with the default identity
    /// policy and the ceiling of a node whose `[tuning]` says nothing.
    #[must_use]
    pub fn new(location: &str, accept: Acceptance) -> Self {
        Self {
            location: location.to_string(),
            encoding: None,
            accept,
            identity: IdentityPolicy::default(),
            port: String::new(),
            contracts: super::Contracts::default(),
            points: vec![Point::receive_location(location)],
            ceiling: Ceiling::node(&Tuning::default()),
            lane: Lane::Small,
            receipts_kept: ReceiveLimits::DEFAULT_RECEIPTS,
        }
    }

    /// The encoding what comes out of its Preparation Steps is in, where
    /// its configuration says one: UTF-8 after a Character Encoding step,
    /// which reads the text into it.
    pub(crate) fn text_encoding(&self) -> Option<Encoding> {
        if self.contracts.encodes() {
            return Some(Encoding::UTF_8);
        }
        self.encoding
    }

    /// The same gate, taking `minimum` on each layer.
    #[must_use]
    pub const fn taking(mut self, minimum: context::Minimum) -> Self {
        self.identity.minimum = minimum;
        self
    }
}
