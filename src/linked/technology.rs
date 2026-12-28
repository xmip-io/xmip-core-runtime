//! A transport technology linked into the program: its declaration, the
//! schemes a Location is entered with to choose it, where its protocol
//! carries an identity it presents, and the one way a Location builds it
//! (`transport::Configured::open`), given its node and the identity it
//! presents.

use configure::ConfiguredLocation;
use transport::{Carrier, Configured, Frame, Waiting};
use xcore::settings::{Applies, Given, Settings};

use super::{OnNode, Opened};

/// How a Location's transport is built: its address, the side it serves,
/// what its settings table gave, and the node it is built on.
pub type Open = fn(&str, Applies, &[(String, Given)], OnNode<'_>) -> Opened;

/// A transport technology linked into the program: its declaration, the
/// schemes a Location is entered with to choose it, and the one way a
/// Location builds it (`transport::Configured::open`).
pub struct LinkedTransport {
    settings: &'static Settings,
    schemes: &'static [&'static str],
    own_target: fn(&str) -> &str,
    frames: &'static [Frame],
    open: Open,
    listens: Listens,
}

impl std::fmt::Debug for LinkedTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LinkedTransport")
            .field("technology", &self.technology())
            .field("schemes", &self.schemes)
            .finish_non_exhaustive()
    }
}

/// What a Receive Location of a technology, at an address and with its
/// settings, listens over where it waits for what is sent to it, or `None`
/// where it goes to look.
pub type Listens = fn(&str, &[(String, Given)]) -> Option<Carrier>;

impl LinkedTransport {
    /// The technology `T`, as its own declaration and constructor say.
    #[must_use]
    pub fn of<T: Configured + Send + Sync + 'static>() -> Self {
        Self::opened_by::<T>(open::<T>)
    }

    /// The technology `T`, as its own declaration says, built by `open`.
    /// What a Receive Location of it listens over is still what `T` says
    /// of itself, built as the Location is entered.
    #[must_use]
    pub fn opened_by<T: Configured>(open: Open) -> Self {
        Self {
            settings: T::SETTINGS,
            schemes: T::SCHEMES,
            own_target: T::own_target,
            frames: T::FRAMES,
            open,
            listens: listens::<T>,
        }
    }

    /// What every send from `location` names as its target, as its
    /// technology says (`transport::Configured::own_target`): its address in
    /// the technology's own terms, or the empty target, the destination its
    /// settings name, where its address names only the server (ADR-0064,
    /// amendment 2026-11-10).
    #[must_use]
    pub fn target<'a>(&self, location: &'a ConfiguredLocation) -> &'a str {
        (self.own_target)(&location.address)
    }

    /// The schemes a Location's address is entered with to choose it.
    #[must_use]
    pub const fn schemes(&self) -> &'static [&'static str] {
        self.schemes
    }

    /// Whether `location`'s address chooses this technology: the scheme it
    /// is entered with ([`ConfiguredLocation::scheme`]) is one it declares.
    #[must_use]
    pub fn chosen_by(&self, location: &ConfiguredLocation) -> bool {
        self.schemes.contains(&location.scheme().as_str())
    }

    /// Its module name.
    #[must_use]
    pub const fn technology(&self) -> &'static str {
        self.settings.technology
    }

    /// Where its protocol carries a Party's or Xmip's own identity
    /// (`transport::Configured::FRAMES`).
    #[must_use]
    pub const fn frames(&self) -> &'static [Frame] {
        self.frames
    }

    /// The settings it declares.
    #[must_use]
    pub const fn settings(&self) -> &'static Settings {
        self.settings
    }

    /// Build it for `location`, on `side`, on the node `on`.
    ///
    /// # Errors
    /// What the technology refuses of the Location's address or settings,
    /// of returning what the node held before it last stopped, or of the
    /// guard: a Location terminating TLS on a node with no `receive`
    /// certificate.
    pub fn open(&self, location: &ConfiguredLocation, side: Applies, on: OnNode<'_>) -> Opened {
        (self.open)(&location.address, side, &location.settings.given(), on)
    }

    /// What a Receive Location of it at `location` listens over, where it
    /// waits for what is sent to it rather than going to look, as the
    /// technology says of itself (`transport::Waiting`,
    /// `transport::Transport::listens_over`): what an environment opens its
    /// firewall for, TCP or UDP. `None` where it goes to look. One it
    /// refuses to build is said to listen over TCP, so nothing a
    /// configuration might listen on goes unsaid.
    #[must_use]
    pub fn listens(&self, location: &ConfiguredLocation) -> Option<Carrier> {
        (self.listens)(&location.address, &location.settings.given())
    }
}

/// What `T`, built for a Receive Location at `address`, listens over: TCP
/// where it refuses to be built, so nothing a configuration might listen on
/// goes unsaid.
fn listens<T: Configured>(address: &str, given: &[(String, Given)]) -> Option<Carrier> {
    T::open(address, Applies::Receive, given).map_or(Some(Carrier::Tcp), |built| {
        matches!(built.waiting(), Waiting::Waits(_)).then(|| built.listens_over())
    })
}

/// `T` built from a Location and given its node ([`built_on`]); public so a
/// test's [`Open`] can wrap it, as the running tests count what a node builds.
///
/// # Errors
/// What the technology refuses of the Location, its node, guard, identity or listener.
pub fn open<T: Configured + Send + Sync + 'static>(
    address: &str,
    side: Applies,
    given: &[(String, Given)],
    on: OnNode<'_>,
) -> Opened {
    let built = T::open(address, side, given)?;
    Ok(Box::new(built_on(built, side, on)?))
}

/// `built` on `side`, given all [`OnNode`] holds, and a Receive Location's
/// listener (`Configured::listening`; *Bind at open*); public for a test's
/// [`Open`]. The Location's own secret goes out by the presenters of the
/// forms the technology, as its settings built it, names for it
/// (`transport::Configured::own`): Kafka's `sasl`, HTTP's `Basic`.
///
/// # Errors
/// What the technology refuses of its node, guard, identity or listener,
/// and a Location's own secret going out in forms no linked presenter
/// presents in.
pub fn built_on<T: Configured>(
    built: T,
    side: Applies,
    (node, guard, pins, sharing, (presenting, presenters), turn, clock, location): OnNode<'_>,
) -> transport::Result<T> {
    let built = built
        .with_publications(sharing.publications())
        .on_node(node)?
        .at_location(location)
        .pinned_by(pins)
        .shared_by(sharing)
        .turning_within(turn)
        .timed_by(clock)
        .guarded_by(guard)?;
    if side == Applies::Receive {
        let party = presenting
            .as_ref()
            .is_some_and(|identity| matches!(identity.whose(), transport::Whose::Party(_)));
        if party && !built.waiting().polled() {
            return Err(transport::TransportError::permanent(
                "a listener accepts callers through accept.party, it cannot present a polling Party",
            ));
        }
        built.listening()?;
    }
    let Some(presenting) = presenting else {
        return Ok(built);
    };
    let presenting = presenting.own_in(&built.own(), presenters)?;
    built.presenting(presenting)
}
