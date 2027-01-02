//! The arrival path: what a Host Service does with a Stream that turns up.
//!
//! **Not an entity.** A Xmip Service, a Host Service and a Work Process each
//! have identity, lifecycle and configuration. This has none of them — nobody
//! authors one, nothing has one, and there is never more than one of it. It is
//! behavior, and it lives here because the Host Service is what executes it.
//!
//! A Stream gets in three ways — something pushes it, Xmip is watching and it
//! appears, or a timer fires and Xmip goes and fetches it. All three are
//! arrivals, and the same gates run over all three. Only the first has a caller
//! to answer to, which is why `Arriving` travels with the Stream: an identity
//! with nobody to have passed it had better be inferred.
//!
//! ```text
//! ReceivedStream          bytes, how it got here, and whatever was observed
//!   -> identify           the claim read off the connection
//!   -> authenticate       against the Receive Location's closed set
//!   -> authorize          may this proven identity post here
//!   -> Ledger             the Xmip Stream, written in chunks
//!   -> identify           again, by its content this time
//!   -> authenticate       what the content claims, against the same closed set
//!   -> authorize          alignment settled here, never by preferring a layer
//!   -> IdentityFacts      both layers recorded, and on the Xmip Stream
//!   -> Message            created only once every gate has passed
//!   -> Contracts          Receive Location, then its Receive Port
//!   -> Promoted           the names the filters use, each compiled once
//!   -> Journey            a Journey exists only now, not before
//!   -> publish            every Subscription asked, declines kept
//!   -> Dispatch           routed, or unroutable: the Dead Message Queue
//! ```
//!
//! Departure is the mirror half and lives in [`crate::departure`]. What both
//! halves are wired up with is in [`crate::message_path`].
//!
//! Receive steps are opened when the node starts. The Location's content
//! steps precede its Port's. Only the resulting Message reaches routing.
//!
//! **A step that must hold the Message whole holds it only up to the
//! Location's ceiling** (`ReceiveGate::ceiling`, the node's `[tuning]
//! whole_chunks`, else its byte budget; the owner, 2026-12-02: *I thought
//! we solved larger messages than available memory. Streams, read in chunks
//! and storage*). The kept Stream is read whole to that and no further
//! (`stream::XmipStream::whole_within`): a message identifier reading its
//! envelope that asks for it whole above the ceiling is refused, and the
//! arrival with it, in words, before its sender is told.
//!
//! **A Message over the ceiling is large, and only a Location that takes
//! large Messages takes one** (open problem 256; the owner, 2026-12-02:
//! *What if we would have a switch, like Allow Large Message. Such a switch
//! would allow large messages*). A Location that takes none reads no more
//! of one than its ceiling and a byte, leaves the rest unread and refuses
//! it in words before its sender is told, whatever its steps; one
//! that takes them keeps it whole, a chunk at a time, the ceiling lifted
//! for it. Routing reads of it only what it carries beside its content: a
//! path into its content is left unread, and why
//! (`route::Gathering::promote_large`), so a Subscription naming one
//! declines it in those words; and it is sent only to a destination that
//! takes large Messages ([`Runtime::route`]). Matched by nothing, it is a
//! Dead Message saying why.

use context::property::PEER_ADDRESS;
use context::{IdentityFacts, UncheckedClaim};
use identity::authenticate::authenticate;
use identity::authenticate::mechanism;
use identity::authorize::{Action, Attempt, authorize};
use identity::identify::{IdentifyError, Presented, identify_transport};
use message::{XmipMessage, XmipMessageSection};
use receive::ReceivedStream;
use route::{Dispatch, Promoted};
use stream::XmipStream;
use xcore::{SectionId, XmipMessageId, XmipStreamId};

use crate::message_path::Runtime;
use crate::outcome::{Arrived, Refused};
use crate::receiving::ReceiveGate;

mod claim;
mod debatch;
pub use debatch::Staged;
mod format;
mod identity_context;
mod stream_identity;
use stream_identity::settle_stream_identity;
mod kept;
mod propagated;

use claim::{seen_from, unchecked_claim};
use identity_context::{of_message, with_sender};
use kept::{keep, unreadable};
use propagated::{media_type, proofs, propagated};

/// Drive one arrival from bytes to a dispatch.
///
/// ADR-0013's lifecycle, in its order, with nothing folded together:
///
/// ```text
/// Incoming Stream
///     -> Transport identification
///     -> Transport authentication
///     -> Transport authorization
///     -> The Xmip Stream into the Ledger, in chunks
///     -> Optional identification by its content
///     -> Optional authentication
///     -> Optional authorization
///     -> Message creation
///     -> Default promotion
///     -> Journey creation
/// ```
///
/// The break in the middle is the guarantee. Transport security is mandatory
/// and finishes before Message creation, so **Xmip never parses content from an
/// unauthorized sender** — and the type system carries that rather than the
/// comment, because the transport gate is handed a
/// [`StreamArrival`](identity::identify::StreamArrival) and only the content's
/// gate is handed the Xmip Stream, and neither a [`XmipMessage`].
#[must_use]
pub fn arrive(runtime: &Runtime<'_>, gate: &ReceiveGate, received: ReceivedStream) -> Arrived {
    arriving(runtime, gate, received, None, None, &mut None)
}

pub(crate) fn arriving(
    runtime: &Runtime<'_>,
    gate: &ReceiveGate,
    mut received: ReceivedStream,
    pickup: Option<&crate::pickup::Pickup>,
    reserved: Option<XmipMessageId>,
    source: &mut Option<crate::message_path::Source>,
) -> Arrived {
    let now = runtime.clock.unix_timestamp_nanos();

    // -- Transport identification ------------------------------------------
    //
    // Reading a claim off the connection belongs to a module rather than to
    // whatever transport happened to accept it. It reads everything the
    // transport observed and every text header, under the names it wrote.
    let arrival = received.arrival();

    let claims = match identify_transport(runtime.transport_identifiers, &arrival) {
        Ok(claims) => claims,
        Err(IdentifyError { message }) => {
            return Arrived::Refused {
                reason: Refused::Identification(message),
            };
        }
    };

    // ADR-0019 clause 7. A Party drop folder is not an absence of identity,
    // and neither is a schedule: where nothing identified anything, the
    // circumstance *is* the transport identity and is authenticated as that —
    // inferred, weakly, and on the record.
    //
    // One claim is authenticated per layer. Every other one an arrival
    // presented is recorded as claimed and goes no further: nothing checked
    // it, so nothing may authorize on it (ADR-0019, amendment 2026-10-30).
    //
    // What the transport presented itself is recorded as claimed beside a
    // claim identified, and is the claim where none was. Nothing after the
    // gates reads it again, so it is taken, not copied. A circumstance is
    // where the Stream came from, recorded without what may be a secret.
    let peer = arrival.property(PEER_ADDRESS).map(str::to_string);
    let place =
        (claims.is_empty() && received.presented.is_none()).then(|| arrival.recorded_source());
    let withheld = proofs(&received, &claims);
    let mut claims = claims.into_iter();
    let (identified, beside) = match claims.next() {
        Some(identified) => (Some(identified), received.presented.take()),
        None => (received.presented.take(), None),
    };
    let unchecked: Vec<UncheckedClaim> = claims.chain(beside).map(unchecked_claim).collect();
    let presented = identified.unwrap_or_else(|| {
        let place = place.unwrap_or_default();
        Presented::inferred(mechanism::circumstance(), place.clone()).with_evidence("source", place)
    });
    let presented = seen_from(presented, peer);

    // -- Transport authentication ------------------------------------------
    let transport = match authenticate(
        &gate.accept,
        runtime.authenticators,
        runtime.parties,
        &presented,
    ) {
        // The time travels with the identity. Everything downstream reads a
        // record of what was concluded now, and needs to know when now was.
        Ok(identity) => identity.at(now),
        Err(refusal) => {
            return Arrived::Refused {
                reason: Refused::Authentication(refusal, Box::new(presented.without_proof())),
            };
        }
    };

    // -- Transport authorization -------------------------------------------
    //
    // A Stream that authenticated is not yet anything: it still has to be
    // permitted to post here, and an unconfigured Receive Location permits
    // nothing. Alignment is vacuous while there is one layer, and is evaluated
    // again below once there may be two.
    let transport_facts =
        IdentityFacts::evaluate(gate.identity.alignment, transport, None).with_unchecked(unchecked);

    let permitted = authorize(
        runtime.policies,
        &transport_facts,
        &Attempt::new(Action::Receive, &gate.location, now),
        gate.identity.on_misalignment,
        gate.identity.minimum,
    );

    if !permitted.allowed() {
        return Arrived::Refused {
            reason: Refused::Authorization(permitted),
        };
    }

    // -- The Stream into the Ledger, in chunks -----------------------------
    //
    // Only now, as the far end streams it: a refusal above reads and keeps
    // nothing (`runtime-model.md` section 5). What follows holds it as kept,
    // and a step that must hold it whole holds it only up to the Location's
    // ceiling: above it, the Stream is never read whole (`unreadable`), and
    // a Location that takes no large Messages reads no further (`keep`).
    let stream_id = XmipStreamId::new(runtime.ids.next_u128());
    let (original, received_bytes, digest) = match keep(
        runtime,
        gate,
        (stream_id, &mut received.body),
        source.as_ref(),
    ) {
        Ok(kept) => kept,
        Err(arrived) => return *arrived,
    };
    if let Some(record) = source {
        record.received(digest);
    }
    let (id, incoming) =
        match gate
            .contracts
            .prepare(runtime, original, source.as_ref(), gate.ceiling)
        {
            Ok(((id, prepared), head)) => {
                // The incoming stream: what arrived, prepared, with its context
                // properties. It is no Xmip Stream until every gate has passed it. What a Preparation Step made
                // is not of the type that arrived.
                let context = propagated(&received, &withheld);
                let media = media_type(&context);
                let encoding =
                    crate::encoding::arrived(gate.text_encoding(), &head, media.as_deref());
                let media = media.filter(|_| id == stream_id);
                let incoming = prepared
                    .of_type(media)
                    .written_in(encoding)
                    .with_context(context);
                (id, incoming)
            }
            Err(failed) => return *failed,
        };

    // -- Identification, authentication, authorization by the content ------
    //
    // *Optional* in the lifecycle means configuration decides whether there is
    // anything to read, not that the gate is skipped. With no stream
    // identifiers configured the answer is "nothing was claimed", which is a
    // fact rather than an omission — and the degenerate case in ADR-0019
    // clause 7 then makes the transport identity authoritative for both
    // questions.
    let facts = match settle_stream_identity(runtime, gate, transport_facts, &incoming, now) {
        Ok(settled) => settled,
        Err(reason) => return unreadable(gate, &incoming).unwrap_or(Arrived::Refused { reason }),
    };
    // The Xmip Stream, made whole here and never changed after: the bytes, the
    // context properties of the incoming stream and the Party it came from.
    // One a Preparation Step made names the one that arrived.
    let sender = with_sender(incoming.context(), (received.arriving, now), &facts);
    let previous = (id != stream_id).then_some(stream_id);
    let stream = XmipStream::of(id, previous, incoming.with_context(sender));

    // -- Message creation ---------------------------------------------------
    //
    // Only now: every gate is the stream's, and a Xmip Message is in Xmip.
    // A clone shares the content: what a gate could not read is asked of it.
    let kept = stream.clone();
    let context = of_message(&stream);
    let section =
        XmipMessageSection::new(SectionId::new(runtime.ids.next_u128()), None, stream, None);
    let message_id = reserved.unwrap_or_else(|| XmipMessageId::new(runtime.ids.next_u128()));
    let message = XmipMessage::received(message_id, vec![section], context, runtime.treatment);
    if let Some(record) = source {
        record.scope(runtime.work.cluster(), gate, facts.accountable().party_id);
    }

    if let Err(reason) = format::check(&message) {
        return unreadable(gate, &kept).unwrap_or(Arrived::Refused { reason });
    }

    if let Some(debatching) = gate.contracts.debatching() {
        if let Some(pickup) = pickup
            && let Some(records) = debatching.delimited()
            && debatch::streamed(runtime, gate, &message)
        {
            return debatch::through(
                runtime,
                pickup,
                gate,
                records,
                (&message, received_bytes),
                &facts,
                source.as_ref(),
            );
        }
        return debatch::receive(runtime, gate, debatching, &message, received_bytes, &facts);
    }
    // What the steps parsed is held until the routing has read it.
    let (message, _forms) =
        match gate
            .contracts
            .process(runtime, message, source.as_ref(), gate.ceiling)
        {
            Ok(done) => done,
            Err(failed) => return unreadable(gate, &kept).unwrap_or(*failed),
        };
    routed(runtime, gate, message, received_bytes, facts)
}

fn routed(
    runtime: &Runtime<'_>,
    gate: &ReceiveGate,
    message: XmipMessage,
    received_bytes: u64,
    facts: IdentityFacts,
) -> Arrived {
    let payload = &message.sections()[0].stream();
    let length = payload.length();

    // Before the Journey, where ADR-0013 puts default promotion: a filter that
    // cannot be read refuses the Message rather than declining it. A large
    // Message, over the ceiling at a Location that takes them, is never read
    // whole: what only a whole read gives is left unread, and why.
    let large_message = length > gate.ceiling.bytes();
    let promoted = match promoted(runtime, &message, large_message) {
        Ok(promoted) => promoted,
        Err(reason) => return unreadable(gate, payload).unwrap_or(Arrived::Refused { reason }),
    };
    // A gate that took a failed read for nothing still routes on nothing.
    if let Some(failed) = unreadable(gate, payload) {
        return failed;
    }

    // No Journey is created here: a Subscription that matches makes one, as the
    // Message is published (`crate::ledger::publish`).
    let routing = runtime.route(&promoted, length);

    match routing.dispatch() {
        Dispatch::Routed(_) => Arrived::Routed {
            received_bytes,
            message,
            facts,
            routing,
            promoted,
        },
        Dispatch::Unroutable => Arrived::Unroutable {
            received_bytes,
            message,
            facts,
            routing,
            promoted,
        },
    }
}

/// What routing reads: every name the Subscriptions' filters use, compiled
/// once when the Runtime was built (`Runtime::gathering`) and read here
/// through the route technology its prefix names. A `Null` is absent and
/// bytes are refused, bare or prefixed (ADR-0046, amended 2026-09-24). Of a
/// `large` Message, nothing that would hold its content whole is read
/// (`route::Gathering::promote_large`; open problem 256).
fn promoted(
    runtime: &Runtime<'_>,
    message: &XmipMessage,
    large: bool,
) -> Result<Promoted, Refused> {
    let gathering = runtime.gathering;
    if large {
        gathering.promote_large(message)
    } else {
        gathering.promote(message)
    }
    .map_err(Refused::Promotion)
}

#[cfg(test)]
mod tests {
    mod conversion;
    mod parsed_once;
    use super::*;
    use crate::fixture::{Always, Open};
    use std::assert_matches;
    use xcore::Layer;
    use xcore::mechanism::stand_in;

    // The spine end to end, so the departure half is exercised from here rather
    // than in isolation: what a Message departs with is decided by what it
    // arrived with, and a test that stubbed the join would not catch the case
    // that matters.
    use crate::departure::{Departed, Progress, depart_to, said};
    use crate::message_path::Runtime;
    use crate::parties::Parties;
    use crate::presenting::{Presentation, Shown};
    use crate::receiving::ReceiveGate;
    use crate::sending::{Sending, Sends};
    use configure::presenting::{Holder, Presents};
    use context::property::{ARRIVING, PARTY, claim};
    use context::{Minimum, Required, Verified};
    use expression::Expression;
    use identity::authenticate::{Acceptance, Authenticator, Refusal};
    use identity::authorize::Authorizer;
    use identity::identify::{StreamArrival, TransportIdentifier, XmipStreamIdentifier};
    use message::XmipMessageTreatment;
    use party::{Identity, Party, PartyKind};
    use route::{Gathering, Subscriber, Subscription, publish};
    use send::SendLevel;
    use std::io::Read;
    use std::sync::atomic::{AtomicU64, Ordering};
    use transport::{Arrived as Delivered, Directions, Transport, TransportError};
    use xcore::{Clock, Established, IdGenerator, Mechanism, PartyId};

    fn filter(text: &str) -> Expression {
        Expression::parse(text).expect("compiles")
    }

    /// What the Context keeps under `key` is `text`, the filter most of
    /// these tests route on.
    fn equals(key: &str, text: &str) -> Expression {
        let name = expression::context_name(key);
        filter(&format!("{name} == \"{text}\""))
    }

    /// A clock that does not move. A test asserting on freshness needs the
    /// gap between two moments to be the one it chose.
    struct Fixed(i128);

    impl Clock for Fixed {
        fn unix_timestamp_nanos(&self) -> i128 {
            self.0
        }
    }

    const CONTRACT_NODE: &str = "[service]\nname='n'\ncluster_name='c'\nnode_name='d'\n\
        [[receive_locations]]\nname='party-x'\naddress='file:///orders'";
    const SECOND: i128 = 1_000_000_000;
    const NOW: i128 = 1_700_000_000 * SECOND;

    #[derive(Default)]
    struct Counter(AtomicU64);

    impl IdGenerator for Counter {
        fn next_u128(&self) -> u128 {
            u128::from(self.0.fetch_add(1, Ordering::Relaxed) + 1)
        }
    }

    /// Reads a named transport property. The real ones are modules; this is the
    /// smallest thing that is genuinely the first gate rather than a transport
    /// having already decided.
    struct ReadsProperty(Mechanism, &'static str);

    impl TransportIdentifier for ReadsProperty {
        fn mechanism(&self) -> Mechanism {
            self.0.clone()
        }

        fn identify(
            &self,
            arrival: &StreamArrival<'_>,
        ) -> Result<Option<Presented>, IdentifyError> {
            Ok(arrival
                .property(self.1)
                .map(|value| Presented::passed(self.0.clone(), value)))
        }
    }

    /// Reads ISA06 out of an X12 interchange. Names a Party and proves nothing,
    /// which is the point of running it as a separate gate.
    struct ReadsInterchange;

    impl XmipStreamIdentifier for ReadsInterchange {
        fn mechanism(&self) -> Mechanism {
            stand_in::edi_x12_interchange()
        }

        fn identify(
            &self,
            stream: &stream::BaseStream,
        ) -> Result<Option<Presented>, IdentifyError> {
            let bytes = stream.load()?;
            let text = str::from_utf8(bytes).map_err(|why| IdentifyError {
                message: format!("the interchange envelope is not text: {why}"),
            })?;

            Ok(text.split('*').nth(6).map(|value| {
                Presented::detected(stand_in::edi_x12_interchange(), format!("ISA06={value}"))
            }))
        }
    }

    /// A transport that sends, or fails as told: the smallest thing that is
    /// a Send Location's transport rather than the runtime deciding.
    struct Recording {
        fail: Option<(bool, &'static str)>,
    }

    impl Recording {
        const fn ok() -> Self {
            Self { fail: None }
        }

        const fn failing(retryable: bool, why: &'static str) -> Self {
            Self {
                fail: Some((retryable, why)),
            }
        }
    }

    impl Transport for Recording {
        fn name(&self) -> &'static str {
            "recording"
        }

        fn directions(&self) -> Directions {
            Directions::SEND
        }

        fn receive_up_to(&self, _most: usize) -> transport::Result<Vec<Delivered>> {
            Ok(Vec::new())
        }

        fn arrivals(&self) -> transport::Arrivals {
            transport::Arrivals::Unordered("it receives nothing")
        }

        fn waiting(&self) -> transport::Waiting {
            transport::Waiting::Polled("it looks and finds nothing")
        }

        fn sending(&self) -> transport::Sending {
            transport::Sending::Streamed("it reads nothing of what it is sent")
        }

        fn taking(&self) -> transport::Taking {
            transport::Taking::Streamed("nothing is held, as it finds nothing")
        }

        fn send_from(
            &self,
            _target: &str,
            _outgoing: transport::Outgoing<'_>,
        ) -> transport::Result<()> {
            match self.fail {
                Some((retryable, message)) => Err(TransportError {
                    message: message.to_string(),
                    retryable,
                }),
                None => Ok(()),
            }
        }
    }

    /// One Send Port, Billing, whose Port names the Party Xmip presents as
    /// itself, its SSH key, as the node resolved it starting.
    fn sends(transport: Recording) -> Sends {
        let configured = configure::ConfiguredLocation {
            connection: None,
            from_party: None,
            external_peer: None,
            encoding: None,
            name: "Billing".to_string(),
            start: true,
            address: "sftp://billing.example/in".to_string(),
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
        };
        Sends {
            locations: vec![Sending {
                target: configured.address.clone(),
                encoding: None,
                configured,
                presents: Presentation {
                    presents: Presents {
                        holder: Holder::Party("xmip".to_string()),
                        level: SendLevel::Port,
                        at: "Billing".to_string(),
                    },
                    identities: vec![Shown {
                        mechanism: "ssh-key".to_string(),
                        value: "SHA256:xmip-outbound".to_string(),
                        secret: "xmip".to_string(),
                    }],
                    unpresented: None,
                },
                transport: Box::new(transport),
            }],
            ..Sends::default()
        }
    }

    fn xmip_itself() -> Party {
        Party::new(PartyId::new(8), PartyKind::Service, "xmip").with(Identity::sending(
            mechanism::ssh_key(),
            "SHA256:xmip-outbound",
            xcore::SecretName::new("xmip").expect("a name"),
        ))
    }

    fn party_x() -> Party {
        Party::new(PartyId::new(7), PartyKind::Organization, "party-x").with(Identity::receiving(
            mechanism::mutual_tls(),
            "CN=party-x.example",
        ))
    }

    fn arriving() -> ReceivedStream {
        ReceivedStream::new(&b"<order/>"[..], "https://xmip.example/in/party-x").presenting(
            Presented::passed(mechanism::mutual_tls(), "CN=party-x.example"),
        )
    }

    fn subscribed_to_party_x() -> Vec<Subscription> {
        vec![Subscription::new(
            "billing",
            Subscriber::SendPort("Billing".to_string()),
            equals(PARTY, &PartyId::new(7).to_string()),
        )]
    }

    fn registry() -> Parties {
        Parties(vec![party_x(), xmip_itself()])
    }

    fn location() -> ReceiveGate {
        ReceiveGate::new(
            "party-x",
            Acceptance::closed().accepting(&mechanism::mutual_tls()),
        )
    }

    fn runtime<'a>(
        ids: &'a Counter,
        authenticators: &'a [&'a dyn Authenticator],
        parties: &'a Parties,
        subscriptions: &'a [Subscription],
        sends: &'a Sends,
        policies: &'a [&'a dyn Authorizer],
        clock: &'a dyn Clock,
    ) -> Runtime<'a> {
        Runtime {
            ids,
            authenticators,
            parties,
            subscriptions,
            // Leaked: a test's Runtime borrows it for the test's length.
            gathering: Box::leak(Box::new(Gathering::of(&[], subscriptions))),
            treatment: XmipMessageTreatment::default(),
            sends,
            send: crate::fixture::send_step(crate::ledger::in_memory()),
            work: crate::fixture::work_step(crate::ledger::in_memory()),
            budget: crate::fixture::node_budget(),
            transport_identifiers: &[],
            stream_identifiers: &[],
            policies,
            clock,
            storage: crate::ledger::in_memory(),
            chunk: crate::ledger::CHUNK,
            origin: Box::leak(Box::new(xaudit::origin::Origin::here("arrival"))),
        }
    }

    /// One pass of `message` to every destination `routing` matched: what the
    /// send step's first pass does for each Message.
    fn depart(
        runtime: &Runtime<'_>,
        message: &XmipMessage,
        facts: &IdentityFacts,
        routing: &route::Routing,
    ) -> Vec<Departed> {
        let work = &crate::fixture::work(message.clone());
        routing
            .destinations()
            .into_iter()
            .flat_map(|to| {
                depart_to(
                    runtime,
                    work,
                    facts,
                    to,
                    (&mut Progress::default(), &|| true, &|| Ok(())),
                )
            })
            .collect()
    }

    #[test]
    fn the_headers_a_transport_handed_over_are_in_the_message_context() {
        // ADR-0046, amendment 2026-09-25, later: written once, at arrival,
        // under the name each travels by.
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_to_party_x();
        let sends = sends(Recording::ok());
        let channel = xcore::ScalarValue::Text("web".into());

        let arrived = arrive(
            &runtime(
                &ids,
                &authenticators,
                &parties,
                &subscriptions,
                &sends,
                &open,
                &clock,
            ),
            &location(),
            arriving().with_header("http", "X-Channel", channel.clone()),
        );

        let Arrived::Routed { message, .. } = arrived else {
            panic!("expected a route, got {arrived:?}");
        };
        assert_eq!(
            message.context().get("http.header.x-channel"),
            Some(&channel)
        );
    }

    #[test]
    fn a_xmip_stream_carries_what_was_observed_and_the_party_and_its_message_keeps_it() {
        // ADR-0003, amendment 2026-12-29.
        use context::property::{ARRIVING, FILE_NAME, PARTY, SOURCE_URI, claim};
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_to_party_x();
        let sends = sends(Recording::ok());

        let arrived = arrive(
            &runtime(
                &ids,
                &authenticators,
                &parties,
                &subscriptions,
                &sends,
                &open,
                &clock,
            ),
            &location(),
            arriving()
                .with_property(FILE_NAME, "order-1001.edi")
                .with_property(PEER_ADDRESS, "192.0.2.10:4711"),
        );

        let Arrived::Routed { message, facts, .. } = arrived else {
            panic!("expected a route, got {arrived:?}");
        };
        let context = message.context();
        assert_eq!(
            context.get(FILE_NAME),
            Some(&xcore::ScalarValue::Text("order-1001.edi".into()))
        );
        let stream = message.sections()[0].stream().context();
        for name in [
            FILE_NAME,
            PEER_ADDRESS,
            SOURCE_URI,
            ARRIVING,
            PARTY,
            claim(Layer::Transport).identity,
            claim(Layer::Transport).verified,
        ] {
            assert!(stream.contains_key(name), "{name} is the Xmip Stream's");
        }
        let party = facts.accountable().party_id.expect("a Party");
        assert_eq!(
            stream.get(PARTY),
            Some(&xcore::ScalarValue::Text(party.to_string().into()))
        );
        for (name, value) in stream.iter() {
            assert_eq!(
                context.get(name),
                Some(value),
                "{name} is the Xmip Message's"
            );
        }
        // What proved the identity said nothing of an address: the peer the
        // transport observed is its evidence, which a network rule reads.
        let peer = (PEER_ADDRESS.to_string(), "192.0.2.10:4711".to_string());
        assert_eq!(facts.accountable().evidence, [peer]);
    }

    #[test]
    fn debatch_streams_above_the_ceiling_and_cleans_up_every_record_on_refusal() {
        use crate::budget::{Ceiling, Lane};
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let auth: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow: [&dyn Authorizer; 1] = [&Open];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_to_party_x();
        let sends = sends(Recording::ok());
        let mut engine = runtime(
            &ids,
            &auth,
            &parties,
            &subscriptions,
            &sends,
            &allow,
            &clock,
        );
        engine.chunk = 2;
        let doc = configure::parse_toml(CONTRACT_NODE).expect("node");
        let app = configure::parse_application(
            r#"
name="Shop"
[[receive_ports]]
name="Orders"
debatch="Orders"
contract="regex"
contract_settings={reference="^OK$"}
[[receive_locations]]
name="party-x"
receive_port="Orders"
depth="context"
[[debatches]]
name="Orders"
module="xmip"
unit="Debatch"
settings={delimiter="<>",max_records=100,max_record_bytes=4}
"#,
        )
        .expect("design");
        let mut gate = ReceiveGate {
            lane: Lane::Large,
            ceiling: Ceiling::of(4),
            ..location()
        };
        gate.contracts = crate::receiving::Contracts::open(
            (&doc.receive_locations[0], configure::step::Steps::default()),
            app.receive_levels("party-x")
                .map(|levels| (levels, configure::step::Steps::of_application(&app))),
            gate.lane,
            &crate::linked::Linked {
                contracts: &[&contract_regex::RegexContractFactory],
                ..Default::default()
            },
        )
        .expect("opened");
        let run = |text: &str| {
            arrive(
                &engine,
                &gate,
                ReceivedStream::new(
                    std::io::Cursor::new(text.as_bytes().to_vec()),
                    "https://xmip.example/in/party-x",
                )
                .presenting(Presented::passed(
                    mechanism::mutual_tls(),
                    "CN=party-x.example",
                )),
            )
        };
        let bad = run("OK<>12345<>OK<>BAD");
        let Arrived::Refused {
            reason: Refused::Contract(detail),
        } = bad
        else {
            panic!("{bad:?}")
        };
        assert!(
            detail.contains("record 2") && detail.contains("record 4"),
            "{detail}"
        );
        let kept = || {
            (1..=ids.0.load(Ordering::Relaxed))
                .filter(|&n| {
                    engine
                        .storage
                        .read_stream(XmipStreamId::new(u128::from(n)))
                        .expect("read")
                        .is_some()
                })
                .count()
        };
        assert_eq!(kept(), 1, "only the original Stream survives refusal");
        let good = run(&"OK<>".repeat(100));
        let Arrived::Debatched { children, .. } = &good else {
            panic!("{good:?}")
        };
        assert_eq!(children.len(), 100);
        assert_eq!(kept(), 102, "two originals and a hundred private children");
        drop(good);
        assert_eq!(kept(), 2, "abandoning a planned batch frees its children");
        let budget = &engine.budget.batches;
        assert_eq!(budget.held(), 0);
        let room = size_of::<Arrived>() as u64 * 3;
        let other = budget.hold(budget.most() - room).expect("other batch");
        let failed = run(&"OK<>".repeat(100));
        assert!(matches!(failed,Arrived::Failed{reason} if reason.contains("Debatch metadata")));
        assert_eq!(kept(), 3, "only the original remains after memory refusal");
        assert_eq!(budget.held(), budget.most() - room);
        drop(other);
        gate.ceiling = Ceiling::of(1024);
        for (setting, expected) in [(None, 5), (Some(false), 5), (Some(true), 0)] {
            let tuned = crate::budget::NodeBudget::of(&crate::tuning::Tuning {
                debatch_persist: setting,
                ..Default::default()
            });
            let engine = Runtime {
                budget: &tuned,
                ..engine
            };
            let result = arrive(
                &engine,
                &gate,
                ReceivedStream::new(
                    std::io::Cursor::new(b"OK<>OK<>OK<>OK<>OK".to_vec()),
                    "https://xmip.example/in/party-x",
                )
                .presenting(Presented::passed(
                    mechanism::mutual_tls(),
                    "CN=party-x.example",
                )),
            );
            let Arrived::Debatched {
                staged, children, ..
            } = result
            else {
                panic!("{result:?}")
            };
            assert_eq!(staged.inline().expect("children").len(), expected);
            assert_eq!(children.len(), 5);
            for id in staged.ids() {
                assert_eq!(
                    engine
                        .storage
                        .read_stream(XmipStreamId::new(id))
                        .expect("read")
                        .is_some(),
                    expected == 0
                );
            }
        }

        let configured = subscriptions
            .iter()
            .cloned()
            .map(crate::configured_subscription::ConfiguredSubscription::unfiled)
            .collect();
        let pickup = crate::pickup::Pickup::open(
            "RX",
            configured,
            std::sync::Arc::clone(engine.storage),
            None,
        )
        .expect("opened");
        for (key, persist, expected) in [(1, false, 2), (1, true, 2), (2, true, 4), (2, false, 4)] {
            let tuned = crate::budget::NodeBudget::of(&crate::tuning::Tuning {
                debatch_persist: Some(persist),
                ..Default::default()
            });
            let current = Runtime {
                budget: &tuned,
                ..engine
            };
            let body = ReceivedStream::new(
                std::io::Cursor::new(b"OK<>OK".to_vec()),
                "https://xmip.example/in/party-x",
            )
            .presenting(Presented::passed(
                mechanism::mutual_tls(),
                "CN=party-x.example",
            ));
            let replay =
                crate::message_path::carry_record(&current, &pickup, &gate, body, [key; 32]);
            assert_eq!(
                replay.cycle(),
                crate::message_path::ReceiveCycle::Completed,
                "{:?}",
                replay.arrived
            );
            assert_eq!(pickup.standing()[0].picked_up, expected);
        }
    }

    #[test]
    fn an_envelope_declares_metadata_without_selecting_a_validator() {
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let open: [&dyn Authorizer; 1] = [&Open];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_to_party_x();
        let sends = sends(Recording::ok());
        let engine = runtime(
            &ids,
            &authenticators,
            &parties,
            &subscriptions,
            &sends,
            &open,
            &clock,
        );
        let mut gate = location();
        gate.contracts = crate::receiving::Contracts::open(
            (
                &configure::parse_toml(CONTRACT_NODE)
                    .expect("node")
                    .receive_locations[0],
                configure::step::Steps::default(),
            ),
            None,
            gate.lane,
            &crate::linked::Linked {
                contracts: standard_units::validate::FACTORIES,
                ..crate::linked::Linked::default()
            },
        )
        .expect("opened");
        for input in [arriving(), arriving().detected(), arriving().scheduled()] {
            let outer = input.with_header(
                "http",
                codec::header::CONTENT_TYPE,
                xcore::ScalarValue::Text(codec::mime::OCTET_STREAM.into()),
            );
            let inner = outer.with_property(context::property::PAYLOAD_TYPE, "???");
            assert_matches!(
                arrive(&engine, &gate, inner),
                Arrived::Refused {
                    reason: Refused::Format(_),
                }
            );
        }
        let xml = arriving()
            .with_header(
                "http",
                codec::header::CONTENT_TYPE,
                xcore::ScalarValue::Text(codec::mime::RELATED.into()),
            )
            .with_property(context::property::PAYLOAD_TYPE, codec::mime::JSON);
        assert_matches!(arrive(&engine, &gate, xml), Arrived::Routed { .. });
    }

    #[test]
    fn both_receive_contracts_must_pass_before_a_journey_can_begin() {
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let open: [&dyn Authorizer; 1] = [&Open];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_to_party_x();
        let sends = sends(Recording::ok());
        let runtime = runtime(
            &ids,
            &authenticators,
            &parties,
            &subscriptions,
            &sends,
            &open,
            &clock,
        );
        let doc = configure::parse_toml(CONTRACT_NODE).expect("node");
        let check = |external: &str, shared: &str| {
            let app = configure::parse_application(&format!(
                r#"
name = "Shop"
[[receive_ports]]
name = "Orders"
contract = "xmip-core-contract-regex"
contract_settings = {{ reference = '{shared}' }}
[[receive_locations]]
name = "party-x"
receive_port = "Orders"
depth = "context"
contract = "regex"
contract_settings = {{ reference = '{external}' }}
"#
            ))
            .expect("application");
            let mut gate = location();
            gate.contracts = crate::receiving::Contracts::open(
                (&doc.receive_locations[0], configure::step::Steps::default()),
                app.receive_levels("party-x")
                    .map(|levels| (levels, configure::step::Steps::of_application(&app))),
                gate.lane,
                &crate::linked::Linked {
                    contracts: &[&contract_regex::RegexContractFactory],
                    ..crate::linked::Linked::default()
                },
            )
            .expect("opened");
            arrive(&runtime, &gate, arriving())
        };
        for (external, shared, expected) in [
            ("^bad$", "^bad$", "Receive Location 'party-x'"),
            ("^<order/>$", "^bad$", "Receive Port 'Orders'"),
        ] {
            let Arrived::Refused {
                reason: Refused::Contract(detail),
            } = check(external, shared)
            else {
                panic!("expected Contract refusal")
            };
            assert!(detail.contains(expected), "{detail}");
            assert!(!detail.contains("<order/>"));
        }
        assert_matches!(check("^<order/>$", "^<order/>$"), Arrived::Routed { .. });
    }

    #[test]
    fn a_file_arrives_and_reaches_a_send_port() {
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_to_party_x();
        let sends = sends(Recording::ok());

        let arrived = arrive(
            &runtime(
                &ids,
                &authenticators,
                &parties,
                &subscriptions,
                &sends,
                &open,
                &clock,
            ),
            &location(),
            arriving(),
        );

        let Arrived::Routed {
            message,
            facts,
            routing,
            ..
        } = arrived
        else {
            panic!("expected a route, got {arrived:?}");
        };

        assert_eq!(facts.accountable().party_id, Some(PartyId::new(7)));
        assert_eq!(routing.dispatch(), Dispatch::Routed(1));
        assert_eq!(routing.destinations()[0].to_string(), "SendPort.Billing");

        // One Message, as it was received.
        assert_eq!(message.generation(), 0);
    }

    /// ADR-0064: the Subscription is drawn in a Xmip Application, the node
    /// binds the Application, and what the tree takes from the binding is
    /// what routing asks.
    #[test]
    fn a_bound_applications_subscription_routes_a_message() {
        let cluster = configure::fixture::test_cluster();
        let node = format!(
            r#"[service]
name = "xmip"
cluster_name = "{cluster}"
node_name = "{node}"

[[applications]]
name = "Orders"

[[xmip_applications]]
name = "Orders"

[[xmip_applications.receive_ports]]
name = "Orders"

[[xmip_applications.receive_locations]]
name = "party-x"
receive_port = "Orders"
depth = "context"

[[xmip_applications.send_ports]]
name = "Billing"

[[xmip_applications.subscriptions]]
id = "billing"
destination = {{ send-port = "Billing" }}
filter = 'stream.party.sender == "{party}"'
"#,
            cluster = cluster.name,
            node = cluster.node(0).name,
            party = PartyId::new(7)
        );
        let document = configure::parse_toml(&node).expect("the node reads");
        let orders = configure::binding::section(&document, "Orders")
            .expect("held")
            .application()
            .expect("the Application reads");
        let (tree, _) = crate::execution_tree::build_execution_tree(
            document,
            &[orders],
            &configure::Declarations::new(),
        )
        .expect("the node binds it");

        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let sends = sends(Recording::ok());

        let arrived = arrive(
            &runtime(
                &ids,
                &authenticators,
                &parties,
                &tree.subscriptions,
                &sends,
                &open,
                &clock,
            ),
            &location(),
            arriving(),
        );

        let routing = arrived.routing().expect("published");
        assert_eq!(routing.dispatch(), Dispatch::Routed(1));
        assert_eq!(routing.destinations()[0].to_string(), "SendPort.Billing");
    }

    #[test]
    fn a_refused_arrival_creates_no_journey() {
        // ADR-0013: a Journey exists only after Validation. There is nothing to
        // suspend, resume or dismiss, and the type says so.
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_to_party_x();
        let sends = sends(Recording::ok());

        let arrived = arrive(
            &runtime(
                &ids,
                &authenticators,
                &parties,
                &subscriptions,
                &sends,
                &open,
                &clock,
            ),
            &location(),
            ReceivedStream::new(&b"{}"[..], "https://xmip.example/in/party-x")
                .presenting(Presented::passed(mechanism::api_key(), "k-123")),
        );

        let Arrived::Refused {
            reason: Refused::Authentication(refusal, presented),
        } = arrived
        else {
            panic!("expected an authentication refusal, got {arrived:?}");
        };

        assert_eq!(
            refusal,
            Refusal::MechanismNotDeclared {
                presented: "api-key".to_string()
            }
        );
        // The refused claim is kept as the attempt is audited: its layer
        // and how it was established, never its proof.
        assert_eq!(
            (presented.value.as_str(), presented.layer()),
            ("k-123", Layer::Transport)
        );
        assert_eq!(presented.established, Established::Passed);
    }

    /// A body of `left` bytes, counting what is read of it.
    struct Counting {
        left: u64,
        read: std::sync::Arc<AtomicU64>,
    }

    impl Read for Counting {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            let taken = out
                .len()
                .min(usize::try_from(self.left).unwrap_or(usize::MAX));
            out[..taken].fill(b'x');
            let counted = u64::try_from(taken).unwrap_or(u64::MAX);
            self.left -= counted;
            self.read.fetch_add(counted, Ordering::Relaxed);
            Ok(taken)
        }
    }

    /// A Location that takes no large Messages reads no more of one than
    /// its ceiling and a byte and refuses it, the rest unread; one that
    /// takes them keeps it whole, the ceiling lifted for it (open problem
    /// 256).
    #[test]
    fn a_location_taking_no_large_messages_reads_no_more_of_one_than_its_ceiling_and_a_byte() {
        use crate::budget::{Ceiling, Lane};
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let sends = sends(Recording::ok());
        let subscriptions = subscribed_to_party_x();
        let runtime = runtime(
            &ids,
            &authenticators,
            &parties,
            &subscriptions,
            &sends,
            &open,
            &clock,
        );
        let read = std::sync::Arc::new(AtomicU64::new(0));
        let arriving = |left: u64| {
            read.store(0, Ordering::Relaxed);
            let body = Counting {
                left,
                read: std::sync::Arc::clone(&read),
            };
            ReceivedStream::new(body, "https://xmip.example/in/party-x").presenting(
                Presented::passed(mechanism::mutual_tls(), "CN=party-x.example"),
            )
        };
        let small = ReceiveGate {
            ceiling: Ceiling::of(64),
            ..location()
        };

        let refused = arrive(&runtime, &small, arriving(10_000));
        let Arrived::Refused {
            reason: Refused::Ceiling(over),
        } = &refused
        else {
            panic!("refused for its size: {refused:?}");
        };
        assert_eq!(
            over.to_string(),
            "a Message over the 64 bytes the Receive Location 'party-x' takes: it takes no large \
             Messages (allow_large_message; [tuning] whole_chunks)"
        );
        assert_eq!(read.load(Ordering::Relaxed), 65, "the rest left unread");
        assert!(
            matches!(
                arrive(&runtime, &small, arriving(64)),
                Arrived::Routed { .. }
            ),
            "at its ceiling, taken"
        );

        let large = ReceiveGate {
            lane: Lane::Large,
            ..small
        };
        let taken = arrive(&runtime, &large, arriving(10_000));
        assert_matches!(taken, Arrived::Routed { .. });
        assert_eq!(read.load(Ordering::Relaxed), 10_000, "kept whole");
    }

    #[test]
    fn nobody_wanting_it_keeps_it_and_says_why() {
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let sends = sends(Recording::ok());

        let subscriptions = vec![Subscription::new(
            "invoices",
            Subscriber::SendPort("Invoices".to_string()),
            equals(PARTY, &PartyId::new(99).to_string()),
        )];

        let arrived = arrive(
            &runtime(
                &ids,
                &authenticators,
                &parties,
                &subscriptions,
                &sends,
                &open,
                &clock,
            ),
            &location(),
            arriving(),
        );

        assert!(arrived.retains());

        let declines = arrived.routing().expect("published").declines();

        assert_eq!(declines.len(), 1);
        assert_eq!(declines[0].0, "invoices");
        assert!(
            declines[0].1.contains("stream.party.sender is"),
            "got: {}",
            declines[0].1
        );
    }

    #[test]
    fn a_drop_folder_authenticates_on_its_circumstance() {
        // ADR-0019 clause 7. No transport secret is presented, and the
        // circumstance is the identity rather than the absence of one.
        let ids = Counter::default();
        // Claimed, as `identity::authenticate::Circumstance` answers: nothing
        // cryptographic stands behind a folder.
        let circumstance = Always(mechanism::circumstance(), Verified::Claimed);
        let authenticators: [&dyn Authenticator; 1] = [&circumstance];
        let parties = Parties::default();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let sends = sends(Recording::ok());
        let subscriptions = vec![Subscription::new(
            "archive",
            Subscriber::SendPort("Archive".to_string()),
            Expression::everything(),
        )];

        let folder = ReceiveGate::new(
            "drop",
            Acceptance::closed().accepting(&mechanism::circumstance()),
        )
        .taking(Minimum {
            transport: Required::Claimed,
            ..Minimum::default()
        });

        let arrived = arrive(
            &runtime(
                &ids,
                &authenticators,
                &parties,
                &subscriptions,
                &sends,
                &open,
                &clock,
            ),
            &folder,
            ReceivedStream::new(&b"ISA*00*"[..], "file:///in/party-y/order-1.edi?key=k"),
        );

        let Arrived::Routed { facts, message, .. } = arrived else {
            panic!("expected a route, got {arrived:?}");
        };

        // Recognized by nothing, authenticated anyway, and routed. A Party is a
        // shortcut, not a permission.
        assert_eq!(facts.accountable().party_id, None);
        assert_eq!(facts.transport.mechanism.name(), "circumstance");
        // Where it came from is recorded, and never a value that may be a secret.
        assert_eq!(
            facts.transport.value,
            "file:///in/party-y/order-1.edi?key=…"
        );

        // The Message Context says what the gate concluded, claimed, and not
        // what the mechanism's catalog would have it be.
        let context = message.context();
        assert_eq!(
            context.get(claim(Layer::Transport).proven),
            Some(&xcore::ScalarValue::Bool(false))
        );
        assert_eq!(
            context.get(claim(Layer::Transport).verified),
            Some(&xcore::ScalarValue::Text("claimed".into()))
        );
    }

    #[test]
    fn a_second_claim_is_recorded_as_claimed_and_never_authenticated() {
        // Two identifiers each read a claim off the connection. The first is
        // authenticated; the second is on the record as claimed and reaches
        // no authorizer.
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_to_party_x();
        let sends = sends(Recording::ok());

        let subject = ReadsProperty(mechanism::mutual_tls(), "tls.client.subject");
        let user = ReadsProperty(mechanism::username(), "username");
        let identifiers: [&dyn TransportIdentifier; 2] = [&subject, &user];

        let mut engine = runtime(
            &ids,
            &authenticators,
            &parties,
            &subscriptions,
            &sends,
            &open,
            &clock,
        );
        engine.transport_identifiers = &identifiers;

        let arrived = arrive(
            &engine,
            &location(),
            ReceivedStream::new(&b"<order/>"[..], "https://xmip.example/in/party-x")
                .with_property("tls.client.subject", "CN=party-x.example")
                .with_property("username", "jane"),
        );

        let Arrived::Routed { facts, .. } = arrived else {
            panic!("expected a route, got {arrived:?}");
        };

        assert_eq!(facts.transport.value, "CN=party-x.example");
        assert_eq!(
            facts.unchecked,
            vec![UncheckedClaim::new(
                mechanism::username(),
                "jane",
                Established::Passed
            )]
        );
        assert!(facts.held().all(|held| held.value != "jane"));
    }

    #[test]
    fn what_the_gate_concluded_is_routable() {
        // Routing reads the promoted set and nothing else, so an identity that
        // stayed inside IdentityFacts could not be routed on.
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let sends = sends(Recording::ok());

        let subscriptions = vec![Subscription::new(
            "high-assurance-only",
            Subscriber::WorkProcess("Approval".to_string()),
            equals(claim(Layer::Transport).class, "highAssurance"),
        )];

        let arrived = arrive(
            &runtime(
                &ids,
                &authenticators,
                &parties,
                &subscriptions,
                &sends,
                &open,
                &clock,
            ),
            &location(),
            arriving(),
        );

        assert_eq!(
            arrived.routing().expect("published").dispatch(),
            Dispatch::Routed(1)
        );
    }

    #[test]
    fn a_routed_message_leaves_presenting_xmips_own_identity() {
        // The whole spine. A Party's certificate gets it in; Xmip's own SSH
        // key gets it out. ADR-0006: the send identity is resolved
        // independently, because the target only cares which identity Xmip
        // presents.
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_to_party_x();
        let sends = sends(Recording::ok());

        let arrived = arrive(
            &runtime(
                &ids,
                &authenticators,
                &parties,
                &subscriptions,
                &sends,
                &open,
                &clock,
            ),
            &location(),
            arriving(),
        );

        let Arrived::Routed {
            message,
            facts,
            routing,
            ..
        } = &arrived
        else {
            panic!("expected a route, got {arrived:?}");
        };

        let departed = depart(
            &runtime(
                &ids,
                &authenticators,
                &parties,
                &subscriptions,
                &sends,
                &open,
                &clock,
            ),
            message,
            facts,
            routing,
        );

        assert_eq!(departed.len(), 1);
        assert!(departed[0].sent(), "got {:?}", departed[0]);

        // The Send Port named it, not the Location and not the Message: what
        // the node resolved starting is what the send records, Xmip's key
        // rather than the certificate the Message arrived under.
        let Departed::Sent { presented, .. } = &departed[0] else {
            panic!("got {:?}", departed[0])
        };
        assert_eq!(presented.presents.level, SendLevel::Port);
        assert_eq!(presented.identities[0].value, "SHA256:xmip-outbound");
        let recorded = said(&departed);
        assert!(
            recorded.contains(
                "presenting the Party 'xmip', named on the Send Port 'Billing': ssh-key \
                 'SHA256:xmip-outbound' by the secret 'xmip'"
            ),
            "{recorded}"
        );
    }

    #[test]
    fn a_destination_configuration_does_not_have_is_named() {
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let sends = sends(Recording::ok());

        // Routing sends it to a Send Port that Sends knows nothing about.
        let subscriptions = vec![Subscription::new(
            "elsewhere",
            Subscriber::SendPort("Nowhere".to_string()),
            Expression::everything(),
        )];

        let engine = runtime(
            &ids,
            &authenticators,
            &parties,
            &subscriptions,
            &sends,
            &open,
            &clock,
        );
        let arrived = arrive(&engine, &location(), arriving());

        let Arrived::Routed {
            message,
            facts,
            routing,
            ..
        } = &arrived
        else {
            panic!("expected a route, got {arrived:?}");
        };

        let departed = depart(&engine, message, facts, routing);

        assert_matches!(departed[0], Departed::NoSuchDestination { .. });
    }

    #[test]
    fn the_transport_decides_whether_a_failure_is_worth_retrying() {
        // Not the runtime. Only the transport knows whether a refused
        // connection is a restart away from working.
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_to_party_x();
        let sends = sends(Recording::failing(true, "connection refused"));

        let engine = runtime(
            &ids,
            &authenticators,
            &parties,
            &subscriptions,
            &sends,
            &open,
            &clock,
        );
        let arrived = arrive(&engine, &location(), arriving());

        let Arrived::Routed {
            message,
            facts,
            routing,
            ..
        } = &arrived
        else {
            panic!("expected a route, got {arrived:?}");
        };

        let departed = depart(&engine, message, facts, routing);

        let Departed::Failed {
            retryable, detail, ..
        } = &departed[0]
        else {
            panic!("expected a failure, got {:?}", departed[0]);
        };

        assert!(retryable);
        assert_eq!(detail, "connection refused");
    }

    #[test]
    fn the_first_gate_is_called_and_the_transport_does_not_decide() {
        // The claim comes from an identifier reading the connection, not from a
        // transport handing over a conclusion. `ReceivedStream::presented` is
        // left empty here on purpose: if identification were still folded into
        // the transport there would be nothing to authenticate.
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_to_party_x();
        let sends = sends(Recording::ok());

        let reads = ReadsProperty(mechanism::mutual_tls(), "tls.client.subject");
        let identifiers: [&dyn TransportIdentifier; 1] = [&reads];

        let mut engine = runtime(
            &ids,
            &authenticators,
            &parties,
            &subscriptions,
            &sends,
            &open,
            &clock,
        );
        engine.transport_identifiers = &identifiers;

        let arrived = arrive(
            &engine,
            &location(),
            ReceivedStream::new(&b"<order/>"[..], "https://xmip.example/in/party-x")
                .with_property("tls.client.subject", "CN=party-x.example"),
        );

        let Arrived::Routed { facts, .. } = arrived else {
            panic!("expected a route, got {arrived:?}");
        };

        assert_eq!(facts.transport.value, "CN=party-x.example");
        assert_eq!(facts.accountable().party_id, Some(PartyId::new(7)));
    }

    #[test]
    fn the_message_gate_runs_after_the_message_exists_and_records_both_layers() {
        // ADR-0013's lifecycle end to end. The connection is a VAN's
        // certificate; the content names the Party in ISA06. Neither
        // substitutes for the other and both are on the record.
        let ids = Counter::default();
        let tls = Always(mechanism::mutual_tls(), Verified::Proven);

        // Claimed, not Proven. X12 carries no cryptography and the record has
        // to say so — this is the classic B2B mistake, refused at the type.
        let isa = Always(stand_in::edi_x12_interchange(), Verified::Claimed);
        let authenticators: [&dyn Authenticator; 2] = [&tls, &isa];

        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let sends = sends(Recording::ok());
        let subscriptions = vec![Subscription::new(
            "edi",
            Subscriber::SendPort("Billing".to_string()),
            equals(claim(Layer::Message).mechanism, "edi-x12-interchange"),
        )];

        let envelope = ReadsInterchange;
        let identifiers: [&dyn XmipStreamIdentifier; 1] = [&envelope];

        let mut engine = runtime(
            &ids,
            &authenticators,
            &parties,
            &subscriptions,
            &sends,
            &open,
            &clock,
        );
        engine.stream_identifiers = &identifiers;

        let van = ReceiveGate::new(
            "van",
            Acceptance::closed()
                .accepting(&mechanism::mutual_tls())
                .accepting(&stand_in::edi_x12_interchange()),
        )
        .taking(Minimum {
            message: Required::Claimed,
            ..Minimum::default()
        });

        let arrived = arrive(
            &engine,
            &van,
            ReceivedStream::new(
                &b"ISA*00*          *00*          *ZZ*PARTYX"[..],
                "https://xmip.example/in/van",
            )
            .presenting(Presented::passed(mechanism::mutual_tls(), "CN=van.example")),
        );

        let Arrived::Routed {
            facts,
            message: arrived_message,
            ..
        } = arrived
        else {
            panic!("expected a route, got {arrived:?}");
        };

        // Both layers, neither collapsed into the other.
        assert_eq!(facts.transport.value, "CN=van.example");

        let message = facts.message.as_ref().expect("the envelope named someone");
        assert_eq!(message.value, "ISA06=PARTYX");
        assert_eq!(message.verified, Verified::Claimed);

        // Still one Message. These gates run inside Message creation, so
        // reading the envelope is not an edit and does not open a generation.
        assert_eq!(arrived_message.generation(), 0);
    }

    #[test]
    fn a_message_identity_the_location_never_declared_is_refused() {
        // Clause 1 applies at both layers. A location that takes mutual-tls and
        // says nothing about X12 does not quietly accept an ISA06 because it
        // happens to be readable.
        let ids = Counter::default();
        let tls = Always(mechanism::mutual_tls(), Verified::Proven);
        let isa = Always(stand_in::edi_x12_interchange(), Verified::Claimed);
        let authenticators: [&dyn Authenticator; 2] = [&tls, &isa];

        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let sends = sends(Recording::ok());
        let subscriptions = subscribed_to_party_x();

        let envelope = ReadsInterchange;
        let identifiers: [&dyn XmipStreamIdentifier; 1] = [&envelope];

        let mut engine = runtime(
            &ids,
            &authenticators,
            &parties,
            &subscriptions,
            &sends,
            &open,
            &clock,
        );
        engine.stream_identifiers = &identifiers;

        let arrived = arrive(
            &engine,
            &location(),
            ReceivedStream::new(
                &b"ISA*00*          *00*          *ZZ*PARTYX"[..],
                "https://xmip.example/in/party-x",
            )
            .presenting(Presented::passed(
                mechanism::mutual_tls(),
                "CN=party-x.example",
            )),
        );

        let Arrived::Refused {
            reason: Refused::Authentication(refusal, presented),
        } = arrived
        else {
            panic!("expected an authentication refusal, got {arrived:?}");
        };

        assert_eq!(
            refusal,
            Refusal::MechanismNotDeclared {
                presented: "edi-x12-interchange".to_string()
            }
        );
        // The message identity reached the gate, on the message layer and
        // detected in what arrived (ADR-0019 clauses 5 and 8).
        assert_eq!(presented.layer(), Layer::Message);
        assert_eq!(presented.established, Established::Detected);
        assert!(presented.value.contains("PARTYX"), "{presented:?}");
    }

    #[test]
    fn a_scheduled_pickup_has_no_caller_and_its_identity_is_inferred() {
        // A timer fires, Xmip logs into the Party's SFTP with its own key and
        // brings back a file. Nobody presented anything — Xmip was the client —
        // so the only identity available is the one the configuration implies.
        //
        // The gates still run. ADR-0019 clause 7: this is not an absence of
        // identity, it is an inferred one, and the record says which.
        let ids = Counter::default();
        // Claimed, as `identity::authenticate::Circumstance` answers.
        let circumstance = Always(mechanism::circumstance(), Verified::Claimed);
        let authenticators: [&dyn Authenticator; 1] = [&circumstance];
        let parties = Parties::default();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let sends = sends(Recording::ok());
        let subscriptions = vec![Subscription::new(
            "nightly",
            Subscriber::SendPort("Archive".to_string()),
            equals(ARRIVING, "scheduled"),
        )];

        let nightly = ReceiveGate::new(
            "party-y-nightly",
            Acceptance::closed().accepting(&mechanism::circumstance()),
        )
        .taking(Minimum {
            transport: Required::Claimed,
            ..Minimum::default()
        });

        let arrived = arrive(
            &runtime(
                &ids,
                &authenticators,
                &parties,
                &subscriptions,
                &sends,
                &open,
                &clock,
            ),
            &nightly,
            ReceivedStream::new(
                &b"<orders/>"[..],
                "sftp://party-y.example/out/orders-2026-08-27.xml",
            )
            .scheduled(),
        );

        let Arrived::Routed { facts, .. } = arrived else {
            panic!("expected a route, got {arrived:?}");
        };

        // Inferred, not passed. Nothing was presented and nothing pretends
        // otherwise.
        assert_eq!(facts.transport.established, Established::Inferred);
        assert_eq!(facts.transport.mechanism.name(), "circumstance");

        // And how it got here is routable, because "the nightly pickup" and
        // "party-y posted something" are different events that a Subscription
        // has to be able to tell apart.
        assert_eq!(
            facts.transport.value,
            "sftp://party-y.example/out/orders-2026-08-27.xml"
        );
    }

    #[test]
    fn how_it_arrived_and_how_the_identity_was_established_are_separate_facts() {
        // A pushed Stream with a detected identity: the Party posts an X12
        // interchange and the only name anywhere is inside the envelope. If
        // these were one fact, this case would have to be misfiled as one or
        // the other.
        let ids = Counter::default();
        let tls = Always(mechanism::mutual_tls(), Verified::Proven);
        let isa = Always(stand_in::edi_x12_interchange(), Verified::Claimed);
        let authenticators: [&dyn Authenticator; 2] = [&tls, &isa];

        let parties = registry();
        let allow = Open;
        let open: [&dyn Authorizer; 1] = [&allow];
        let clock = Fixed(NOW);
        let sends = sends(Recording::ok());
        let subscriptions = vec![Subscription::new(
            "pushed-edi",
            Subscriber::SendPort("Billing".to_string()),
            equals(claim(Layer::Message).established, "detected"),
        )];

        let envelope = ReadsInterchange;
        let identifiers: [&dyn XmipStreamIdentifier; 1] = [&envelope];

        let mut engine = runtime(
            &ids,
            &authenticators,
            &parties,
            &subscriptions,
            &sends,
            &open,
            &clock,
        );
        engine.stream_identifiers = &identifiers;

        let van = ReceiveGate::new(
            "van",
            Acceptance::closed()
                .accepting(&mechanism::mutual_tls())
                .accepting(&stand_in::edi_x12_interchange()),
        )
        .taking(Minimum {
            message: Required::Claimed,
            ..Minimum::default()
        });

        let arrived = arrive(
            &engine,
            &van,
            ReceivedStream::new(
                &b"ISA*00*          *00*          *ZZ*PARTYX"[..],
                "https://xmip.example/in/van",
            )
            .presenting(Presented::passed(mechanism::mutual_tls(), "CN=van.example")),
        );

        let Arrived::Routed { facts, routing, .. } = arrived else {
            panic!("expected a route, got {arrived:?}");
        };

        // Pushed connection, passed transport identity, detected message
        // identity. Three separate facts, none inferable from the others.
        assert_eq!(facts.transport.established, Established::Passed);
        assert_eq!(
            facts
                .message
                .as_ref()
                .expect("the envelope named someone")
                .established,
            Established::Detected
        );
        assert_eq!(routing.dispatch(), Dispatch::Routed(1));
    }

    fn subscribed_on(filter: Expression) -> Vec<Subscription> {
        vec![Subscription::new(
            "billing",
            Subscriber::SendPort("Billing".to_string()),
            filter,
        )]
    }

    #[test]
    fn a_prefixed_property_is_read_at_arrival_through_the_loaded_technology() {
        let ids = Counter::default();
        let proves = Always(mechanism::mutual_tls(), Verified::Proven);
        let authenticators: [&dyn Authenticator; 1] = [&proves];
        let parties = registry();
        let open: [&dyn Authorizer; 1] = [&Open];
        let clock = Fixed(NOW);
        let subscriptions = subscribed_on(equals(PARTY, &PartyId::new(7).to_string()));
        let sends = sends(Recording::ok());
        let bare = runtime(&ids, &authenticators, &parties, &[], &sends, &open, &clock);
        let party: [&dyn route::Source; 1] = [&route_party::PartySource];
        let gathering = Gathering::of(&party, &subscriptions);
        let loaded = Runtime {
            subscriptions: &subscriptions,
            gathering: &gathering,
            ..bare
        };

        let arrived = arrive(&loaded, &location(), arriving());
        let Arrived::Routed { routing, .. } = arrived else {
            panic!("expected a route, got {arrived:?}");
        };
        assert_eq!(routing.dispatch(), Dispatch::Routed(1));

        // Nothing loaded reads what a Message knows of itself: a filter that
        // cannot be read is a configuration mistake, refused, not a decline
        // (ADR-0046).
        let of_size = subscribed_on(filter("message.size > 0"));
        let unread = Gathering::of(&[], &of_size);
        let unloaded = Runtime {
            gathering: &unread,
            ..loaded
        };
        let arrived = arrive(&unloaded, &location(), arriving());
        let Arrived::Refused {
            reason: Refused::Promotion(error),
        } = arrived
        else {
            panic!("expected a refusal, got {arrived:?}");
        };
        assert_eq!(error.name, "message.size");
        assert!(error.reason.contains("nothing here reads it"));
    }

    #[test]
    fn a_bare_name_holding_bytes_is_refused_and_a_null_is_absent() {
        let ids = Counter::default();
        let parties = registry();
        let clock = Fixed(NOW);
        let context = context::Context::new()
            .with_value("Blob", xcore::ScalarValue::Binary(vec![0, 1, 2]))
            .with_value("Note", xcore::ScalarValue::Null);
        let message = XmipMessage::received(
            XmipMessageId::new(1),
            Vec::new(),
            context,
            XmipMessageTreatment::default(),
        );

        let nowhere = Sends::default();
        let on_bytes = subscribed_on(filter("message.Blob.is_some()"));
        let reading = runtime(&ids, &[], &parties, &on_bytes, &nowhere, &[], &clock);
        let Err(Refused::Promotion(error)) = promoted(&reading, &message, false) else {
            panic!("bytes under a bare name are refused");
        };
        assert_eq!(error.name, "message.Blob");

        let on_null = subscribed_on(filter("message.Note.is_some()"));
        let reading = runtime(&ids, &[], &parties, &on_null, &nowhere, &[], &clock);
        let set = promoted(&reading, &message, false).expect("a Null is readable");
        assert_eq!(set.get("message.Note"), None);
        assert_eq!(publish(&set, &on_null).dispatch(), Dispatch::Unroutable);
    }
}
