//! Authentication and authorization after the Message has been assembled.
use super::{promote_identity, unchecked_claim};
use crate::message_path::Runtime;
use crate::outcome::Refused;
use crate::receiving::ReceiveGate;
use authenticate::authenticate;
use authorize::{Action, Attempt, authorize};
use context::IdentityFacts;
use identify::{Presented, identify_message};
use message::{Message, MessageSection};
use receive::ReceivedStream;
use xcore::Layer;

/// The second pass of the three gates, over the Message this time.
///
/// Returns the facts both layers produced and the Message carrying them. The
/// Message is rebuilt rather than mutated when a claim was found, under the
/// same identifiers: nothing has observed it yet, and ADR-0013 puts these gates
/// *inside* Message creation, so this is not a second generation. `generation()`
/// would be wrong if it said otherwise — a Party reading it would see an
/// edit that never happened.
pub(super) fn settle_message_identity(
    runtime: &Runtime<'_>,
    gate: &ReceiveGate,
    transport_facts: IdentityFacts,
    message: Message,
    received: &ReceivedStream,
    now: i128,
) -> Result<(IdentityFacts, Message), Refused> {
    // Rebuilt under the same identifiers, and those identifiers are on the
    // Message it was handed. Passing them separately was two chances for the
    // caller to hand over the wrong ones, and clippy counted eight arguments.
    let message_id = message.message_id();
    let section_id = message.sections()[0].section_id;

    let claims = identify_message(runtime.message_identifiers, &message)
        .map_err(|failure| Refused::Identification(failure.message))?;

    // The first message-layer claim is authenticated; any other is recorded
    // as claimed beside the transport's.
    let (claimed, others): (Vec<Presented>, Vec<Presented>) = claims
        .into_iter()
        .partition(|claim| claim.layer() == Layer::Message);
    let mut claimed = claimed.into_iter();
    let first = claimed.next();
    let mut unchecked = transport_facts.unchecked;
    unchecked.extend(claimed.chain(others).map(unchecked_claim));
    let Some(claimed) = first else {
        let facts = IdentityFacts {
            unchecked,
            ..transport_facts
        };
        return Ok((facts, message));
    };

    // Authenticated against the same closed set. A location that never declared
    // the mechanism refuses it here exactly as it would at the transport, and
    // for the same clause-1 reason.
    let identity = authenticate(
        &gate.accept,
        runtime.authenticators,
        runtime.parties,
        &claimed,
    )
    .map(|identity| identity.at(now))
    .map_err(|refusal| Refused::Authentication(refusal, Box::new(claimed.without_proof())))?;

    // Alignment becomes a real question only now. ADR-0019 clause 7 settles a
    // disagreement between the layers here, at authorization, and never by
    // quietly preferring one — a relayed integration where the VAN opened the
    // connection and the Party produced the content is the ordinary case, not
    // the attack.
    let facts = IdentityFacts::evaluate(
        gate.identity.alignment,
        transport_facts.transport,
        Some(identity),
    )
    .with_unchecked(unchecked);

    let permitted = authorize(
        runtime.policies,
        &facts,
        &Attempt::new(Action::Receive, &gate.location, now),
        gate.identity.on_misalignment,
        gate.identity.minimum,
    );

    if !permitted.allowed() {
        return Err(Refused::Authorization(permitted));
    }

    let section = MessageSection {
        section_id,
        name: message.sections()[0].name.clone(),
        stream: message.sections()[0].stream.clone(),
        contract: None,
    };

    let encoding = section.stream.encoding();
    let context = promote_identity(&facts, received, encoding);

    Ok((
        facts,
        Message::received(message_id, vec![section], context, runtime.treatment),
    ))
}
