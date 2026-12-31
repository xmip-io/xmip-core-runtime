//! Identification, authentication and authorization by what the content says of
//! its sender, before a Xmip Message is made of it.
use super::unchecked_claim;
use crate::message_path::Runtime;
use crate::outcome::Refused;
use crate::receiving::ReceiveGate;
use context::IdentityFacts;
use identity::authenticate::authenticate;
use identity::authorize::{Action, Attempt, authorize};
use identity::identify::{Presented, identify_stream};
use stream::XmipStream;
use xcore::Layer;

/// The three gates again, over the content of the Xmip Stream this time, once
/// its connection may send: a signature in it, a sender its envelope names.
///
/// Returns the facts both layers produced. No Xmip Message exists yet (the
/// owner, 2026-12-29: *The Xmip Message is already in Xmip. The stream that
/// arrives on a receive location does identity, authentication and
/// authorization*).
pub(super) fn settle_stream_identity(
    runtime: &Runtime<'_>,
    gate: &ReceiveGate,
    transport_facts: IdentityFacts,
    stream: &XmipStream,
    now: i128,
) -> Result<IdentityFacts, Refused> {
    let claims = identify_stream(runtime.stream_identifiers, stream)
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
        return Ok(IdentityFacts {
            unchecked,
            ..transport_facts
        });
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

    Ok(facts)
}
