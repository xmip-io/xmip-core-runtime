//! What the gates concluded, and what the transport handed over, written
//! into the Message Context where a Subscription can read it.

use codec::encoding::Encoding;
use context::property::{
    ARRIVING, KEPT, MISALIGNED, PARTY, PAYLOAD_ENCODING, PAYLOAD_TYPE, claim, word,
};
use context::{AuthenticatedIdentity, IdentityFacts, MessageContext};
use receive::ReceivedStream;
use xcore::{Layer, ScalarValue};

/// Put what the gates concluded where a Subscription can read it.
///
/// `xmip.<layer>.proven` and `xmip.<layer>.verified` are the gate's verdict
/// on that layer's claim, never the assurance its mechanism's catalog
/// states: a drop folder's circumstance is claimed, and says so
/// (ADR-0019, amendment 2026-10-30).
///
/// Routing reads the promoted set and nothing else, so an identity that stays
/// inside `IdentityFacts` cannot be routed on. These names are the contract
/// between the two, and they are prefixed so a Contract promoting `Party`
/// cannot collide with Xmip promoting one.
///
/// The headers the transport handed over go in first, each under the name
/// it travels by, `<protocol>.header.<name>`: the runtime writes them into
/// the Message Context once, at arrival, and no transport writes into a
/// context (ADR-0046, amendment 2026-09-25, later). Beside them, what the
/// transport said of the arrival that the Message Context keeps
/// (`context::property::KEPT`): a dropped file's name, which a file Send
/// Location names the Message's file by (ADR-0024, amendment 2026-10-20).
///
/// And the `encoding` the content's text arrived in, where anything said
/// one, which a send without one of its own writes (`crate::encoding`).
pub(super) fn promote_identity(
    facts: &IdentityFacts,
    received: &ReceivedStream,
    encoding: Option<Encoding>,
) -> MessageContext {
    // Every value a full arrival has, so nothing is moved to make room.
    let mut context = MessageContext::with_room(received.headers.len() + 18);
    for (name, value) in &received.headers {
        context = context.with_value(name.clone(), value.clone());
    }
    for (name, value) in &received.transport_properties {
        if name == PAYLOAD_TYPE || KEPT.contains(&name.as_str()) {
            context = context.with_value(word(name), ScalarValue::Text(word(value)));
        }
    }
    if let Some(encoding) = encoding {
        context = context.with_value(PAYLOAD_ENCODING, ScalarValue::Text(encoding.name().into()));
    }
    context = context.with_value(ARRIVING, ScalarValue::Text(received.arriving.word().into()));
    context = concluded(context, Layer::Transport, &facts.transport);

    // Promoted under its own names rather than overwriting the transport's. The
    // two layers are separate facts and a Subscription may route on either;
    // collapsing them would make "who sent it" unanswerable for exactly the
    // relayed integrations where the question matters.
    if let Some(message) = &facts.message {
        context = concluded(context, Layer::Message, message);
    }

    context = context.with_value(
        MISALIGNED,
        ScalarValue::Bool(facts.alignment.is_misaligned()),
    );

    if let Some(party) = facts.accountable().party_id {
        context = context.with_value(PARTY, ScalarValue::Text(party.to_string().into()));
    }

    context
}

/// `context` with what the gate concluded about the identity on `layer`.
fn concluded(
    context: MessageContext,
    layer: Layer,
    identity: &AuthenticatedIdentity,
) -> MessageContext {
    let names = claim(layer);
    context
        .with_value(
            names.mechanism,
            ScalarValue::Text(identity.mechanism.word()),
        )
        .with_value(names.identity, ScalarValue::Text(word(&identity.value)))
        .with_value(
            names.class,
            ScalarValue::Text(identity.class().word().into()),
        )
        .with_value(
            names.proven,
            ScalarValue::Bool(identity.verified.is_proven()),
        )
        .with_value(
            names.verified,
            ScalarValue::Text(identity.verified.word().into()),
        )
        .with_value(
            names.established,
            ScalarValue::Text(identity.established.word().into()),
        )
}
