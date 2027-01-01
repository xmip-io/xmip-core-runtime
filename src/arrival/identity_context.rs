//! Who a stream came from, written on the Xmip Stream where a Subscription can
//! read it, and what the Xmip Message made of it has from the start.

use codec::civil::rfc3339_nanos;
use context::property::{ARRIVAL_TIME, ARRIVING, MISALIGNED, PARTY, PAYLOAD_ENCODING, claim, word};
use context::{AuthenticatedIdentity, Context, IdentityFacts};
use stream::BaseStream;
use xcore::{Arriving, Layer, ScalarValue};

/// The most values [`with_sender`] writes: each layer's six, when and how it
/// arrived, the alignment and the Party. So nothing is moved to make room.
const OF_SENDER: usize = 16;

/// `context`, an incoming stream's, with who the stream came from: each
/// identity it was identified and authenticated by, its connection's and its
/// content's, how each was done, whether they agree, and the Party it was
/// authorized as (the owner, 2026-12-29: *do not forget to propagate the party
/// that the incoming stream was identified, authenticated and authorized with,
/// to the Xmip Stream*). Written once the last gate has passed it, so a Xmip
/// Stream never names a Party that was refused, and the Xmip Message made of
/// it keeps them all. When it arrived is written with them, `at`, the time the
/// gates concluded.
///
/// `xmip.<layer>.proven` and `xmip.<layer>.verified` are the gate's verdict
/// on that layer's claim, never the assurance its mechanism's catalog
/// states: a drop folder's circumstance is claimed, and says so
/// (ADR-0019, amendment 2026-10-30).
///
/// Routing reads the context properties and nothing else, so an identity that
/// stays inside `IdentityFacts` cannot be routed on. The names are prefixed so
/// a Contract promoting `Party` cannot collide with Xmip's. The two layers are
/// separate facts and a Subscription may route on either: collapsing them
/// would make "who sent it" unanswerable for exactly the relayed integrations
/// where the question matters.
pub(super) fn with_sender(
    context: &Context,
    (arriving, at): (Arriving, i128),
    facts: &IdentityFacts,
) -> Context {
    let mut context = context
        .with_more_room(OF_SENDER)
        .with_value(ARRIVAL_TIME, ScalarValue::Text(rfc3339_nanos(at).into()))
        .with_value(ARRIVING, ScalarValue::Text(arriving.word().into()));
    context = concluded(context, Layer::Transport, &facts.transport);
    if let Some(content) = &facts.message {
        context = concluded(context, Layer::Message, content);
    }
    context = context.with_value(
        MISALIGNED,
        ScalarValue::Bool(facts.alignment.is_misaligned()),
    );
    match facts.accountable().party_id {
        Some(party) => context.with_value(PARTY, ScalarValue::Text(party.to_string().into())),
        None => context,
    }
}

/// What a Xmip Message made of the Xmip `stream` has from the start: every
/// context property of the Stream, and the encoding its text arrived in, where
/// anything said one, which a send without one of its own writes
/// (`crate::encoding`).
pub(super) fn of_message(stream: &BaseStream) -> Context {
    let encoding = stream
        .encoding()
        .map(|encoding| (PAYLOAD_ENCODING, ScalarValue::Text(encoding.name().into())));
    stream.context().following(encoding)
}
/// `context` with what the gate concluded about the identity on `layer`.
fn concluded(context: Context, layer: Layer, identity: &AuthenticatedIdentity) -> Context {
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
