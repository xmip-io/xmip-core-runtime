//! The context properties of an incoming stream, propagated to the Xmip Stream
//! made of it.
//!
//! The owner, 2026-12-29: *any type of incoming stream becomes a Xmip Stream,
//! the context properties of the incoming Stream get propagated to the Xmip
//! Stream*. Here, once, for every transport: the headers its protocol
//! delivered, everything the transport observed — a folder and a file's name,
//! a database and a row, the peer, a request's method and its parameters — and
//! where it came from. What proves the sender is left with the gates
//! (`context::property::withheld`), and so is any value a gate took as the
//! proof of a claim, whatever its name.

use context::Context;
use context::property::{HTTP_QUERY_PREFIX, HTTP_URI, SOURCE_URI, header_of, withheld, word};
use identity::identify::{Presented, StreamArrival};
use receive::ReceivedStream;
use xcore::{ScalarValue, Word};

/// The names under which `received` carries what proves one of the `claims`
/// read off it, or the claim it came with: read while they still hold their
/// proofs, for [`propagated`].
pub(super) fn proofs(received: &ReceivedStream, claims: &[Presented]) -> Vec<Word> {
    let proof = |value: &str| {
        let mut all = claims.iter().chain(&received.presented);
        all.any(|claim| claim.proven_by(value))
    };
    let headers = received.headers.iter().filter(|(_, value)| {
        let ScalarValue::Text(text) = value else {
            return false;
        };
        proof(text)
    });
    let parameters = received
        .transport_properties
        .iter()
        .filter(|(name, value)| name.starts_with(HTTP_QUERY_PREFIX) && proof(value));
    headers
        .map(|(name, _)| name.clone())
        .chain(parameters.map(|(name, _)| Word::given(name)))
        .collect()
}

/// What the Xmip Stream made of `received` keeps of it, but for the names
/// `proofs` that [`proofs`] found.
pub(super) fn propagated(received: &ReceivedStream, proofs: &[Word]) -> Context {
    let kept = |name: &str| !withheld(name) && !proofs.iter().any(|proof| *proof == *name);
    let source = StreamArrival::new(
        received.arriving,
        &received.source_uri,
        &received.transport_properties,
    )
    .kept_source();

    let room = received.headers.len() + received.transport_properties.len() + 1;
    let mut context = Context::with_room(room);
    for (name, value) in &received.headers {
        if kept(name) {
            context = context.with_value(name.clone(), value.clone());
        }
    }
    for (name, value) in &received.transport_properties {
        if !kept(name) {
            continue;
        }
        // Its parameters are properties of their own, and one may be a secret.
        let value = match value.split_once('?') {
            Some((path, _)) if name == HTTP_URI => path,
            _ => value,
        };
        context = context.with_value(word(name), ScalarValue::Text(word(value)));
    }
    context.with_value(SOURCE_URI, ScalarValue::Text(source.into()))
}

/// The media type the content arrived as: the payload's own where the headers
/// describe an envelope around it, else the header's that names one.
pub(super) fn media_type(context: &Context) -> Option<Word> {
    let text = |value: &ScalarValue| match value {
        ScalarValue::Text(media) => Some(media.clone()),
        _ => None,
    };
    if let Some(payload) = context.get(context::property::PAYLOAD_TYPE) {
        return text(payload);
    }
    context.iter().find_map(|(name, value)| {
        let (_, header) = header_of(name)?;
        header
            .eq_ignore_ascii_case(codec::header::CONTENT_TYPE)
            .then(|| text(value))?
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use context::property::{FILE_FOLDER, FILE_NAME, HTTP_METHOD, PAYLOAD_TYPE, PEER_ADDRESS};
    use identity::identify::mechanism;

    fn text(value: &str) -> ScalarValue {
        ScalarValue::Text(value.to_string().into())
    }

    #[test]
    fn a_files_folder_its_name_and_where_it_came_from_are_the_xmip_streams() {
        let received = ReceivedStream::new(&b"ISA*00*"[..], "file:///in/orders/a.edi")
            .with_property(FILE_NAME, "a.edi")
            .with_property(FILE_FOLDER, "/in/orders")
            .detected();
        let context = propagated(&received, &[]);
        let held: Vec<_> = context.iter().collect();
        assert_eq!(
            held,
            [
                (FILE_FOLDER, &text("/in/orders")),
                (FILE_NAME, &text("a.edi")),
                (SOURCE_URI, &text("file:///in/orders/a.edi")),
            ]
        );
    }

    fn request() -> ReceivedStream {
        ReceivedStream::new(&b"{}"[..], "http://192.0.2.10:1/in?tenant=c1&key=s3cret")
            .with_property(PEER_ADDRESS, "192.0.2.10:1")
            .with_property(HTTP_METHOD, "POST")
            .with_property(HTTP_URI, "/in?tenant=c1&key=s3cret")
            .with_property("http.query.tenant", "c1")
            .with_property("http.query.key", "s3cret")
            .with_header("http", codec::header::CONTENT_TYPE, text(codec::mime::JSON))
            .with_header("http", codec::header::AUTHORIZATION, text("Bearer t0ken"))
            .with_header("http", "Cookie", text("session=t0ken"))
            .with_header("http", "X-Api-Key", text("k3y"))
            .with_header("http", "X-Order-Key", text("Key s3cret"))
            .with_header("http", "X-Order", text("INV-1"))
    }

    #[test]
    fn a_requests_properties_are_the_xmip_streams_and_no_secret_among_them() {
        let received = request();
        let claim =
            Presented::passed(mechanism::api_key(), "sha256:1f0c").with_proof("api-key", "s3cret");
        let proofs = proofs(&received, &[claim]);
        assert_eq!(proofs, ["http.header.x-order-key", "http.query.key"]);
        let context = propagated(&received, &proofs);
        let held: Vec<_> = context.iter().collect();
        assert_eq!(
            held,
            [
                ("http.header.content-type", &text(codec::mime::JSON)),
                ("http.header.x-order", &text("INV-1")),
                (HTTP_METHOD, &text("POST")),
                ("http.query.tenant", &text("c1")),
                (HTTP_URI, &text("/in")),
                (PEER_ADDRESS, &text("192.0.2.10:1")),
                (SOURCE_URI, &text("http://192.0.2.10:1/in")),
            ]
        );
    }

    #[test]
    fn a_sender_writes_no_name_of_xmips_own() {
        let received = ReceivedStream::new(&b""[..], "tcp://192.0.2.10:1")
            .with_property(context::property::PARTY, "7")
            .with_property(PAYLOAD_TYPE, codec::mime::XML);
        let context = propagated(&received, &[]);
        assert_eq!(context.get(context::property::PARTY), None);
        assert_eq!(media_type(&context).as_deref(), Some(codec::mime::XML));
    }

    #[test]
    fn the_media_type_is_the_payloads_before_a_headers() {
        let received = request();
        let media = |received: &ReceivedStream| media_type(&propagated(received, &[]));
        assert_eq!(media(&received).as_deref(), Some(codec::mime::JSON));
        let inner = received.with_property(PAYLOAD_TYPE, codec::mime::XML);
        assert_eq!(media(&inner).as_deref(), Some(codec::mime::XML));
        let none = ReceivedStream::new(&b""[..], "tcp://192.0.2.10:1");
        assert_eq!(media(&none), None);
    }
}
