//! One call of the operate service as it crosses: a method of
//! [`SERVICE`] on a stream of its own, its message JSON in a gRPC frame
//! (`application/grpc+json`), and the answer's status in its trailers —
//! the request built and the answer read here, for both ends, once.

use std::time::Duration;

use net::grpc;
use net::http::{Request, Response};
use serde_json::Value;

/// The longest one wait is held before it is answered with the revision
/// unchanged: what a surface's own patience allows for.
pub const LONGEST_WAIT: Duration = Duration::from_secs(25);

/// The service a node's operate listener answers.
pub const SERVICE: &str = "xmip.operate.v1.Operate";

/// The node's publication and its revision.
pub const PUBLICATION: &str = "Publication";

/// The revision once it is past the one a surface last saw.
pub const WAIT: &str = "Wait";

/// The cluster's publication as a monitoring node gathered it, and its
/// revision: answered only by a node declaring the monitoring role
/// (ADR-0027 decision 8, amendment 2026-11-13). `Publication` stays the
/// node's own.
pub const CLUSTER: &str = "Cluster";

/// The cluster's revision once it is past the one a surface last saw.
pub const CLUSTER_WAIT: &str = "ClusterWait";

/// The field that makes an answer to [`CLUSTER`] or [`CLUSTER_WAIT`] the
/// kind a node gathering no cluster gives ([`gathers_none`]).
pub const GATHERS_NONE: &str = "gathers_none";

/// An operator's act on what the node publishes.
pub const ACT: &str = "Act";

/// A secret set through the node (`crate::secret`): an Operator's act.
pub const SECRET: &str = "SetSecret";

/// The secrets the node keeps, by name, never a value.
pub const SECRETS: &str = "Secrets";

/// A bounded query of audit records in the connected node's declared cluster.
pub const AUDIT: &str = "Audit";

/// The debugger as it stands, or once it is past the revision a surface
/// last saw (`crate::debugging::surface`).
pub const DEBUGGER: &str = "Debugger";

/// A breakpoint set: an Operator's.
pub const BREAKPOINT: &str = "SetBreakpoint";

/// One paused Journey with its Message's content: a Developer's.
pub const PAUSED_JOURNEY: &str = "PausedJourney";

/// How long the node may hold a call of `method` with `message` before it
/// answers, where the call waits for a change: a line of its own waits for
/// it, and holds no other call up.
pub(crate) fn held_for(method: &str, message: &Value) -> Option<Duration> {
    (method == DEBUGGER && message["after"].is_u64()).then(|| {
        let within = message["within_ms"].as_u64().map(Duration::from_millis);
        within.map_or(LONGEST_WAIT, |within| within.min(LONGEST_WAIT))
    })
}

/// A relay asks the node for fresh nonces to bind its browsers' handshakes
/// to (`plane::fresh`).
pub const NONCES: &str = "Nonces";

/// A relay hands the node a browser's handshake, which proves the browser
/// held its key (`plane::possessed`), and is answered the node's handle for
/// that caller (`plane::vouched`).
pub const VOUCH: &str = "Vouch";

/// A relay lets a caller it was answered a handle for go.
pub const UNVOUCH: &str = "Unvouch";

/// The header a relay names the caller in, by the node's handle for it,
/// so the node decides whose call it is before it reads the call.
pub const CALLER_HEADER: &str = "xmip-caller";

/// What a node answers a relay whose handle it does not hold for the
/// account the call came through: no one, and a relay that holds the
/// caller vouches for it again.
pub const UNKNOWN_CALLER: &str =
    "REFUSED. Nothing proved who asks: the node holds no caller by that handle for this relay";

/// What every refusal of a call by the node opens with.
pub const REFUSED_CALL: &str = "the node refused the call";

/// Whether `method` only reads, or leaves what the node holds as it was:
/// what may be asked again where an answer was lost. Every other — an act, a
/// secret set, a caller vouched for or let go — may have been done, and is
/// written once.
#[must_use]
pub fn reads(method: &str) -> bool {
    matches!(
        method,
        PUBLICATION
            | WAIT
            | CLUSTER
            | CLUSTER_WAIT
            | SECRETS
            | AUDIT
            | NONCES
            | DEBUGGER
            | PAUSED_JOURNEY
    )
}

/// The path a method is called at.
#[must_use]
pub fn path(method: &str) -> String {
    format!("/{SERVICE}/{method}")
}

/// The method a path calls, where it is one of [`SERVICE`]'s.
#[must_use]
pub fn method(path: &str) -> Option<&str> {
    path.strip_prefix('/')
        .and_then(|rest| rest.strip_prefix(SERVICE))
        .and_then(|rest| rest.strip_prefix('/'))
}

/// `method` called at `authority` with `message`, for the caller the
/// node's handle `caller` names where a relay calls for one
/// ([`CALLER_HEADER`]).
///
/// # Errors
///
/// A message no frame holds.
pub fn request(
    authority: &str,
    method: &str,
    message: &Value,
    caller: Option<u64>,
) -> Result<Request, String> {
    let body = grpc::frame(message.to_string().as_bytes()).map_err(|failed| failed.message)?;
    let request = Request::new("POST", path(method))
        .header(codec::header::HOST, authority)
        .header(codec::header::CONTENT_TYPE, grpc::CONTENT_TYPE_JSON)
        .header("te", "trailers");
    let request = match caller {
        Some(caller) => request.header(CALLER_HEADER, &caller.to_string()),
        None => request,
    };
    Ok(request.body(&body))
}

/// The node's handle a call names its caller by, where it names one; 0 —
/// no one — for a header that is no handle.
#[must_use]
pub fn caller_of(request: &Request) -> Option<u64> {
    request
        .header_value(CALLER_HEADER)
        .map(|value| value.trim().parse().unwrap_or(0))
}

/// The message a request carries.
///
/// # Errors
///
/// A body that is no frame, or a frame that is not JSON.
pub fn message(request: &Request) -> Result<Value, String> {
    let (message, _) = grpc::unframe(&request.body).map_err(|failed| failed.message)?;
    serde_json::from_slice(message).map_err(|error| format!("the message is not JSON: {error}"))
}

/// An answer carrying `message`, status OK.
#[must_use]
pub fn answer(message: &Value) -> Response {
    match grpc::frame(message.to_string().as_bytes()) {
        Ok(body) => Response::new(200)
            .header(codec::header::CONTENT_TYPE, grpc::CONTENT_TYPE_JSON)
            .body(&body)
            .trailer(grpc::STATUS, "0"),
        Err(failed) => refusal("INTERNAL", &failed.message),
    }
}

/// An answer with no message: the status `name` and why, in words.
#[must_use]
pub fn refusal(name: &str, why: &str) -> Response {
    Response::new(200)
        .header(codec::header::CONTENT_TYPE, grpc::CONTENT_TYPE_JSON)
        .trailer(grpc::STATUS, &grpc::code(name).to_string())
        .trailer(grpc::MESSAGE, &codec::percent::encode(why, false))
}

/// The message an answer carries.
///
/// # Errors
///
/// An answer that is no gRPC answer, a status other than OK — said with
/// its words — or a message that is not JSON.
pub fn answered(response: &Response) -> Result<Value, String> {
    if response.status != 200 {
        return Err(format!("the node answered HTTP {}", response.status));
    }
    let field = |name: &str| {
        response
            .trailers
            .iter()
            .chain(&response.headers)
            .find(|(field, _)| field.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    };
    let status = field(grpc::STATUS).unwrap_or("2");
    if status != "0" {
        let said = field(grpc::MESSAGE).map_or_else(String::new, codec::percent::decode);
        return Err(format!("{REFUSED_CALL} ({status}): {said}"));
    }
    let (message, _) = grpc::unframe(&response.body).map_err(|failed| failed.message)?;
    serde_json::from_slice(message).map_err(|error| format!("the answer is not JSON: {error}"))
}

/// The answer a node gathering no cluster gives [`CLUSTER`] and
/// [`CLUSTER_WAIT`]: an answer of its own kind, [`GATHERS_NONE`] set, which
/// a surface decides by, and `said`, the words for a person, which nothing
/// decides by.
#[must_use]
pub fn gathers_none(said: &str) -> Response {
    let mut kind = serde_json::Map::new();
    kind.insert(GATHERS_NONE.to_string(), Value::Bool(true));
    kind.insert("said".to_string(), Value::String(said.to_string()));
    answer(&Value::Object(kind))
}

/// The words of `answer` where it is [`gathers_none`]'s kind; none for an
/// answer of any other kind.
#[must_use]
pub fn gathered_none(answer: &Value) -> Option<&str> {
    (answer[GATHERS_NONE].as_bool() == Some(true))
        .then(|| answer["said"].as_str().unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_call_round_trips_and_names_its_method() {
        let sent = request("node:1", WAIT, &json!({ "after": 3 }), None).expect("a request");
        assert_eq!(method(&sent.path), Some(WAIT));
        assert_eq!(caller_of(&sent), None, "no caller named");
        let relayed = request("node:1", ACT, &json!({}), Some(42)).expect("a request");
        assert_eq!(caller_of(&relayed), Some(42));
        assert_eq!(message(&sent).expect("read")["after"], 3);
        let back = answered(&answer(&json!({ "revision": 4 }))).expect("answered");
        assert_eq!(back["revision"], 4);
    }

    #[test]
    fn a_refusal_is_said_in_its_words() {
        let refused = answered(&refusal("UNIMPLEMENTED", "no method Nope")).unwrap_err();
        assert_eq!(refused, "the node refused the call (12): no method Nope");
        assert_eq!(method("/other.Service/Wait"), None);
    }

    #[test]
    fn gathering_none_is_an_answer_of_its_own_kind_whatever_it_says() {
        let other_words = answered(&gathers_none("anything at all")).expect("an answer");
        assert_eq!(gathered_none(&other_words), Some("anything at all"));
        // The words without the kind are no such answer.
        let words = answer(&json!({ "said": "declares no monitoring role" }));
        assert_eq!(gathered_none(&answered(&words).expect("an answer")), None);
        let published = answered(&answer(&json!({ "revision": 4 }))).expect("an answer");
        assert_eq!(gathered_none(&published), None);
    }
}
