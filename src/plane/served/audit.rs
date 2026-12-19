//! Read only the connected node's declared cluster, through its configured sink.
//! The caller already passed the existing Operator gate before the query is read.

use net::http::Response;
use serde_json::Value;
use xaudit::audit_read::Unread;

use crate::plane::{call, listener::Serve};

pub(super) fn read(serve: &Serve, message: &Value) -> Response {
    let query: Vec<(String, String)> = match serde_json::from_value(message["query"].clone()) {
        Ok(query) => query,
        Err(unread) => return call::refusal("INVALID_ARGUMENT", &unread.to_string()),
    };
    match serve.audit.read_cluster(&query) {
        Ok(page) => call::answer(&page.to_json()),
        Err(Unread::Refused(said)) => call::refusal("INVALID_ARGUMENT", &said),
        Err(Unread::Io(said)) => call::refusal("INTERNAL", &said),
    }
}
