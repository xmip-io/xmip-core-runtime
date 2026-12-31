//! What a surface reads and sets of the debugger through a node (`super`),
//! in this process or through the node's operate listener: each answered in
//! the JSON `xmip_operate.h` section 33 says, by the one implementation
//! here. Activate, Deactivate, Remove, Resume and Debug are actions of
//! their types (`crate::applied`), and none of them is here.

use std::sync::Arc;
use std::time::Duration;

use debugger::{Activation, Breakpoint, Read, Standing, Which, XmipPausedJourney};
use message::XmipMessage;
use persist::storage::{Position, Waiter, Watched};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use xcore::lock::Locked;
use xcore::{XmipJourneyId, XmipMessageId};

use super::Debugging;
use crate::ledger::Chunks;
use crate::pickup::Pickup;
use crate::plane::call::LONGEST_WAIT;

/// The most paused Journeys one answer lists.
const PAGE: u32 = 256;

/// What a read of the debugger asks: at once, or once its revision is past
/// `after`; and which page of the paused Journeys.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Asked {
    #[serde(rename = "node")]
    _node: String,
    after: Option<u64>,
    within_ms: Option<u64>,
    paused_after: u64,
    most: Option<u32>,
}

/// A breakpoint as a surface sets it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Set {
    #[serde(default, rename = "node")]
    _node: String,
    scope: String,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    expression: Option<String>,
    #[serde(default)]
    from_hit: u64,
    #[serde(default)]
    all: bool,
    #[serde(default)]
    journey: Option<String>,
}

/// One paused Journey, and which page of which Section's content.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct One {
    #[serde(default, rename = "node")]
    _node: String,
    journey: String,
    #[serde(default)]
    section: usize,
    #[serde(default)]
    page: u32,
}

fn asked<T: DeserializeOwned>(value: &Value) -> Result<T, String> {
    T::deserialize(value).map_err(|why| format!("REFUSED: what is asked does not read: {why}"))
}

/// What `text` identifies: as every surface writes it, or in hexadecimal.
pub(crate) fn identifier(text: &str, what: &str) -> Result<u128, String> {
    u128::from_str_radix(text, 16)
        .or_else(|_| text.parse::<XmipJourneyId>().map(XmipJourneyId::value))
        .map_err(|why| format!("REFUSED: '{text}' is no {what}'s identifier: {why}"))
}

/// The debugger of the node, or of a node of the cluster, at `at`, in this
/// process; of any here where it is empty.
fn at(at: &str) -> Result<Arc<Debugging>, String> {
    Pickup::registered()
        .iter()
        .map(|pickup| pickup.debugging())
        .find(|one| at.is_empty() || one.node == at || one.cluster == at)
        .map(Arc::clone)
        .ok_or_else(|| format!("REFUSED: no node at {at} runs in this process"))
}

/// The debugger as it stands, at the node or the cluster `node`, whole or
/// once it is past the revision `message` names, a change waking the wait.
///
/// # Errors
///
/// REFUSED, in words, where what is asked does not read or no such node
/// runs here; FAILED where Xmip Storage did not answer.
pub fn state(node: &str, message: &Value) -> Result<Value, String> {
    at(node)?.state(message)
}

/// The breakpoint `message` says set by `who`: its identifier and the
/// sentence of it.
///
/// # Errors
///
/// As [`Debugging::set`], and REFUSED where it does not read.
pub fn set(node: &str, message: &Value, who: &str) -> Result<Value, String> {
    at(node)?.set_as(message, who)
}

/// One paused Journey read by `who`: its Context, what its Message
/// promoted, its Sections, and one page of one Section's content, base64.
/// Audited, since it shows what the Message carries.
///
/// # Errors
///
/// REFUSED, in words, where the Journey is not paused or has no such
/// Section or page; FAILED where Xmip Storage did not answer.
pub fn journey(node: &str, message: &Value, who: &str) -> Result<Value, String> {
    at(node)?.journey(message, who)
}

/// `standing` as every surface reads it.
fn said(debugging: &Debugging, standing: &Standing) -> Value {
    let Activation {
        active,
        by,
        since_unix_nanos,
        revision,
        ..
    } = &standing.activation;
    json!({
        "cluster": debugging.cluster,
        "node": debugging.node,
        "revision": revision,
        "active": active,
        "by": by,
        "since_unix_nanos": since_unix_nanos,
        "breakpoints": standing.breakpoints.iter().map(breakpoint).collect::<Vec<_>>(),
        "paused": standing.paused.iter().map(paused_as).collect::<Vec<_>>(),
    })
}

fn breakpoint(one: &Breakpoint) -> Value {
    json!({
        "id": format!("{:032x}", one.id),
        "scope": one.scope,
        "expression": one.expression,
        "from_hit": one.from_hit.max(1),
        "all": one.all,
        "journey": one.journey.map(|id| XmipJourneyId::new(id).to_string()),
        "by": one.by,
        "set_unix_nanos": one.set_unix_nanos,
        "hits": one.hits,
    })
}

fn paused_as(one: &XmipPausedJourney) -> Value {
    json!({
        "journey": XmipJourneyId::new(one.journey).to_string(),
        "state": super::PAUSED,
        "breakpoint": format!("{:032x}", one.breakpoint),
        "message": XmipMessageId::new(one.message).to_string(),
        "node": one.node,
        "subscription": one.subscription,
        "place": one.place,
        "paused_unix_nanos": one.paused_unix_nanos,
    })
}

impl Debugging {
    /// [`state`] at this node.
    ///
    /// # Errors
    ///
    /// As [`state`].
    pub fn state(&self, message: &Value) -> Result<Value, String> {
        let asked: Asked = asked(message)?;
        if let Some(after) = asked.after {
            let within = asked.within_ms.map_or(LONGEST_WAIT, Duration::from_millis);
            self.waited(after, within.min(LONGEST_WAIT))?;
        }
        let standing = self.read(Read {
            which: Which::Paused,
            after: asked.paused_after,
            most: asked.most.unwrap_or(PAGE).min(PAGE),
        })?;
        Ok(said(self, &standing))
    }

    /// [`set`] at this node.
    ///
    /// # Errors
    ///
    /// As [`set`].
    pub fn set_as(&self, message: &Value, who: &str) -> Result<Value, String> {
        let set: Set = asked(message)?;
        let id = set.id.as_deref();
        let journey = set.journey.as_deref();
        let breakpoint = Breakpoint {
            id: id.map_or(Ok(0), |id| identifier(id, "breakpoint"))?,
            scope: set.scope,
            expression: set.expression.filter(|text| !text.trim().is_empty()),
            from_hit: set.from_hit,
            all: set.all,
            journey: journey.map(|id| identifier(id, "Journey")).transpose()?,
            ..Breakpoint::default()
        };
        let (id, said) = self.set(breakpoint, who)?;
        Ok(json!({ "id": format!("{id:032x}"), "said": said }))
    }

    /// [`journey`] at this node.
    ///
    /// # Errors
    ///
    /// As [`journey`].
    pub fn journey(&self, message: &Value, who: &str) -> Result<Value, String> {
        let one: One = asked(message)?;
        let id = identifier(&one.journey, "Journey")?;
        let read = Read {
            which: Which::One(id),
            ..Read::default()
        };
        let standing = self.read(read)?;
        let paused = standing.paused.first();
        let paused = paused.filter(|paused| !paused.goes_on(&standing.activation));
        let Some(paused) = paused else {
            let id = XmipJourneyId::new(id);
            return Err(format!("REFUSED: the Journey {id} is not paused"));
        };
        let answer = self.opened(paused, (one.section, one.page))?;
        self.shown(paused, who);
        Ok(answer)
    }

    /// Waited for a change of the debugger past the revision `after`, for at
    /// most `within`, and no longer than this node runs.
    fn waited(&self, after: u64, within: Duration) -> Result<(), String> {
        let seen = [Position {
            watched: Watched::Debugger,
            at: after,
        }];
        let waiter = Arc::new(Waiter::new());
        {
            let mut asking = self.asking.locked();
            asking.retain(|held| held.strong_count() > 0);
            asking.push(Arc::downgrade(&waiter));
        }
        // Stopped before it was listed: nothing else would end its wait.
        if self.waiter.is_stopped() {
            return Ok(());
        }
        self.storage
            .wait_queues(&seen, (within, 0), &waiter)
            .map(drop)
            .map_err(|why| format!("FAILED: the debugger could not be waited on: {why}"))
    }

    /// `paused` opened: its Message as the Ledger keeps it, and one page of
    /// the content of its Section `section`, a page as long as the chunks
    /// the Ledger keeps a Stream in.
    fn opened(
        &self,
        paused: &XmipPausedJourney,
        (section, page): (usize, u32),
    ) -> Result<Value, String> {
        let failed = |why: persist::PersistError| {
            format!("FAILED: the paused Journey could not be read: {why}")
        };
        let refused = |why: String| format!("REFUSED: {why}");
        let id = XmipMessageId::new(paused.message);
        let record = self.storage.read_message(id).map_err(failed)?;
        let record =
            record.ok_or_else(|| refused(format!("the Message {id} is not in the Ledger")))?;
        let referred = |stream| Chunks::referred(&self.storage, stream);
        let message = XmipMessage::from_record(&record.body, referred)
            .map_err(|why| refused(format!("the Message {id} cannot be read: {why}")))?;
        let context: Vec<Value> = message
            .context()
            .iter()
            .map(|(name, value)| json!({ "name": name, "value": value.text() }))
            .collect();
        let properties: Vec<Value> = self
            .gathering
            .get()
            .and_then(|gathering| gathering.promote(&message).ok())
            .map_or_default(|promoted| {
                let named = |name: &&str| json!({ "name": name, "value": promoted.get(name) });
                promoted.names().iter().map(named).collect()
            });
        let sections: Vec<Value> = message
            .sections()
            .iter()
            .map(|section| {
                json!({
                    "name": section.name(),
                    "media_type": section.stream().media_type(),
                    "encoding": section.stream().encoding().map(codec::encoding::Encoding::name),
                    "length": section.stream().length(),
                })
            })
            .collect();
        let Some(read) = message.sections().get(section) else {
            return Err(refused(format!(
                "the Message {id} has no Section {section}"
            )));
        };
        let stream = read.stream().id();
        let pages = self.storage.read_stream(stream).map_err(failed)?;
        let pages = pages.map_or(0, |record| record.chunks);
        let chunk = self.storage.read_chunk(stream, page).map_err(failed)?;
        let Some(chunk) = chunk.filter(|_| page < pages) else {
            return Err(refused(format!(
                "the content of the Section {section} has {pages} pages, and no page {page}"
            )));
        };
        Ok(json!({
            "paused": paused_as(paused),
            "context": context,
            "properties": properties,
            "sections": sections,
            "content": {
                "section": section,
                "page": page,
                "pages": pages,
                "base64": codec::base64::encode(&chunk.bytes),
            },
        }))
    }
}
