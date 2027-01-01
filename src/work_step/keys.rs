//! A Message's key in a Correlation: the tuple of the values its set's
//! keys read, each read as a Subscription's filter reads a name (ADR-0024
//! and ADR-0066, amendments 2026-10-22).
//!
//! The owner, 2026-10-22: *Equal values in a correlation set (aka
//! hashtable) go in the same queue, different values go parallel depending
//! on the value in the correlation set.* So a key is the whole tuple,
//! written out in full, and two keys are the same only where every value
//! is: the identifier a key is kept by is named from that text, and the
//! text is kept with it ([`ResolvedSet::text`]).

use std::borrow::Cow;
use std::fmt::Write as _;

use journey::{Received, XmipJourneyCreation, XmipJourneyStanding};
use message::XmipMessage;
use route::{Gathering, Promoted};

pub use configure::correlation::{KeyWord, XmipJourneyValue};

/// What a key reads of a Journey: where its Stream came in, what it is
/// created with and the Work Process it is in, each where there is one. Read
/// alike before the Journey is made and wherever it stands after.
#[derive(Clone, Copy, Debug)]
pub struct Keyed<'a> {
    received: Option<&'a Received>,
    creation: Option<&'a XmipJourneyCreation>,
    work_process: Option<&'a str>,
}

impl<'a> Keyed<'a> {
    /// The value `value` the Journey carries, where it carries one.
    pub(crate) fn value(self, value: &XmipJourneyValue) -> Option<String> {
        match value {
            XmipJourneyValue::Origin => self.received.map(|r| r.origin.to_string()),
            XmipJourneyValue::Subscription => {
                self.creation.map(|o| o.cause().subscription_id.clone())
            }
            XmipJourneyValue::Previous => self
                .creation?
                .previous_journey_id()
                .map(|id| id.value().to_string()),
            XmipJourneyValue::SendPort => self.creation?.send_port.clone(),
            XmipJourneyValue::Depth => self.creation.map(|o| o.depth().to_string()),
            XmipJourneyValue::Property(name) => {
                let value = self.creation?.context().get(name)?;
                value.text().map(Cow::into_owned)
            }
        }
    }

    /// The Work Process it is in, where it is in one.
    pub(crate) const fn work_process(self) -> Option<&'a str> {
        self.work_process
    }
}

impl<'a> From<&'a Received> for Keyed<'a> {
    /// A Stream received, no Journey created over it yet.
    fn from(received: &'a Received) -> Self {
        Self {
            received: Some(received),
            creation: None,
            work_process: None,
        }
    }
}

impl<'a> From<&'a XmipJourneyCreation> for Keyed<'a> {
    fn from(creation: &'a XmipJourneyCreation) -> Self {
        Self {
            received: creation.received.as_ref(),
            creation: Some(creation),
            work_process: None,
        }
    }
}

impl<'a> From<&'a XmipJourneyStanding> for Keyed<'a> {
    fn from(journey: &'a XmipJourneyStanding) -> Self {
        Self {
            work_process: journey.work_process(),
            ..Self::from(&***journey)
        }
    }
}

/// A Correlation, its keys read once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSet {
    pub name: String,
    pub keys: Vec<KeyWord>,
}

impl ResolvedSet {
    /// The set `name` of `keys`.
    ///
    /// # Errors
    /// A key that is no key word, or no key at all.
    pub fn read(name: &str, keys: &[String]) -> Result<Self, String> {
        if keys.is_empty() {
            return Err(format!("the Correlation '{name}' has no key"));
        }
        let keys = keys
            .iter()
            .map(|key| KeyWord::read(key))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|why| format!("the Correlation '{name}': {why}"))?;
        Ok(Self {
            name: name.to_string(),
            keys,
        })
    }

    /// The names its keys read of a Message and its Stream, for a gathering.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.keys.iter().filter_map(KeyWord::context)
    }

    /// The key of `read`, a Journey, and its Message in this set, written out in
    /// full: each value, in order, its length before it, so no two tuples
    /// write the same text.
    ///
    /// # Errors
    /// The key part it lacks, in words naming it and the set.
    pub fn text(
        &self,
        read: Keyed<'_>,
        promoted: &Promoted,
        work_process: &str,
    ) -> Result<String, String> {
        let mut text = String::new();
        for key in &self.keys {
            let owned;
            let value = match key {
                KeyWord::ReceiveLocation => read.received.map(|r| r.location.as_str()),
                KeyWord::ReceivePort => read.received.map(|r| r.port.as_str()),
                KeyWord::WorkProcess => Some(work_process),
                KeyWord::SendPortGroup => {
                    let group = read.creation.and_then(|creation| creation.group.as_ref());
                    group.map(|group| group.name.as_str())
                }
                KeyWord::SendPort => read.creation.and_then(|o| o.send_port.as_deref()),
                KeyWord::Context(name) => promoted.get(name),
                KeyWord::Journey(value) => {
                    owned = read.value(value);
                    owned.as_deref()
                }
            };
            let Some(value) = value else {
                return Err(format!(
                    "the Message carries no {}, which the Correlation '{}' keys by",
                    key.shown(),
                    self.name
                ));
            };
            #[expect(
                clippy::let_underscore_must_use,
                reason = "a write to a String never fails"
            )]
            let _ = write!(text, "{}:{value};", value.len());
        }
        Ok(text)
    }
}

/// The values a key [`ResolvedSet::text`] wrote, as a surface shows them:
/// each in order, `, ` between; the text as it is where it is no such key.
#[must_use]
pub fn shown(text: &str) -> String {
    let mut values = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        let Some((length, after)) = rest.split_once(':') else {
            return text.to_string();
        };
        let Some(value) = length.parse::<usize>().ok().and_then(|n| after.get(..n)) else {
            return text.to_string();
        };
        let Some(next) = after[value.len()..].strip_prefix(';') else {
            return text.to_string();
        };
        values.push(value);
        rest = next;
    }
    values.join(", ")
}

/// What `message` gives the names `gathering` reads, or why not.
///
/// # Errors
/// A route technology refused the Message, in words.
pub(super) fn promoted(gathering: &Gathering, message: &XmipMessage) -> Result<Promoted, String> {
    gathering.promote(message).map_err(|why| why.to_string())
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    #[test]
    fn a_key_word_reads_as_the_artifact_or_a_context_name() {
        assert_eq!(KeyWord::read("receive-port"), Ok(KeyWord::ReceivePort));
        assert_eq!(
            KeyWord::read("message.Client"),
            Ok(KeyWord::Context("message.Client".into()))
        );
        assert_matches!(KeyWord::read("journey.Step.One"), Err(_));
        assert_matches!(ResolvedSet::read("Empty", &[]), Err(_));
    }

    #[test]
    fn a_journey_key_reads_what_the_journey_carries() {
        use journey::{ChainCause, ChainLimit, XmipJourney, XmipJourneyMessageRef};
        use xcore::{XmipJourneyId, XmipMessageId, XmipStreamId};
        let over = XmipJourneyMessageRef {
            message_id: XmipMessageId::new(1),
            stream_id: XmipStreamId::new(2),
        };
        let cause = ChainCause::subscription("billing");
        let id = XmipJourneyId::new(7);
        let mut first = XmipJourneyCreation::matched(id, cause.clone(), over);
        first.received = Some(Received {
            location: "In".into(),
            port: "Orders".into(),
            origin: 42,
            sequences: Vec::new(),
            skips: false,
        });
        let next = XmipJourneyCreation::following(
            XmipJourneyId::new(8),
            &XmipJourney::create(first.clone()),
            cause,
            ChainLimit::DEFAULT,
            over,
        )
        .expect("within the limit");
        let set = ResolvedSet::read(
            "Batch",
            &[
                "journey.origin".into(),
                "journey.subscription".into(),
                "journey.previous".into(),
                "journey.depth".into(),
            ],
        )
        .expect("reads");
        let text = set
            .text((&next).into(), &Promoted::default(), "")
            .expect("every value");
        assert_eq!(text, "2:42;7:billing;1:7;1:1;");
        assert_eq!(shown(&text), "42, billing, 7, 1");
        assert_eq!(shown("3:a;b;"), "a;b", "a value holding the separators");
        assert_eq!(shown("not a key"), "not a key");
        let refused = set
            .text((&first).into(), &Promoted::default(), "")
            .expect_err("the first Journey follows none");
        assert!(refused.contains("journey.previous"), "{refused}");
    }
}
