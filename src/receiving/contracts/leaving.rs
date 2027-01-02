//! What a Send Port and its Send Location make of a Message before their
//! transport sends it. Nothing is written, and a try again runs them again.

use std::io;

use codec::encoding::Encoding;
use message::XmipMessage;
use stream::{BaseStream, XmipStream};
use xcore::{XmipMessageId, XmipStreamId};

use super::execute::{Output, rewritten};
use super::{Action, Check, Contracts};
use crate::budget::Ceiling;
use crate::encoding::Leaving;
use crate::message_path::Runtime;
use crate::outcome::Refused;

/// Why a Message is not sent as its steps would have it, and whether
/// another try may come to something else.
#[derive(Debug)]
pub(crate) struct Unsent {
    pub(crate) retryable: bool,
    pub(crate) detail: String,
}

impl Contracts {
    /// What `message` is sent as: its content, read whole, through each call
    /// in order. It is held in memory, at most `ceiling` of it. Its text is
    /// put into the encoding it leaves in — `said`, its Send Location's
    /// (`crate::encoding`) — once its content is made and before the first
    /// Preparation Step, which compresses, signs or encrypts what the far
    /// end reads; a step that encodes text itself takes it in UTF-8.
    ///
    /// Beside it, the Message that leaves: `message` itself, unless a step
    /// made a new one of it.
    pub(crate) fn sent(
        &self,
        runtime: &Runtime<'_>,
        message: &XmipMessage,
        said: Option<Encoding>,
        ceiling: Ceiling,
    ) -> Result<(XmipMessageId, XmipStream), Unsent> {
        let refused = |reason: Refused| Unsent {
            retryable: false,
            detail: reason.to_string(),
        };
        let mut whole = Output::new(ceiling);
        let share = runtime.send.share();
        // Sections in more than one encoding are made one content in UTF-8.
        let mixed = Leaving::of(Some(Encoding::UTF_8), message).filter(Leaving::mixes);
        let copied = match &mixed {
            Some(leaving) => io::copy(&mut leaving.reader(share, message.sections()), &mut whole),
            None => io::copy(&mut share.sections(message.sections()), &mut whole),
        };
        copied.map_err(|why| Unsent {
            retryable: why.kind() != io::ErrorKind::InvalidData,
            detail: why.to_string(),
        })?;
        let sections = message.sections();
        let media = sections
            .first()
            .and_then(|one| one.stream().shared_media_type());
        let encoding = match mixed {
            Some(_) => Some(Encoding::UTF_8),
            None => sections.first().and_then(|one| one.stream().encoding()),
        };
        let said = if self.encodes() {
            Some(Encoding::UTF_8)
        } else {
            said
        };
        let mut whole = BaseStream::new(whole.bytes, media).written_in(encoding);
        let first = sections.first().map(message::XmipMessageSection::stream);
        if let Some(first) = first {
            whole = whole.with_context_of(first);
        }
        let id = XmipStreamId::new(runtime.ids.next_u128());
        let whole = XmipStream::of(id, first.map(XmipStream::id), whole);
        let routed = message.message_id();
        let mut message = rewritten(runtime, message, whole);
        let gathered = message.message_id();
        // Every Preparation Step stands after the last step that works on the
        // Message (`Contracts::opened`).
        let last = self.0.iter().position(Check::prepares);
        let (steps, preparing) = self.0.split_at(last.unwrap_or(self.0.len()));
        let mut forms = None;
        for check in steps {
            message = check
                .apply(runtime, message, ceiling, &mut forms)
                .map_err(refused)?;
        }
        drop(forms);
        let leaves = match message.message_id() {
            id if id == gathered => routed,
            made => made,
        };
        // From here on it is the outgoing stream, prepared for the far end. The
        // Message is the same before and after (the owner, 2026-10-09).
        let mut stream = encoded(runtime, &message, said, ceiling)?;
        for check in preparing {
            let Action::Prepare(unit) = check.action.as_ref() else {
                return Err(refused(check.refused()));
            };
            let mut output = Output::new(ceiling);
            let prepared = stream
                .reader()
                .is_ok_and(|mut input| unit.prepare(&mut input, &mut output).is_ok());
            if !prepared {
                return Err(refused(check.refused()));
            }
            let id = XmipStreamId::new(runtime.ids.next_u128());
            let base = BaseStream::new(output.bytes, None).with_context_of(&stream);
            stream = XmipStream::of(id, Some(stream.id()), base);
        }
        Ok((leaves, stream))
    }
}

/// The stream `message` leaves as: its one Section's, its text in the encoding it
/// leaves in. A next one names it, and the Message is the same.
fn encoded(
    runtime: &Runtime<'_>,
    message: &XmipMessage,
    said: Option<Encoding>,
    ceiling: Ceiling,
) -> Result<XmipStream, Unsent> {
    let made = message.sections()[0].stream();
    let Some(leaving) = Leaving::of(said, message) else {
        return Ok(made.clone());
    };
    let mut output = Output::new(ceiling);
    // Its content is what the steps made, held in memory and never kept.
    let written = made
        .reader()
        .and_then(|content| io::copy(&mut leaving.written(content), &mut output));
    written.map_err(|why| {
        let (retryable, detail) = leaving.failed(&why);
        Unsent { retryable, detail }
    })?;
    let media = made.shared_media_type();
    let stream = XmipStreamId::new(runtime.ids.next_u128());
    let base = BaseStream::new(output.bytes, media)
        .written_in(Some(leaving.to))
        .with_context_of(made);
    Ok(XmipStream::of(stream, Some(made.id()), base))
}
