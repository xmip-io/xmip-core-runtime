//! The calls run on bounded Messages. On receive only the final rewritten
//! Stream needs a Ledger write; on send nothing is written, and a try again
//! runs them again. No configured calls means no buffer or extra I/O.

use std::io::{self, Read, Write};

use message::{Message, MessageCreationSource, MessageSection};
use stream::Stream;
use xcore::{MessageId, SectionId, StreamId};

#[cfg(feature = "dynamic-loading")]
use super::opening::OWN;
use super::{Action, Check, Contracts};
use crate::budget::Ceiling;
use crate::message_path::Runtime;
use crate::outcome::{Arrived, Refused};

struct Output {
    bytes: Vec<u8>,
    ceiling: Ceiling,
}

impl Output {
    const fn new(ceiling: Ceiling) -> Self {
        Self {
            bytes: Vec::new(),
            ceiling,
        }
    }
}

impl Write for Output {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let length = self.bytes.len().saturating_add(buf.len());
        if length as u64 > self.ceiling.bytes() {
            return Err(io::Error::other("a step exceeded its byte ceiling"));
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Check {
    // Never echo content or unit diagnostics into audit or the response.
    fn refused(&self) -> Refused {
        Refused::Contract(format!("{} rejected the Message", self.at))
    }

    fn apply(
        &self,
        runtime: &Runtime<'_>,
        message: Message,
        ceiling: Ceiling,
    ) -> Result<Message, Refused> {
        let source = &message.sections()[0].stream;
        let changed = match self.action.as_ref() {
            Action::Prepare(_) | Action::Debatch(_) => return Ok(message),
            Action::Validate(contract) => {
                let result = contract
                    .validate(source)
                    .map_err(|_private| self.refused())?;
                if !result.valid || !result.issues.is_empty() {
                    return Err(self.refused());
                }
                return Ok(message);
            }
            Action::Promote(unit, _) => {
                let value = unit
                    .read(&path::Content::of(source), message.context())
                    .map_err(|_private| self.refused())?;
                let Some(value) = value else {
                    return Ok(message);
                };
                let context = message.context().clone().with_value(unit.property(), value);
                return Ok(message.assigned(MessageId::new(runtime.ids.next_u128()), context));
            }
            #[cfg(feature = "dynamic-loading")]
            Action::Promoted(unit) => {
                let read = source.reader().map_err(|_private| self.refused());
                let values = read.and_then(|mut content| {
                    let promoted = unit.promote(&mut content);
                    promoted.map_err(|_private| self.refused())
                })?;
                if values.is_empty() {
                    return Ok(message);
                }
                let mut context = message.context().clone();
                for (property, value) in values {
                    // What a unit promotes is known only as it runs.
                    if property.starts_with(OWN) {
                        return Err(self.refused());
                    }
                    context = context.with_value(property, value);
                }
                return Ok(message.assigned(MessageId::new(runtime.ids.next_u128()), context));
            }
            Action::Transform(unit, _, media) => {
                let media = media.map(str::to_string);
                self.transformed(unit.as_ref(), runtime, (&message, media), ceiling)?
            }
            #[cfg(feature = "dynamic-loading")]
            Action::Rewrite(unit) => {
                let media = source.media_type().map(str::to_string);
                self.transformed(unit.as_ref(), runtime, (&message, media), ceiling)?
            }
            Action::Demote(unit) => {
                if !message.context().contains_key(&unit.context_key) {
                    return Ok(message);
                }
                let mut rewrite =
                    path::Rewriting::of(source, StreamId::new(runtime.ids.next_u128()));
                demote::apply_to_structure(
                    message.context(),
                    &mut rewrite,
                    std::slice::from_ref(unit),
                )
                .map_err(|_private| self.refused())?;
                rewrite.finish().map_err(|_private| self.refused())?
            }
        };
        ceiling.admits(changed.length()).map_err(Refused::Ceiling)?;
        Ok(rewritten(runtime, &message, changed))
    }

    /// What `unit` makes of the content of `message`, of the type `media`.
    fn transformed(
        &self,
        unit: &dyn transform::Transform,
        runtime: &Runtime<'_>,
        (message, media): (&Message, Option<String>),
        ceiling: Ceiling,
    ) -> Result<Stream, Refused> {
        let mut output = Output::new(ceiling);
        let mut input = message.sections()[0]
            .stream
            .reader()
            .map_err(|_private| self.refused())?;
        unit.transform(message, &mut input, &mut output)
            .map_err(|_private| self.refused())?;
        let stream = StreamId::new(runtime.ids.next_u128());
        Ok(Stream::new(stream, output.bytes, media))
    }
}

/// `message` with `content` as its one Section.
fn rewritten(runtime: &Runtime<'_>, message: &Message, content: Stream) -> Message {
    let section = MessageSection {
        section_id: SectionId::new(runtime.ids.next_u128()),
        name: None,
        stream: content,
        contract: None,
    };
    message.transformed(
        MessageId::new(runtime.ids.next_u128()),
        vec![section],
        message.context().clone(),
        MessageCreationSource::Transformation,
    )
}

/// Why a Message is not sent as its steps would have it, and whether
/// another try may come to something else.
#[derive(Debug)]
pub(crate) struct Unsent {
    pub(crate) retryable: bool,
    pub(crate) detail: String,
}

// A broken Ledger read is an operational failure, even when the unit
// translates an I/O error into a generic preparation refusal.
struct Input<'a> {
    reader: Box<dyn Read + Send + 'a>,
    failure: Option<String>,
}

impl Read for Input<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.reader.read(bytes).inspect_err(|why| {
            if why.kind() != io::ErrorKind::Interrupted {
                self.failure = Some(why.to_string());
            }
        })
    }
}

impl Contracts {
    pub(crate) fn prepare(
        &self,
        runtime: &Runtime<'_>,
        mut source: Stream,
        private: Option<&crate::message_path::Source>,
        ceiling: Ceiling,
    ) -> Result<Stream, Box<Arrived>> {
        for check in &self.0 {
            let Action::Prepare(unit) = check.action.as_ref() else {
                break;
            };
            let failed = |reason| Box::new(Arrived::Failed { reason });
            let mut input = Input {
                reader: source.reader().map_err(|why| failed(why.to_string()))?,
                failure: None,
            };
            let mut output = crate::ledger::Sink::new(
                runtime.storage.as_ref(),
                StreamId::new(runtime.ids.next_u128()),
                runtime.chunk,
                ceiling.bytes(),
            )
            .staging(private);
            let prepared = unit.prepare(&mut input, &mut output);
            if let Some(reason) = input.failure.take().or_else(|| output.failure.take()) {
                return Err(failed(reason));
            }
            drop(input);
            if prepared.is_err() || output.exceeded {
                return Err(Box::new(Arrived::Refused {
                    reason: check.refused(),
                }));
            }
            source = output
                .finish()
                .map_err(failed)?
                .stream(runtime.storage, None)
                .whole_within(ceiling.bytes());
        }
        Ok(source)
    }

    pub(crate) fn process(
        &self,
        runtime: &Runtime<'_>,
        mut message: Message,
        private: Option<&crate::message_path::Source>,
        ceiling: Ceiling,
    ) -> Result<Message, Box<Arrived>> {
        if self.0.is_empty() {
            return Ok(message);
        }
        let original = message.sections()[0].stream.id();
        for check in &self.0 {
            message = check
                .apply(runtime, message, ceiling)
                .map_err(|reason| Box::new(Arrived::Refused { reason }))?;
        }
        let payload = &message.sections()[0].stream;
        if payload.id() != original && self.debatching().is_none() {
            keep(runtime, payload, private)?;
        }
        Ok(message)
    }

    /// What `message` is sent as: its content, read whole, through each call
    /// in order. It is held in memory, at most `ceiling` of it.
    pub(crate) fn sent(
        &self,
        runtime: &Runtime<'_>,
        message: &Message,
        ceiling: Ceiling,
    ) -> Result<Stream, Unsent> {
        let refused = |reason: Refused| Unsent {
            retryable: false,
            detail: reason.to_string(),
        };
        let mut whole = Output::new(ceiling);
        let share = runtime.send.share();
        io::copy(&mut share.sections(message.sections()), &mut whole).map_err(|why| Unsent {
            retryable: true,
            detail: why.to_string(),
        })?;
        let sections = message.sections();
        let media = sections.first().and_then(|one| one.stream.media_type());
        let content = |bytes, media: Option<&str>| {
            let stream = StreamId::new(runtime.ids.next_u128());
            Stream::new(stream, bytes, media.map(str::to_string))
        };
        let mut message = rewritten(runtime, message, content(whole.bytes, media));
        for check in &self.0 {
            if let Action::Prepare(unit) = check.action.as_ref() {
                let mut output = Output::new(ceiling);
                let prepared = message.sections()[0]
                    .stream
                    .reader()
                    .is_ok_and(|mut input| unit.prepare(&mut input, &mut output).is_ok());
                if !prepared {
                    return Err(refused(check.refused()));
                }
                message = rewritten(runtime, &message, content(output.bytes, None));
            } else {
                message = check.apply(runtime, message, ceiling).map_err(refused)?;
            }
        }
        Ok(message.sections()[0].stream.clone())
    }
}

fn keep(
    runtime: &Runtime<'_>,
    payload: &Stream,
    private: Option<&crate::message_path::Source>,
) -> Result<(), Box<Arrived>> {
    let mut bytes = payload.reader().map_err(|why| {
        Box::new(Arrived::Failed {
            reason: why.to_string(),
        })
    })?;
    crate::ledger::write_digested(
        runtime.storage.as_ref(),
        payload.id(),
        &mut bytes,
        runtime.chunk,
        private,
    )
    .map_err(|reason| Box::new(Arrived::Failed { reason }))?;
    Ok(())
}
