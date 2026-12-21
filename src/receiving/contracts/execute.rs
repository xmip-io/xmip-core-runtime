//! Receive steps on bounded Messages. Only the final rewritten Stream
//! needs a Ledger write. No configured calls means no buffer or extra I/O.

use std::io::{self, Cursor, Write};

use message::{Message, MessageCreationSource, MessageSection};
use stream::Stream;
use xcore::{MessageId, SectionId, StreamId};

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
            return Err(io::Error::other("receive step exceeded its byte ceiling"));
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
            Action::Transform(unit, _, media) => {
                let mut output = Output::new(ceiling);
                let mut input = source.reader().map_err(|_private| self.refused())?;
                unit.transform(&message, &mut input, &mut output)
                    .map_err(|_private| self.refused())?;
                Stream::new(
                    StreamId::new(runtime.ids.next_u128()),
                    output.bytes,
                    Some((*media).to_string()),
                )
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
        let section = MessageSection {
            section_id: SectionId::new(runtime.ids.next_u128()),
            name: None,
            stream: changed,
            contract: None,
        };
        Ok(message.transformed(
            MessageId::new(runtime.ids.next_u128()),
            vec![section],
            message.context().clone(),
            MessageCreationSource::Transformation,
        ))
    }
}

impl Contracts {
    pub(crate) fn prepare(
        &self,
        runtime: &Runtime<'_>,
        mut source: Stream,
        ceiling: Ceiling,
    ) -> Result<Stream, Box<Arrived>> {
        for check in &self.0 {
            let Action::Prepare(unit) = check.action.as_ref() else {
                break;
            };
            let bytes = source.load().map_err(|why| {
                Box::new(Arrived::Failed {
                    reason: why.to_string(),
                })
            })?;
            let mut input = Cursor::new(bytes);
            let mut output = Output::new(ceiling);
            unit.prepare(&mut input, &mut output).map_err(|_private| {
                Box::new(Arrived::Refused {
                    reason: check.refused(),
                })
            })?;
            source = Stream::new(StreamId::new(runtime.ids.next_u128()), output.bytes, None);
            keep(runtime, &source)?;
        }
        Ok(source)
    }

    pub(crate) fn process(
        &self,
        runtime: &Runtime<'_>,
        mut message: Message,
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
        if payload.id() != original && self.records().is_none() {
            keep(runtime, payload)?;
        }
        Ok(message)
    }
}

fn keep(runtime: &Runtime<'_>, payload: &Stream) -> Result<(), Box<Arrived>> {
    let mut bytes = payload.reader().map_err(|why| {
        Box::new(Arrived::Failed {
            reason: why.to_string(),
        })
    })?;
    crate::ledger::write_stream(
        runtime.storage.as_ref(),
        payload.id(),
        &mut bytes,
        runtime.chunk,
    )
    .map_err(|reason| Box::new(Arrived::Failed { reason }))?;
    Ok(())
}
