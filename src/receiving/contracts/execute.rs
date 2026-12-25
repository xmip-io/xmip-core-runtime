//! Receive steps on bounded Messages. Only the final rewritten Stream
//! needs a Ledger write. No configured calls means no buffer or extra I/O.

use std::io::{self, Read, Write};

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
        self.recognize(&message, ceiling)?;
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
            keep(runtime, payload, private)?;
        }
        Ok(message)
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
