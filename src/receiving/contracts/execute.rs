//! The calls run on bounded Messages. On receive only the final rewritten
//! Stream needs a Ledger write; on send (`super::leaving`) nothing is written. No configured calls means no buffer or extra I/O.

use std::io::{self, Read, Write};

use message::{XmipMessage, XmipMessageCreationSource, XmipMessageSection};
use stream::{BaseStream, KeptForms, XmipStream};
use xcore::{SectionId, Word, XmipMessageId, XmipStreamId};

use super::{Action, Check, Contracts};
use crate::budget::Ceiling;
use crate::encoding::{Head, made};
use crate::ledger::{write_digested, write_held};
use crate::message_path::Runtime;
use crate::outcome::{Arrived, Refused};
use crate::split::Part;
#[cfg(feature = "dynamic-loading")]
use context::property::OWN;

pub(super) struct Output {
    pub(super) bytes: Vec<u8>,
    ceiling: Ceiling,
}

impl Output {
    pub(super) const fn new(ceiling: Ceiling) -> Self {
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
    pub(super) fn prepares(&self) -> bool {
        matches!(self.action.as_ref(), Action::Prepare(_))
    }

    // Never echo content or unit diagnostics into audit or the response.
    pub(super) fn refused(&self) -> Refused {
        Refused::Contract(format!("{} rejected the Message", self.at))
    }

    /// `source` as a step reads it: in UTF-8 where it says an encoding, and
    /// what it is parsed into kept in `forms` for the steps after it.
    fn text<'a>(
        &self,
        source: &'a BaseStream,
        forms: &mut Option<KeptForms>,
    ) -> Result<&'a BaseStream, Refused> {
        source
            .utf8()
            .inspect(|text| *forms = Some(text.keep_forms()))
            .map_err(|refused| match (refused, source.encoding()) {
                (stream::TextError::NotEncoded(_), Some(encoding)) => Refused::Contract(format!(
                    "{} cannot read the Message: it is not {}, the encoding it arrived in",
                    self.at,
                    encoding.name()
                )),
                _ => self.refused(),
            })
    }

    pub(super) fn apply(
        &self,
        runtime: &Runtime<'_>,
        message: XmipMessage,
        ceiling: Ceiling,
        forms: &mut Option<KeptForms>,
    ) -> Result<XmipMessage, Refused> {
        let source = &message.sections()[0].stream();
        let changed = match self.action.as_ref() {
            Action::Prepare(_) | Action::Debatch(_) => return Ok(message),
            Action::Validate(contract) => {
                let result = contract
                    .validate(self.text(source, forms)?)
                    .map_err(|_private| self.refused())?;
                if !result.valid || !result.issues.is_empty() {
                    return Err(self.refused());
                }
                return Ok(message);
            }
            Action::Promote(unit, _) => {
                let value = unit
                    .read(
                        &path::Content::of(self.text(source, forms)?),
                        message.context(),
                    )
                    .map_err(|_private| self.refused())?;
                let Some(value) = value else {
                    return Ok(message);
                };
                let context = message
                    .context()
                    .following([(unit.property().clone(), value)]);
                return Ok(message.assigned(XmipMessageId::new(runtime.ids.next_u128()), context));
            }
            #[cfg(feature = "dynamic-loading")]
            Action::Promoted(unit) => {
                let text = self.text(source, forms)?;
                let read = text.reader().map_err(|_private| self.refused());
                let values = read.and_then(|mut content| {
                    let promoted = unit.promote(&mut content);
                    promoted.map_err(|_private| self.refused())
                })?;
                if values.is_empty() {
                    return Ok(message);
                }
                // What a unit promotes is known only as it runs.
                if values.iter().any(|(name, _)| name.starts_with(OWN)) {
                    return Err(self.refused());
                }
                let context = message.context().following(values);
                return Ok(message.assigned(XmipMessageId::new(runtime.ids.next_u128()), context));
            }
            Action::Transform(unit, _, media) => {
                let media = media.map(Word::known);
                let text = self.text(source, forms)?;
                self.transformed(unit.as_ref(), runtime, (&message, text, media), ceiling)?
            }
            #[cfg(feature = "dynamic-loading")]
            Action::Rewrite(unit) => {
                let media = source.shared_media_type();
                let text = self.text(source, forms)?;
                self.transformed(unit.as_ref(), runtime, (&message, text, media), ceiling)?
            }
            Action::Demote(unit) => {
                if !message.context().contains_key(&unit.context_key) {
                    return Ok(message);
                }
                let mut rewrite =
                    path::Rewriting::of(source, XmipStreamId::new(runtime.ids.next_u128()));
                demote::apply_to_structure(
                    message.context(),
                    &mut rewrite,
                    std::slice::from_ref(unit),
                )
                .map_err(|_private| self.refused())?;
                rewrite.finish().map_err(|_private| self.refused())?
            }
        };
        // A next Stream is parsed anew, and nothing reads this one again.
        *forms = None;
        ceiling.admits(changed.length()).map_err(Refused::Ceiling)?;
        Ok(rewritten(runtime, &message, changed))
    }

    /// What `unit` makes of `text`, the content of `message`, of the type
    /// `media`.
    fn transformed(
        &self,
        unit: &dyn transform::Transform,
        runtime: &Runtime<'_>,
        (message, text, media): (&XmipMessage, &BaseStream, Option<Word>),
        ceiling: Ceiling,
    ) -> Result<XmipStream, Refused> {
        let mut output = Output::new(ceiling);
        let from = message.sections()[0].stream();
        unit.transform_stream(message, text, &mut output)
            .map_err(|_private| self.refused())?;
        let stream = XmipStreamId::new(runtime.ids.next_u128());
        let encoding = made(&output.bytes);
        let base = BaseStream::new(output.bytes, media)
            .written_in(encoding)
            .with_context_of(from);
        Ok(XmipStream::of(stream, Some(from.id()), base))
    }
}

/// `message` with `content` as its one Section.
pub(super) fn rewritten(
    runtime: &Runtime<'_>,
    message: &XmipMessage,
    content: XmipStream,
) -> XmipMessage {
    let section =
        XmipMessageSection::new(SectionId::new(runtime.ids.next_u128()), None, content, None);
    message.transformed(
        XmipMessageId::new(runtime.ids.next_u128()),
        vec![section],
        message.shared_context(),
        XmipMessageCreationSource::Transformation,
    )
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
        ((mut id, mut source), mut head): (Part, Head),
        private: Option<&crate::message_path::Source>,
        ceiling: Ceiling,
    ) -> Result<(Part, Head), Box<Arrived>> {
        for check in &self.0 {
            let Action::Prepare(unit) = check.action.as_ref() else {
                break;
            };
            let failed = |reason| Box::new(Arrived::Failed { reason });
            let mut input = Input {
                reader: source.reader().map_err(|why| failed(why.to_string()))?,
                failure: None,
            };
            id = XmipStreamId::new(runtime.ids.next_u128());
            let mut output = crate::ledger::Sink::new(
                runtime.storage.as_ref(),
                id,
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
            head = output.head;
            source = output
                .finish()
                .map_err(failed)?
                .base(runtime.storage, ceiling);
        }
        Ok(((id, source), head))
    }

    /// `message` through each call in order, and what its content was parsed
    /// into, for the routing that reads it next.
    pub(crate) fn process(
        &self,
        runtime: &Runtime<'_>,
        mut message: XmipMessage,
        private: Option<&crate::message_path::Source>,
        ceiling: Ceiling,
    ) -> Result<(XmipMessage, Option<KeptForms>), Box<Arrived>> {
        let mut forms = None;
        if self.0.is_empty() {
            return Ok((message, forms));
        }
        let original = message.sections()[0].stream().id();
        for check in &self.0 {
            message = check
                .apply(runtime, message, ceiling, &mut forms)
                .map_err(|reason| Box::new(Arrived::Refused { reason }))?;
        }
        let payload = &message.sections()[0].stream();
        if payload.id() != original && self.debatching().is_none() {
            keep(runtime, payload, private)?;
        }
        Ok((message, forms))
    }
}

fn keep(
    runtime: &Runtime<'_>,
    payload: &XmipStream,
    private: Option<&crate::message_path::Source>,
) -> Result<(), Box<Arrived>> {
    let (storage, chunk) = (runtime.storage.as_ref(), runtime.chunk);
    let written = match payload.in_memory() {
        Some(bytes) => write_held(storage, payload.id(), bytes.clone(), chunk, private),
        None => payload
            .reader()
            .map_err(|why| why.to_string())
            .and_then(|mut bytes| {
                write_digested(storage, payload.id(), &mut bytes, chunk, private)
            }),
    };
    written.map_err(|reason| Box::new(Arrived::Failed { reason }))?;
    Ok(())
}
