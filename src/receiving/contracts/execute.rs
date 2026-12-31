//! The calls run on bounded Messages. On receive only the final rewritten
//! Stream needs a Ledger write; on send nothing is written, and a try again
//! runs them again. No configured calls means no buffer or extra I/O.

use std::io::{self, Read, Write};

use codec::encoding::Encoding;
use message::{XmipMessage, XmipMessageCreationSource, XmipMessageSection};
use stream::XmipStream;
use xcore::{SectionId, Word, XmipMessageId, XmipStreamId};

use super::{Action, Check, Contracts};
use crate::budget::Ceiling;
use crate::encoding::{Head, Leaving, made};
use crate::message_path::Runtime;
use crate::outcome::{Arrived, Refused};
#[cfg(feature = "dynamic-loading")]
use context::property::OWN;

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

    /// `source` as a step reads it: in UTF-8 where it says an encoding.
    fn text<'a>(&self, source: &'a XmipStream) -> Result<&'a XmipStream, Refused> {
        source
            .utf8()
            .map_err(|refused| match (refused, source.encoding()) {
                (stream::TextError::NotEncoded(_), Some(encoding)) => Refused::Contract(format!(
                    "{} cannot read the Message: it is not {}, the encoding it arrived in",
                    self.at,
                    encoding.name()
                )),
                _ => self.refused(),
            })
    }

    fn apply(
        &self,
        runtime: &Runtime<'_>,
        message: XmipMessage,
        ceiling: Ceiling,
    ) -> Result<XmipMessage, Refused> {
        let source = &message.sections()[0].stream;
        let changed = match self.action.as_ref() {
            Action::Prepare(_) | Action::Debatch(_) => return Ok(message),
            Action::Validate(contract) => {
                let result = contract
                    .validate(self.text(source)?)
                    .map_err(|_private| self.refused())?;
                if !result.valid || !result.issues.is_empty() {
                    return Err(self.refused());
                }
                return Ok(message);
            }
            Action::Promote(unit, _) => {
                let value = unit
                    .read(&path::Content::of(self.text(source)?), message.context())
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
                let text = self.text(source)?;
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
                self.transformed(unit.as_ref(), runtime, (&message, media), ceiling)?
            }
            #[cfg(feature = "dynamic-loading")]
            Action::Rewrite(unit) => {
                let media = source.shared_media_type();
                self.transformed(unit.as_ref(), runtime, (&message, media), ceiling)?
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
        ceiling.admits(changed.length()).map_err(Refused::Ceiling)?;
        Ok(rewritten(runtime, &message, changed))
    }

    /// What `unit` makes of the content of `message`, of the type `media`.
    fn transformed(
        &self,
        unit: &dyn transform::Transform,
        runtime: &Runtime<'_>,
        (message, media): (&XmipMessage, Option<Word>),
        ceiling: Ceiling,
    ) -> Result<XmipStream, Refused> {
        let mut output = Output::new(ceiling);
        let mut input = self
            .text(&message.sections()[0].stream)?
            .reader()
            .map_err(|_private| self.refused())?;
        unit.transform(message, &mut input, &mut output)
            .map_err(|_private| self.refused())?;
        let stream = XmipStreamId::new(runtime.ids.next_u128());
        let encoding = made(&output.bytes);
        Ok(XmipStream::new(stream, output.bytes, media).written_in(encoding))
    }
}

/// `message` with `content` as its one Section.
fn rewritten(runtime: &Runtime<'_>, message: &XmipMessage, content: XmipStream) -> XmipMessage {
    let section = XmipMessageSection {
        section_id: SectionId::new(runtime.ids.next_u128()),
        name: None,
        stream: content,
        contract: None,
    };
    message.transformed(
        XmipMessageId::new(runtime.ids.next_u128()),
        vec![section],
        message.shared_context(),
        XmipMessageCreationSource::Transformation,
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
        (mut source, mut head): (XmipStream, Head),
        private: Option<&crate::message_path::Source>,
        ceiling: Ceiling,
    ) -> Result<(XmipStream, Head), Box<Arrived>> {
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
                XmipStreamId::new(runtime.ids.next_u128()),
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
                .stream(runtime.storage, None)
                .whole_within(ceiling.bytes());
        }
        Ok((source, head))
    }

    pub(crate) fn process(
        &self,
        runtime: &Runtime<'_>,
        mut message: XmipMessage,
        private: Option<&crate::message_path::Source>,
        ceiling: Ceiling,
    ) -> Result<XmipMessage, Box<Arrived>> {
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
    /// in order. It is held in memory, at most `ceiling` of it. Its text is
    /// put into the encoding it leaves in — `said`, its Send Location's
    /// (`crate::encoding`) — once its content is made and before the first
    /// Preparation Step, which compresses, signs or encrypts what the far
    /// end reads; a step that encodes text itself takes it in UTF-8.
    pub(crate) fn sent(
        &self,
        runtime: &Runtime<'_>,
        message: &XmipMessage,
        said: Option<Encoding>,
        ceiling: Ceiling,
    ) -> Result<XmipStream, Unsent> {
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
            .and_then(|one| one.stream.shared_media_type());
        let encoding = match mixed {
            Some(_) => Some(Encoding::UTF_8),
            None => sections.first().and_then(|one| one.stream.encoding()),
        };
        let said = if self.encodes() {
            Some(Encoding::UTF_8)
        } else {
            said
        };
        let content = |bytes, media: Option<Word>| {
            let stream = XmipStreamId::new(runtime.ids.next_u128());
            XmipStream::new(stream, bytes, media)
        };
        let whole = content(whole.bytes, media).written_in(encoding);
        let mut message = rewritten(runtime, message, whole);
        let mut settled = false;
        for check in &self.0 {
            if let Action::Prepare(unit) = check.action.as_ref() {
                if !settled {
                    message = encoded(runtime, message, said, ceiling)?;
                    settled = true;
                }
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
        if !settled {
            message = encoded(runtime, message, said, ceiling)?;
        }
        Ok(message.sections()[0].stream.clone())
    }
}

/// `message`, its one Section's text in the encoding it leaves in.
fn encoded(
    runtime: &Runtime<'_>,
    message: XmipMessage,
    said: Option<Encoding>,
    ceiling: Ceiling,
) -> Result<XmipMessage, Unsent> {
    let Some(leaving) = Leaving::of(said, &message) else {
        return Ok(message);
    };
    let mut output = Output::new(ceiling);
    // Its content is what the steps made, held in memory and never kept.
    let made = &message.sections()[0].stream;
    let written = made
        .reader()
        .and_then(|content| io::copy(&mut leaving.written(content), &mut output));
    written.map_err(|why| {
        let (retryable, detail) = leaving.failed(&why);
        Unsent { retryable, detail }
    })?;
    let media = made.shared_media_type();
    let stream = XmipStreamId::new(runtime.ids.next_u128());
    let content = XmipStream::new(stream, output.bytes, media).written_in(Some(leaving.to));
    Ok(rewritten(runtime, &message, content))
}

fn keep(
    runtime: &Runtime<'_>,
    payload: &XmipStream,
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
