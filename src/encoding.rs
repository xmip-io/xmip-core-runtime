//! Which encoding a Message's text arrived in, and which it leaves in
//! (ADR-0038, amendment 2026-12-29).
//!
//! **Found once, as a Stream arrives**, in what comes out of its
//! Preparation Steps ([`arrived`]): what its Receive Location says, else its
//! byte order mark, else its XML declaration, else the `charset` its
//! transport was told. The Stream says it from then on, and the Message
//! carries it as `context::property::PAYLOAD_ENCODING`. Where nothing says
//! one, nothing is said: the content is binary, or text nobody named.
//!
//! **Nothing is translated for it.** The Stream is kept as it came. A step
//! that reads text reads it in UTF-8 (`stream::XmipStream::utf8`), translated
//! once, when the first of them asks; what a step writes is UTF-8.
//!
//! **Decided once more, as a Message leaves** ([`Leaving`]): the encoding
//! its Send Location, Send Port or Send Port Group says (`Sends::encoding`),
//! else the one the Message carries, else UTF-8.
//! Where that is what the content is in already, the bytes go out as they
//! came in, and no translation runs.

use std::io::{self, Read};

use codec::CodecError;
use codec::digest::{SHA256_LENGTH, Sha256};
use codec::encoding::{Encoding, Translated, Translator, declared, marked};
use context::property::PAYLOAD_ENCODING;
use message::{XmipMessage, XmipMessageSection};
use stream::XmipStream;
use xcore::ScalarValue;

use crate::stream_share::XmipStreamShare;

/// The head of a Stream, taken as its bytes pass on their way into the
/// Ledger, so finding its encoding reads nothing again: as much as an XML
/// declaration is looked for in.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Head {
    bytes: [u8; 256],
    held: usize,
}

impl Head {
    pub(crate) const fn new() -> Self {
        Self {
            bytes: [0; 256],
            held: 0,
        }
    }

    /// `bytes`, the next of the Stream.
    pub(crate) fn pass(&mut self, bytes: &[u8]) {
        let room = &mut self.bytes[self.held..];
        let taken = room.len().min(bytes.len());
        room[..taken].copy_from_slice(&bytes[..taken]);
        self.held += taken;
    }

    fn bytes(&self) -> &[u8] {
        &self.bytes[..self.held]
    }
}

/// What `content` gives, its head taken as it passes.
pub(crate) struct Heading<'a> {
    pub(crate) content: &'a mut dyn Read,
    pub(crate) head: Head,
}

impl Read for Heading<'_> {
    fn read(&mut self, room: &mut [u8]) -> io::Result<usize> {
        let read = self.content.read(room)?;
        self.head.pass(&room[..read]);
        Ok(read)
    }
}

/// The encoding of a Stream that opens with `head`: what its Receive
/// Location says, `said`, else what the text says of itself, else what
/// its media type, `media`, names. A mark says which byte comes first
/// where `said` or the transport names UTF-16 or UTF-32 and no order.
pub(crate) fn arrived(
    said: Option<Encoding>,
    head: &Head,
    media: Option<&str>,
) -> Option<Encoding> {
    let mark = marked(head.bytes()).map(|(encoding, _)| encoding);
    if let Some(said) = said {
        return Some(said.ordered_by(mark));
    }
    mark.or_else(|| named(head.bytes()))
        .or_else(|| charset(media?))
}

/// The encoding an XML declaration at the head of `bytes` names. One Xmip
/// does not read is none here: what reads the XML refuses it, and what only
/// passes it on has no need of it.
fn named(bytes: &[u8]) -> Option<Encoding> {
    declared(bytes).ok().flatten()
}

/// The `charset` of the media type `media`, where it names one Xmip reads.
fn charset(media: &str) -> Option<Encoding> {
    Encoding::named(codec::mime::parameter(media, "charset")?).ok()
}

/// The encoding of `bytes` a step wrote: what they say of themselves, as a
/// stylesheet's output does that names one, else UTF-8 where they are it,
/// and none where they are no text.
pub(crate) fn made(bytes: &[u8]) -> Option<Encoding> {
    marked(bytes)
        .map(|(encoding, _)| encoding)
        .or_else(|| named(bytes))
        .or_else(|| str::from_utf8(bytes).is_ok().then_some(Encoding::UTF_8))
}

/// How many bytes a stream made for a far end is, and their SHA-256 digest:
/// what its entry proves it by, for its bytes are not kept.
pub(crate) type Measured = (u64, [u8; SHA256_LENGTH]);

/// What `content` gives, read through once and held nowhere.
pub(crate) fn measured(mut content: impl Read) -> io::Result<Measured> {
    let mut digest = Sha256::new();
    let length = io::copy(&mut content, &mut digest)?;
    Ok((length, digest.finish()))
}

/// What a step `made`, measured.
///
/// # Errors
/// Why it cannot be read, and that another try may.
pub(crate) fn made_measured(made: &XmipStream) -> Result<Measured, (bool, String)> {
    let told = made.reader().and_then(measured);
    told.map_err(|why| (true, why.to_string()))
}

/// How a Message's content is written anew as it leaves.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Leaving {
    from: Encoding,
    pub(crate) to: Encoding,
    /// Its Sections are in more than one encoding, and each is read in
    /// UTF-8.
    mixed: bool,
    xml: bool,
}

impl Leaving {
    /// How `message` is written to leave in what its Send Location says,
    /// `said`, else in what it carries, else in UTF-8; nothing where that is
    /// what it is in, or where it is no text and its Send Location says
    /// nothing. Content that says no encoding is read as UTF-8 where its
    /// Send Location names one.
    pub(crate) fn of(said: Option<Encoding>, message: &XmipMessage) -> Option<Self> {
        let sections = message.sections();
        let first = sections.first()?.stream().encoding();
        let mixed = sections.iter().any(|one| one.stream().encoding() != first);
        if first.is_none() && !mixed && said.is_none() {
            return None;
        }
        let from = if mixed { None } else { first }.unwrap_or(Encoding::UTF_8);
        let to = said.or_else(|| carried(message)).unwrap_or(Encoding::UTF_8);
        (mixed || from != to).then(|| Self {
            from,
            to,
            mixed,
            xml: sections.first().is_some_and(|one| {
                let media = one.stream().media_type();
                media.is_some_and(codec::mime::is_xml)
            }),
        })
    }

    /// Whether its Sections are in more than one encoding.
    pub(crate) const fn mixes(&self) -> bool {
        self.mixed
    }

    /// The content of `sections`, in their order, written so, a piece at a
    /// time as it is read.
    pub(crate) fn reader<'a>(
        &self,
        share: &'a XmipStreamShare,
        sections: &'a [XmipMessageSection],
    ) -> Box<dyn Read + 'a> {
        if self.mixed {
            self.written(Each::of(sections))
        } else {
            self.written(share.sections(sections))
        }
    }

    /// What `content` gives, written so.
    pub(crate) fn written<'a>(&self, content: impl Read + 'a) -> Box<dyn Read + 'a> {
        let mut translator = Translator::new(self.from, self.to);
        if self.xml {
            translator = translator.declaring();
        }
        Box::new(Translated::new(content, translator))
    }

    /// How many bytes [`Leaving::reader`] gives and their digest, read
    /// through once and held nowhere.
    ///
    /// # Errors
    /// Why it cannot be written so, and whether another try may.
    pub(crate) fn measured(
        &self,
        share: &XmipStreamShare,
        sections: &[XmipMessageSection],
    ) -> Result<Measured, (bool, String)> {
        measured(self.reader(share, sections)).map_err(|why| self.failed(&why))
    }

    /// Whether another try may come to something else after `why`, and why
    /// not in words: the text's own refusal, or a read that failed as it
    /// says.
    pub(crate) fn failed(&self, why: &io::Error) -> (bool, String) {
        let text = why
            .get_ref()
            .is_some_and(<dyn std::error::Error + Send + Sync>::is::<CodecError>);
        if text {
            return (false, self.refusal());
        }
        (why.kind() != io::ErrorKind::InvalidData, why.to_string())
    }

    /// Why a Message is not sent, where its text cannot be written so: never
    /// its content, nor the character that could not be written.
    fn refusal(&self) -> String {
        let (from, to) = (self.from.name(), self.to.name());
        format!(
            "the Message cannot be sent in {to}: its text is not {from}, or has a character {to} \
             has not"
        )
    }
}

/// The encoding `message` says its text arrived in.
fn carried(message: &XmipMessage) -> Option<Encoding> {
    match message.context().get(PAYLOAD_ENCODING)? {
        ScalarValue::Text(name) => Encoding::named(name).ok(),
        _ => None,
    }
}

/// The Sections of a Message in more than one encoding, one after another,
/// each in UTF-8.
struct Each<'a> {
    waiting: std::slice::Iter<'a, XmipMessageSection>,
    current: Option<Box<dyn Read + Send + 'a>>,
}

impl<'a> Each<'a> {
    fn of(sections: &'a [XmipMessageSection]) -> Self {
        Self {
            waiting: sections.iter(),
            current: None,
        }
    }
}

impl Read for Each<'_> {
    fn read(&mut self, room: &mut [u8]) -> io::Result<usize> {
        loop {
            if let Some(current) = &mut self.current {
                let read = current.read(room)?;
                if read > 0 || room.is_empty() {
                    return Ok(read);
                }
            }
            let Some(next) = self.waiting.next() else {
                return Ok(0);
            };
            self.current = Some(next.stream().utf8_reader()?);
        }
    }
}

#[cfg(test)]
#[path = "encoding/tests.rs"]
mod tests;
