//! Debatching, placed once: a Message split into a Message per record by a
//! splitting unit, fed its bytes a chunk at a time and answering each record
//! as soon as it is complete.
//!
//! ADR-0031, amendments 2026-10-22 and 2026-10-27: debatching runs in the
//! receive and in a Work Process, *one splitting implementation,
//! placed once, called from both*; and a debatch is all or nothing (the
//! owner, 2026-10-27: *If one fails, they all fail*), its records in the
//! order they had in the inbound Stream or Message. So each record is
//! written into the Ledger as a Stream of its own as soon as it is complete
//! — memory stays bounded by a record — and made a Message only once every
//! record is split ([`parts`]): the next generation of the Message split
//! (`message::XmipMessage::debatched`), carrying its context and the values that
//! keep the records together ([`DEBATCH_MESSAGE`], [`DEBATCH_POSITION`], [`DEBATCH_COUNT`]; the owner,
//! 2026-10-27, on Spring Integration's `correlationId`, `sequenceNumber` and
//! `sequenceSize`, with no flag for the last), so a Work Process can take
//! them up together. A record the unit refuses does not end the splitting:
//! every record is still split and every failure gathered with its position
//! (`xcore::Outcomes`; the owner, 2026-10-27: *Outcomes … shall be
//! accumulated. The caller shall get a summary and detailed information of
//! what failed*), nothing more is written once one failed, and nothing is
//! made: the split fails once, its summary — how many records, how many
//! failed — followed by each.

mod delimited;
pub(crate) use delimited::Records;
use std::io::Read;
use std::sync::Arc;

use codec::encoding::Encoding;
use context::property::{DEBATCH_COUNT, DEBATCH_MESSAGE, DEBATCH_POSITION};
use message::{XmipMessage, XmipMessageSection};
use persist::storage::XmipStorage;
use stream::{BaseStream, XmipStream};
use xcore::{IdGenerator, Outcomes, ScalarValue, SectionId, XmipMessageId, XmipStreamId};

/// The stage a debatch reports its failures as.
pub const STAGE: &str = "debatch";

/// What one of a debatch's items is called.
pub const ITEM: &str = "record";

/// The code of a record its splitting unit refused, and the code a Work
/// Process's Debatch throws where any was.
pub const REFUSED: &str = "record-refused";

use crate::ledger::write_held;

/// One record a [`Split`] found complete.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record {
    /// A record's bytes: the content of a Message of its own.
    Part(Vec<u8>),
    /// A record the unit could not read, and why, in words.
    Refused(String),
}

/// What a splitting unit is to the node: handed a Message's bytes a chunk
/// at a time, in order, it answers every record as soon as it is complete,
/// and what is left once the bytes end.
pub trait Split: Send {
    /// `chunk`, the next of the bytes: each record it completes added to
    /// `records`, in order.
    fn feed(&mut self, chunk: &[u8], records: &mut Vec<Record>);

    /// Consume a nonempty prefix, yielding after one record where supported.
    /// Existing units implementing only feed receive the same bounded input.
    fn feed_prefix(&mut self, chunk: &[u8], records: &mut Vec<Record>) -> usize {
        self.feed(chunk, records);
        chunk.len()
    }

    /// The bytes ended: what remains added to `records` — a last record,
    /// or a refusal of an incomplete one.
    fn end(&mut self, records: &mut Vec<Record>);
}

/// Reject a unit that stalls or skips past the supplied bytes.
pub(crate) fn advance(
    split: &mut dyn Split,
    chunk: &mut &[u8],
    records: &mut Vec<Record>,
) -> Result<(), String> {
    let used = split.feed_prefix(chunk, records);
    if used == 0 || used > chunk.len() {
        return Err("Debatch unit reported an invalid input position".into());
    }
    *chunk = &chunk[used..];
    Ok(())
}

/// One record of a splitting: the identity its Xmip Stream is made with and
/// what that encapsulates.
pub type Part = (XmipStreamId, BaseStream);

/// The splitting of one Message's bytes: each record written into the
/// Ledger as a Stream of its own as `split` completes it while none has
/// failed, every failure gathered.
pub struct Splitting<'a> {
    storage: &'a Arc<dyn XmipStorage>,
    ids: &'a dyn IdGenerator,
    chunk: usize,
    split: &'a mut dyn Split,
    records: Vec<Record>,
    written: Vec<Part>,
    failures: Outcomes,
    /// The unit splitting, as a failure names it.
    artifact: Option<String>,
}

impl std::fmt::Debug for Splitting<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Splitting")
            .field("chunk", &self.chunk)
            .field("written", &self.written.len())
            .field("artifact", &self.artifact)
            .finish_non_exhaustive()
    }
}

impl<'a> Splitting<'a> {
    /// A splitting by `split`, the unit `artifact` names where one does,
    /// each record's Stream written to `storage` in chunks of `chunk`
    /// bytes, its identifiers taken from `ids`.
    pub fn new(
        (storage, ids, chunk): (&'a Arc<dyn XmipStorage>, &'a dyn IdGenerator, usize),
        (split, artifact): (&'a mut dyn Split, Option<String>),
    ) -> Self {
        Self {
            storage,
            ids,
            chunk: chunk.max(1),
            split,
            records: Vec::new(),
            written: Vec::new(),
            failures: Outcomes::new(STAGE, ITEM),
            artifact,
        }
    }

    /// `chunk`, the next of the bytes: every record it completes written,
    /// in order, while none has failed; each failure gathered.
    ///
    /// # Errors
    /// A record's Stream Xmip Storage did not take.
    pub fn feed(&mut self, mut chunk: &[u8]) -> Result<(), String> {
        while !chunk.is_empty() {
            advance(self.split, &mut chunk, &mut self.records)?;
            self.write()?;
        }
        Ok(())
    }

    /// The bytes ended: every record written, in the order
    /// found — or, where any failed, every failure.
    ///
    /// # Errors
    /// As [`Splitting::feed`].
    pub fn end(mut self) -> Result<Result<Vec<Part>, Outcomes>, String> {
        self.split.end(&mut self.records);
        self.write()?;
        if self.failures.is_empty() {
            Ok(Ok(self.written))
        } else {
            Ok(Err(self.failures))
        }
    }

    /// How many records are written so far.
    #[must_use]
    pub fn written(&self) -> usize {
        self.written.len()
    }

    fn write(&mut self) -> Result<(), String> {
        let mut records = std::mem::take(&mut self.records);
        for record in records.drain(..) {
            let position = self.failures.took();
            match record {
                // Once one failed nothing is made, so nothing more is kept.
                Record::Part(bytes) if self.failures.is_empty() => {
                    let part = self.part(bytes)?;
                    self.written.push(part);
                }
                Record::Part(_) => self.failures.succeed(position, None),
                Record::Refused(reason) => {
                    // A successful batch returns only sections. Until the first
                    // refusal those sections already account for every success.
                    if self.failures.is_empty() {
                        self.failures.succeeded.reserve(self.written.len());
                        for earlier in 1..position {
                            self.failures.succeed(earlier, None);
                        }
                    }
                    let artifact = self.artifact.clone();
                    self.failures.fail((REFUSED, reason), artifact, position);
                }
            }
        }
        self.records = records;
        Ok(())
    }

    /// `bytes` kept in the Ledger.
    fn part(&self, bytes: Vec<u8>) -> Result<Part, String> {
        let stream = XmipStreamId::new(self.ids.next_u128());
        // Read back where it is asked for: a batch's parts are not held
        // together in memory.
        let written = write_held(
            self.storage.as_ref(),
            stream,
            bytes.into(),
            self.chunk,
            None,
        )?;
        Ok((stream, written.kept.base(self.storage, None)))
    }
}

/// What a splitting of `from` ended with, made its parts: where every
/// record was split, each a Message in their order — the next generation
/// of `from`, its context and the values keeping the records together;
/// where any failed, nothing, and every failure.
///
/// # Errors
/// The failures: how many records, how many failed, and each.
pub fn parts(
    from: &XmipMessage,
    split: Result<Vec<Part>, Outcomes>,
    ids: &dyn IdGenerator,
) -> Result<Vec<XmipMessage>, Outcomes> {
    let split = split?;
    let count = i64::try_from(split.len()).unwrap_or(i64::MAX);
    Ok(split
        .into_iter()
        .zip(1_i64..)
        .map(|(one, position)| part(from, one, ids, position, count))
        .collect())
}

/// The part of `from` at `position` of `count`: a next Message over a next
/// Stream, which names the one it was split from.
pub(crate) fn part(
    from: &XmipMessage,
    (id, base): Part,
    ids: &dyn IdGenerator,
    position: i64,
    count: i64,
) -> XmipMessage {
    let context = from.context().following([
        (
            DEBATCH_MESSAGE,
            ScalarValue::Text(from.message_id().to_string().into()),
        ),
        (DEBATCH_POSITION, ScalarValue::Integer(position)),
        (DEBATCH_COUNT, ScalarValue::Integer(count)),
    ]);
    // Split from the parent read in UTF-8, so in it, where the parent is text.
    let text = from
        .sections()
        .iter()
        .any(|one| one.stream().encoding().is_some());
    let mut base = base.written_in(text.then_some(Encoding::UTF_8));
    let whole = from.sections().first().map(XmipMessageSection::stream);
    if let Some(whole) = whole {
        base = base.with_context_of(whole);
    }
    let stream = XmipStream::of(id, whole.map(XmipStream::id), base);
    let section = XmipMessageSection::new(SectionId::new(ids.next_u128()), None, stream, None);
    from.debatched(XmipMessageId::new(ids.next_u128()), vec![section], context)
}

/// `from` split by `split` whole, its Sections' bytes fed in their order a
/// chunk of `chunk` bytes at a time, the unit `artifact` names where one
/// does: its parts, or every record's failure — a Work Process's Debatch,
/// and the receive's.
///
/// # Errors
/// A Section that could not be read, or a record's Stream Xmip Storage did
/// not take.
pub fn whole<'a>(
    (storage, ids, chunk): (&'a Arc<dyn XmipStorage>, &'a dyn IdGenerator, usize),
    from: &XmipMessage,
    split: (&'a mut dyn Split, Option<String>),
) -> Result<Result<Vec<XmipMessage>, Outcomes>, String> {
    let mut splitting = Splitting::new((storage, ids, chunk), split);
    let mut buffer = vec![0; chunk.max(1)];
    for section in from.sections() {
        let unread = |failed: std::io::Error| {
            format!(
                "the Message {} could not be read: {failed}",
                from.message_id()
            )
        };
        let mut reader = section.stream().utf8_reader().map_err(unread)?;
        loop {
            let read = reader.read(&mut buffer).map_err(unread)?;
            if read == 0 {
                break;
            }
            splitting.feed(&buffer[..read])?;
        }
    }
    Ok(parts(from, splitting.end()?, ids))
}

#[cfg(test)]
#[path = "split/tests.rs"]
mod tests;
