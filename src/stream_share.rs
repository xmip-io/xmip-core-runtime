//! One read of a Stream lent to every departure reading it at once (open
//! problem 38): a fan-out's departures — one Journey for each Send Port a
//! Message is routed to, sent side by side — each read the same Stream.
//!
//! **Each chunk is read from Xmip Storage once, while the departures keep
//! up.** The first departure of a Stream on this node opens one read of it,
//! a chunk at a time and held to its length as every read of the Ledger is
//! (`persist::storage::ChunkReader`); every departure of the same Stream in
//! flight here takes each chunk from that read, the chunk itself lent, never
//! copied. Until 2026-10-19 each departure read the Message whole. A Stream
//! whose bytes are in memory, as one of a single chunk is that this node
//! received, is read from there and not from Xmip Storage (closed problem 745).
//!
//! **What is held is bounded for each Stream.** A read keeps the last
//! chunks it took — one where a departure reads it alone, and
//! [`KEPT_PER_READER`] for each other departure reading it, the room each
//! one's own read of Xmip Storage would have held (`budget::STREAM_CHUNKS`).
//!
//! **One behind holds the one ahead back while it is still taking.**
//! Departures paced alike by their far ends never close a gap a stall
//! opened, so a departure about to let go of the chunk another of its read
//! is to take next waits for that one to take it, for as long as that one
//! keeps taking: what the read keeps is counted in chunks, never in time.
//! One that took nothing for [`STREAM_STALL`] (`[tuning] stream_stall`) —
//! its far end stopped — is left behind, so a stalled Send Port holds the
//! others back no longer than that (ADR-0018 clause 11, the bulkhead;
//! ADR-0018, amendments 2026-10-20 and 2026-10-27).
//!
//! **A departure behind the kept chunks reads on from where it is, and
//! comes back.** One begun late, or whose far end is slower, asks Xmip
//! Storage for the chunks it missed, from the chunk it reached and never
//! from the Stream's start (`ChunkReader::shared_from`; the owner,
//! 2026-10-20: *a departure that falls behind starts reading at the chunk
//! it reached, catches up from Storage over only the chunks it missed, and
//! rejoins the shared read*) — from a read of its Stream that reaches its
//! place where there is one, a read of its own only where none does, which
//! the next behind takes from. Before each chunk a departure moves to a
//! read that reaches it and that more departures read, or as many and
//! opened before, so the reads of a Stream come together as their places
//! meet; one no departure takes from is let go.

mod one_read;

use std::collections::HashMap;
use std::io::{self, Read};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use xcore::lock::Locked;

use persist::storage::{ChunkReader, XmipStorage};
use xcore::{Clock, SharedBytes, XmipStreamId};

use one_read::{Next, OneRead, leave};

/// The chunks kept for each departure beside the first reading one Stream:
/// the room its own read of Xmip Storage would have held, which a
/// departure taking lent chunks does not hold — `budget::STREAM_CHUNKS`,
/// but for the chunk it is lent.
#[expect(
    clippy::cast_possible_truncation,
    reason = "STREAM_CHUNKS is six, which every usize holds"
)]
pub const KEPT_PER_READER: usize = crate::budget::STREAM_CHUNKS as usize - 1;

/// How long a departure behind takes no chunk before the one ahead of it
/// stops waiting and leaves it behind: its far end stopped, never a
/// processor taken from it a moment (`[tuning] stream_stall`).
pub const STREAM_STALL: Duration = Duration::from_millis(100);

/// The Streams this node's departures read now, each read once.
pub struct XmipStreamShare {
    storage: Arc<dyn XmipStorage>,
    stall: Duration,
    /// What a stall is counted on (ADR-0068, amendment 2026-11-15).
    clock: Arc<dyn Clock>,
    streams: Mutex<HashMap<XmipStreamId, Weak<Shared>>>,
}

impl std::fmt::Debug for XmipStreamShare {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XmipStreamShare")
            .field("stall", &self.stall)
            .finish_non_exhaustive()
    }
}

/// One Stream's reads on this node, in the order they were opened.
struct Shared {
    storage: Arc<dyn XmipStorage>,
    stall: Duration,
    clock: Arc<dyn Clock>,
    stream: XmipStreamId,
    length: u64,
    reads: Mutex<Vec<Arc<OneRead>>>,
    /// The next departure's own number among them.
    numbered: AtomicU64,
}

impl XmipStreamShare {
    /// Reads of Streams kept in the Ledger behind `storage`, a departure
    /// taking nothing for `stall` left behind ([`STREAM_STALL`]), the stall
    /// counted on `clock`, the node's.
    #[must_use]
    pub fn new(storage: Arc<dyn XmipStorage>, stall: Duration, clock: Arc<dyn Clock>) -> Self {
        Self {
            storage,
            stall,
            clock,
            streams: Mutex::default(),
        }
    }

    /// The Stream `stream`, `length` bytes as its record keeps, from its
    /// start: its chunks lent from a read of it on this node that reaches
    /// this reader's place, read from Xmip Storage from where it stands
    /// where none does.
    #[must_use]
    pub fn reader(&self, stream: XmipStreamId, length: u64) -> Lent {
        let shared = {
            let mut streams = self.streams.locked();
            streams.retain(|_, shared| shared.strong_count() > 0);
            streams
                .get(&stream)
                .and_then(Weak::upgrade)
                .unwrap_or_else(|| {
                    let fresh = Arc::new(Shared {
                        storage: Arc::clone(&self.storage),
                        stall: self.stall,
                        clock: Arc::clone(&self.clock),
                        stream,
                        length,
                        reads: Mutex::default(),
                        numbered: AtomicU64::new(0),
                    });
                    streams.insert(stream, Arc::downgrade(&fresh));
                    fresh
                })
        };
        let number = shared.numbered.fetch_add(1, Ordering::Relaxed);
        let read = shared.joined(None, number, (0, 0));
        Lent {
            shared,
            read,
            number,
            place: 0,
            taken: 0,
            held: None,
            at: 0,
        }
    }

    /// Each open starts at the first Section, including retries and failover.
    pub(crate) fn sections<'a>(
        &'a self,
        sections: &'a [message::XmipMessageSection],
    ) -> impl Read + 'a {
        Sections {
            share: self,
            remaining: sections.iter(),
            current: None,
        }
    }

    /// How many Streams are being read now.
    #[must_use]
    pub fn reading(&self) -> usize {
        self.streams
            .locked()
            .values()
            .filter(|shared| shared.strong_count() > 0)
            .count()
    }
}

/// Keep at most one Ledger reader, including for repeated or empty Sections.
struct Sections<'a> {
    share: &'a XmipStreamShare,
    remaining: std::slice::Iter<'a, message::XmipMessageSection>,
    current: Option<Section<'a>>,
}

/// What one Section is read from: the bytes that came in, where its Xmip
/// Stream has them in memory, else the Ledger.
enum Section<'a> {
    Held(&'a [u8]),
    Lent(Lent),
}

impl Read for Section<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Held(bytes) => bytes.read(out),
            Self::Lent(lent) => lent.read(out),
        }
    }
}

impl Read for Sections<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        loop {
            if let Some(reader) = &mut self.current {
                let read = reader.read(out)?;
                if read != 0 {
                    return Ok(read);
                }
                self.current = None;
            }
            let Some(section) = self.remaining.next() else {
                return Ok(0);
            };
            let stream = section.stream();
            self.current = Some(match stream.in_memory() {
                Some(bytes) => Section::Held(bytes),
                None => Section::Lent(self.share.reader(stream.id(), stream.length())),
            });
        }
    }
}

impl Shared {
    /// The read departure `number` at `place`, `taken` bytes into the
    /// Stream, takes from, having left `left` where it fell behind: the one
    /// that reaches it and that the most departures read, the first opened
    /// of those, or one of its own opened from its place.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the read is joined while the Stream's reads are held, so no departure leaving \
                  lets it go between its choice and its join"
    )]
    fn joined(
        &self,
        left: Option<&Arc<OneRead>>,
        number: u64,
        (place, taken): (u64, u64),
    ) -> Arc<OneRead> {
        let mut reads = self.reads.locked();
        if let Some(left) = left {
            leave(&mut reads, left, number);
        }
        let mut best: Option<(usize, Arc<OneRead>)> = None;
        for read in reads.iter() {
            let source = read.source.locked();
            let readers = source.readers.len();
            if source.reaches(place) && best.as_ref().is_none_or(|(most, _)| readers > *most) {
                best = Some((readers, Arc::clone(read)));
            }
        }
        let read = best.map_or_else(
            || {
                let chunk = u32::try_from(place).unwrap_or(u32::MAX);
                let storage = Arc::clone(&self.storage);
                let from =
                    ChunkReader::shared_from(storage, self.stream, self.length, (chunk, taken));
                let opened = Arc::new(OneRead::opened(from, place, (self.stall, &self.clock)));
                reads.push(Arc::clone(&opened));
                opened
            },
            |(_, read)| read,
        );
        let now = self.clock.monotonic_nanos();
        read.source.locked().join(number, place, now);
        read
    }

    /// The read departure `number` on `on` at `place` moves to before its
    /// next chunk: one that reaches it and that more departures read than
    /// `on` would without it, or as many and opened before it.
    fn moved(&self, on: &Arc<OneRead>, number: u64, place: u64) -> Option<Arc<OneRead>> {
        let mut reads = self.reads.locked();
        if reads.len() < 2 {
            return None;
        }
        let mine = reads.iter().position(|read| Arc::ptr_eq(read, on))?;
        let others = on.source.locked().readers.len().saturating_sub(1);
        let to = reads.iter().enumerate().find_map(|(at, read)| {
            if at == mine {
                return None;
            }
            // A read taking a chunk from Xmip Storage is passed over for
            // now: this departure has a read of its own to go on with.
            let mut source = read.source.try_lock().ok()?;
            if source.taking() {
                return None;
            }
            let readers = source.readers.len();
            let more = readers > others || (readers == others && at < mine);
            (more && source.reaches(place)).then(|| {
                source.join(number, place, self.clock.monotonic_nanos());
                Arc::clone(read)
            })
        })?;
        leave(&mut reads, on, number);
        drop(reads);
        Some(to)
    }
}

/// One departure's read of a Stream: the chunk it holds, lent, and its place.
pub struct Lent {
    shared: Arc<Shared>,
    read: Arc<OneRead>,
    /// Its own number among its Stream's departures.
    number: u64,
    /// The place of the next chunk it takes.
    place: u64,
    /// The bytes of the chunks it took.
    taken: u64,
    held: Option<SharedBytes>,
    at: usize,
}

impl std::fmt::Debug for Lent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lent")
            .field("number", &self.number)
            .field("place", &self.place)
            .field("taken", &self.taken)
            .finish_non_exhaustive()
    }
}

impl Lent {
    /// The next chunk at its place, from the read that reaches it.
    fn take(&mut self) -> io::Result<Option<SharedBytes>> {
        if let Some(to) = self.shared.moved(&self.read, self.number, self.place) {
            self.read = to;
        }
        loop {
            match self.read.chunk(self.number, self.place)? {
                Next::Chunk(chunk) => return Ok(Some(chunk)),
                Next::End => return Ok(None),
                Next::Behind => {
                    if u32::try_from(self.place).is_err() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "a Stream past its chunks",
                        ));
                    }
                    let at = (self.place, self.taken);
                    self.read = self.shared.joined(Some(&self.read), self.number, at);
                }
            }
        }
    }
}

impl Read for Lent {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        loop {
            if let Some(held) = self.held.as_ref().filter(|held| self.at < held.len()) {
                let taken = out.len().min(held.len() - self.at);
                out[..taken].copy_from_slice(&held[self.at..self.at + taken]);
                self.at += taken;
                return Ok(taken);
            }
            self.held = None;
            let Some(chunk) = self.take()? else {
                return Ok(0);
            };
            self.taken += chunk.len() as u64;
            self.place += 1;
            (self.held, self.at) = (Some(chunk), 0);
        }
    }
}

impl Drop for Lent {
    fn drop(&mut self) {
        leave(&mut self.shared.reads.locked(), &self.read, self.number);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture::{Failing, Operation};
    use persist::storage::XmipStreamChunk;
    use std::sync::mpsc::{self, SyncSender};
    use std::time::Duration;
    use xcore::SystemClock;
    use xcore::clock::Stepped;

    /// How long a test waits for what takes microseconds before it calls
    /// it a defect: so one fails, never hangs. No figure is held by it.
    const BOUND: Duration = Duration::from_secs(5);

    /// The share's Clock, stepped by the test, telling it of each reading
    /// while there is room for one: how it knows the one ahead looked at
    /// the Clock without a lock of the share's, which one held back keeps
    /// while it looks again within a reading of the operating system's
    /// clock.
    struct Told {
        stepped: Stepped,
        tell: SyncSender<()>,
    }

    impl Clock for Told {
        fn unix_timestamp_nanos(&self) -> i128 {
            self.stepped.unix_timestamp_nanos()
        }

        fn monotonic_nanos(&self) -> i128 {
            #[expect(
                clippy::let_underscore_must_use,
                reason = "told while there is room: a full channel already tells of a reading"
            )]
            let _ = self.tell.try_send(());
            self.stepped.monotonic_nanos()
        }
    }

    /// A Stream of `chunks` chunks of `size` patterned bytes kept in
    /// `storage` as `stream`: its length.
    fn kept_stream(
        storage: &dyn XmipStorage,
        stream: XmipStreamId,
        chunks: u32,
        size: usize,
    ) -> u64 {
        for index in 0..chunks {
            let bytes = (0..size)
                .map(|at| u8::try_from((index as usize * size + at) % 251).unwrap_or_default())
                .collect::<Vec<u8>>();
            storage
                .write_chunk(&XmipStreamChunk {
                    stream,
                    index,
                    bytes: bytes.into(),
                })
                .expect("chunk");
        }
        u64::from(chunks) * size as u64
    }

    fn patterned(read: &[u8]) -> bool {
        read.iter()
            .enumerate()
            .all(|(at, byte)| usize::from(*byte) == at % 251)
    }

    /// The operating system's clock, for a share whose test lets real time
    /// pass.
    fn system() -> Arc<dyn Clock> {
        Arc::new(SystemClock)
    }

    /// Storage that counts the chunks asked of it, over a Stream of
    /// `chunks` chunks of `size` bytes, a stall counted on `clock`: the
    /// share, the counter, the length.
    fn counted(
        stream: XmipStreamId,
        (chunks, size): (u32, usize),
        clock: Arc<dyn Clock>,
    ) -> (XmipStreamShare, Arc<Failing>, u64) {
        let failing = Failing::over(Arc::clone(crate::ledger::in_memory()));
        let length = kept_stream(failing.as_ref(), stream, chunks, size);
        let storage: Arc<dyn XmipStorage> = Arc::clone(&failing) as Arc<dyn XmipStorage>;
        (
            XmipStreamShare::new(storage, STREAM_STALL, clock),
            failing,
            length,
        )
    }

    /// How many reads of its Stream there are now.
    fn reads(lent: &Lent) -> usize {
        lent.shared.reads.locked().len()
    }

    /// Whether it takes from the first opened of its Stream's reads now.
    fn on_first(lent: &Lent) -> bool {
        Arc::ptr_eq(&lent.shared.reads.locked()[0], &lent.read)
    }

    #[test]
    fn sections_open_lazily_and_replay_empty_and_repeated_streams() {
        let storage = Arc::clone(crate::ledger::in_memory());
        let share = XmipStreamShare::new(Arc::clone(&storage), STREAM_STALL, system());
        let section = |id, chunks, size| {
            let stream = XmipStreamId::new(id);
            let length = kept_stream(storage.as_ref(), stream, chunks, size);
            let kept = crate::ledger::Kept {
                stream,
                length,
                chunks,
            };
            message::XmipMessageSection::new(
                xcore::SectionId::new(id),
                None,
                kept.stream(&storage, None),
                None,
            )
        };
        let first = section(0x5_0101, 3, 17);
        let empty = section(0x5_0102, 1, 0);
        let sections = [empty.clone(), first.clone(), empty, first];
        let mut reader = share.sections(&sections);
        assert_eq!(reader.read(&mut []).expect("empty buffer"), 0);
        assert_eq!(share.reading(), 0);
        let mut bytes = [0; 102];
        reader.read_exact(&mut bytes[..20]).expect("two chunks");
        assert_eq!(share.reading(), 1);
        reader
            .read_exact(&mut bytes[20..])
            .expect("remaining Sections");
        assert!(patterned(&bytes[..51]));
        assert_eq!(bytes[..51], bytes[51..]);
        assert_eq!(reader.read(&mut bytes).expect("end"), 0);
        assert_eq!(share.reading(), 0);
    }

    #[test]
    fn readers_keeping_up_take_each_chunk_from_one_read() {
        let stream = XmipStreamId::new(0x5_0001);
        let (share, failing, length) = counted(stream, (6, 1000), system());
        let mut readers: Vec<Lent> = (0..4).map(|_| share.reader(stream, length)).collect();
        assert_eq!(share.reading(), 1, "one Stream read for all four");
        let mut read = vec![Vec::new(); 4];
        let mut piece = [0u8; 1000];
        // Side by side, a chunk each in turn, as a fan-out's sends go.
        for _ in 0..7 {
            for (reader, bytes) in readers.iter_mut().zip(&mut read) {
                let taken = reader.read(&mut piece).expect("read");
                bytes.extend_from_slice(&piece[..taken]);
            }
        }
        for bytes in &read {
            assert_eq!(bytes.len() as u64, length);
            assert!(patterned(bytes), "every byte, as kept");
        }
        assert!(readers.iter().all(|reader| reads(reader) == 1), "one read");
        // Each chunk once, and the one ask that finds the Stream's end.
        assert!(failing.asked_times(Operation::ReadChunk) <= 6 + 1);
        drop(readers);
        assert_eq!(share.reading(), 0, "let go with its last reader");
    }

    #[test]
    fn a_reader_alone_keeps_only_the_chunk_it_holds() {
        let stream = XmipStreamId::new(0x5_0004);
        let (share, _, length) = counted(stream, (6, 1000), system());
        let mut alone = share.reader(stream, length);
        alone.read_exact(&mut [0u8; 3000]).expect("three chunks");
        assert_eq!(alone.read.source.locked().window.len(), 1);
    }

    #[test]
    fn a_reader_fallen_behind_reads_only_what_it_missed_and_comes_back() {
        let stream = XmipStreamId::new(0x5_0002);
        let chunks = 40;
        let (share, failing, length) = counted(stream, (chunks, 500), system());
        let mut ahead = share.reader(stream, length);
        let mut behind = share.reader(stream, length);
        let mut piece = [0u8; 500];
        // Side by side for two chunks.
        let mut late = Vec::new();
        for _ in 0..2 {
            ahead.read_exact(&mut piece).expect("ahead");
            behind.read_exact(&mut piece).expect("behind");
            late.extend_from_slice(&piece);
        }
        // Then the one ahead goes on past what is kept for the other.
        for _ in 0..KEPT_PER_READER + 3 {
            ahead.read_exact(&mut piece).expect("ahead");
        }
        // The one behind reads what it missed from Xmip Storage, from where
        // it stands, until its place meets the first read again.
        let before = failing.asked_times(Operation::ReadChunk);
        let mut caught = 0;
        loop {
            behind.read_exact(&mut piece).expect("catching up");
            late.extend_from_slice(&piece);
            if on_first(&behind) && reads(&behind) == 1 {
                break;
            }
            caught += 1;
        }
        let by_itself = failing.asked_times(Operation::ReadChunk) - before;
        assert!(caught > 0, "it fell behind");
        assert_eq!(
            by_itself, caught,
            "{by_itself} chunks asked of Xmip Storage for the {caught} it missed"
        );
        // Back on the one read: side by side to the end, the one ahead a
        // few chunks ahead still.
        loop {
            let went = ahead.read(&mut piece).expect("ahead");
            let taken = behind.read(&mut piece).expect("behind");
            late.extend_from_slice(&piece[..taken]);
            assert_eq!(reads(&behind), 1, "it stays on the one read");
            if went + taken == 0 {
                break;
            }
        }
        assert_eq!(late.len() as u64, length);
        assert!(patterned(&late), "every byte, in its place");
        let asked = failing.asked_times(Operation::ReadChunk);
        assert!(
            asked <= u64::from(chunks) + 1 + by_itself,
            "the Stream once and what was missed once: {asked} asked"
        );
    }

    #[test]
    fn readers_fallen_behind_together_share_one_read_of_what_they_missed() {
        let stream = XmipStreamId::new(0x5_0005);
        let chunks = 40;
        let (share, failing, length) = counted(stream, (chunks, 500), system());
        let mut ahead = share.reader(stream, length);
        let mut behind: Vec<Lent> = (0..2).map(|_| share.reader(stream, length)).collect();
        let mut piece = [0u8; 500];
        let mut late = vec![Vec::new(); 2];
        for _ in 0..2 {
            ahead.read_exact(&mut piece).expect("ahead");
            for (reader, bytes) in behind.iter_mut().zip(&mut late) {
                reader.read_exact(&mut piece).expect("behind");
                bytes.extend_from_slice(&piece);
            }
        }
        // The one ahead goes on past all that is kept, to the end.
        ahead
            .read_to_end(&mut Vec::new())
            .expect("ahead to the end");
        // Both behind, side by side, from where they stand: one more read.
        loop {
            let mut went = 0;
            for (reader, bytes) in behind.iter_mut().zip(&mut late) {
                let taken = reader.read(&mut piece).expect("behind");
                bytes.extend_from_slice(&piece[..taken]);
                went += taken;
            }
            assert!(reads(&behind[0]) <= 2, "the two behind share one read");
            if went == 0 {
                break;
            }
        }
        for bytes in &late {
            assert_eq!(bytes.len() as u64, length);
            assert!(patterned(bytes), "every byte, in its place");
        }
        // The Stream once for the one ahead and once from chunk 2 for the
        // two behind, each read finding its end once: never three times.
        let asked = failing.asked_times(Operation::ReadChunk);
        let most = 2 * u64::from(chunks);
        assert!(asked <= most, "{asked} chunks asked, {most} at most");
    }

    #[test]
    fn a_reader_begun_late_and_the_one_ahead_of_it_come_together() {
        let stream = XmipStreamId::new(0x5_0006);
        let chunks = 40;
        let (share, failing, length) = counted(stream, (chunks, 500), system());
        let mut first = share.reader(stream, length);
        let mut piece = [0u8; 500];
        // Alone for three chunks, so it keeps only the one it holds.
        for _ in 0..3 {
            first.read_exact(&mut piece).expect("first");
        }
        let mut late = share.reader(stream, length);
        assert_eq!(
            reads(&late),
            2,
            "begun behind what is kept: a read of its own"
        );
        let mut taken = Vec::new();
        loop {
            let went = first.read(&mut piece).expect("first");
            let got = late.read(&mut piece).expect("late");
            taken.extend_from_slice(&piece[..got]);
            if went + got == 0 {
                break;
            }
        }
        assert_eq!(taken.len() as u64, length);
        assert!(patterned(&taken), "every byte, in its place");
        assert_eq!(reads(&late), 1, "the two on one read");
        // The three chunks the first took alone, read once more.
        let asked = failing.asked_times(Operation::ReadChunk);
        assert!(asked <= u64::from(chunks) + 3 + 1, "{asked} chunks asked");
    }

    #[test]
    fn one_behind_still_taking_holds_the_one_ahead_back_and_nothing_is_read_twice() {
        use xcore::latency::spin;
        let stream = XmipStreamId::new(0x5_0007);
        let chunks = 24;
        let (share, failing, length) = counted(stream, (chunks, 500), system());
        let (mut ahead, mut behind) = (share.reader(stream, length), share.reader(stream, length));
        // The one ahead takes as fast as it may; the one behind more slowly,
        // its far end slower, but never stopping for the stall: what is kept
        // is counted in chunks, so the one ahead waits for it every time.
        let pace = STREAM_STALL / 50;
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut piece = [0u8; 500];
                while ahead.read(&mut piece).expect("ahead") > 0 {}
            });
            let mut piece = [0u8; 500];
            while behind.read(&mut piece).expect("behind") > 0 {
                assert_eq!(reads(&behind), 1, "never left behind");
                spin(pace);
            }
        });
        let asked = failing.asked_times(Operation::ReadChunk);
        assert!(
            asked <= u64::from(chunks) + 1,
            "each chunk once: {asked} asked"
        );
    }

    #[test]
    fn one_that_stops_taking_holds_the_one_ahead_back_until_its_stall_passed_on_the_clock() {
        let stream = XmipStreamId::new(0x5_0008);
        let (tell, told) = mpsc::sync_channel(2);
        let clock = Arc::new(Told {
            stepped: Stepped::default(),
            tell,
        });
        let handed: Arc<dyn Clock> = Arc::clone(&clock) as Arc<dyn Clock>;
        let (share, failing, length) = counted(stream, (24, 500), handed);
        let (mut ahead, mut stopped) = (share.reader(stream, length), share.reader(stream, length));
        stopped
            .read_exact(&mut [0u8; 500])
            .expect("its first chunk");
        // The one whose far end stopped takes nothing more. A nanosecond
        // short of its stall on the share's Clock, the one ahead takes all
        // the read keeps and the next, which lets go only of the chunk the
        // one stopped took; the one after that is held back for it, and at
        // its stall goes on to the end.
        let short = STREAM_STALL.checked_sub(Duration::from_nanos(1));
        clock.stepped.pass(short.expect("a stall of milliseconds"));
        let mut taken = vec![0u8; 500 * (KEPT_PER_READER + 1)];
        ahead
            .read_exact(&mut taken)
            .expect("all kept, and the next");
        let asked = failing.asked_times(Operation::ReadChunk);
        while told.try_recv().is_ok() {}
        let (gone, going) = mpsc::channel();
        std::thread::spawn(move || {
            let mut rest = Vec::new();
            let read = ahead.read_to_end(&mut rest).map(|_| rest);
            gone.send((read, ahead))
                .expect("the test listens until the one ahead ends");
        });
        // Held back, it looks at the Clock and looks again, having asked
        // Xmip Storage for nothing: one that went on would have asked for
        // the next chunk before its second look.
        for _ in 0..2 {
            told.recv_timeout(BOUND).expect("the one ahead looks");
        }
        let held = failing.asked_times(Operation::ReadChunk);
        assert_eq!(held, asked, "held back within the stall");
        clock.stepped.pass(Duration::from_nanos(1));
        let (rest, ahead) = going.recv_timeout(BOUND).expect("the one ahead at the end");
        taken.extend(rest.expect("ahead"));
        assert_eq!(
            taken.len() as u64,
            length,
            "every chunk, once the stall passed"
        );
        assert!(patterned(&taken), "every byte, in its place");
        assert!(Arc::ptr_eq(&ahead.read, &stopped.read), "on one read");
        assert_eq!(
            stopped.read.source.locked().readers.len(),
            2,
            "the one stopped still on the read, left behind"
        );
    }

    #[test]
    fn a_departure_joins_and_takes_what_is_kept_while_another_reads_from_xmip_storage() {
        let stream = XmipStreamId::new(0x5_0009);
        let (share, failing, length) = counted(stream, (6, 500), system());
        let share = Arc::new(share);
        let (mut ahead, mut behind) = (share.reader(stream, length), share.reader(stream, length));
        let mut piece = [0u8; 500];
        ahead.read_exact(&mut piece).expect("the first chunk");
        let (took, taken) = mpsc::channel();
        let joining = Arc::clone(&share);
        // On the reading thread, in the read of Xmip Storage itself: one that
        // held a lock the others take would never come back from it.
        let meanwhile = move || {
            let mut piece = [0u8; 500];
            behind.read_exact(&mut piece).expect("the first, kept");
            let mut joined = joining.reader(stream, length);
            joined.read_exact(&mut piece).expect("the first, joined");
            took.send((piece, reads(&joined), behind)).expect("told");
        };
        failing.before(Operation::ReadChunk, Box::new(meanwhile));
        ahead.read_exact(&mut piece).expect("the second chunk");
        let (first, reading, mut behind) = taken.try_recv().expect("in the read");
        assert!(patterned(&first));
        assert_eq!(reading, 1, "all on the one read");
        let mut rest = Vec::new();
        behind.read_to_end(&mut rest).expect("the rest");
        assert_eq!(rest.len() as u64 + 500, length);
        assert_eq!(&rest[..500], &piece, "the second chunk, in its place");
    }

    #[test]
    fn a_stream_not_as_kept_is_refused_to_every_reader_of_it() {
        let storage = Arc::clone(crate::ledger::in_memory());
        let stream = XmipStreamId::new(0x5_0003);
        let length = kept_stream(storage.as_ref(), stream, 2, 100);
        let share = XmipStreamShare::new(Arc::clone(&storage), STREAM_STALL, system());
        let (mut one, mut two) = (
            share.reader(stream, length + 1),
            share.reader(stream, length + 1),
        );
        let refused = one.read_to_end(&mut Vec::new()).expect_err("short");
        assert_eq!(refused.kind(), io::ErrorKind::InvalidData);
        let again = two.read_to_end(&mut Vec::new()).expect_err("the same");
        assert_eq!(again.kind(), io::ErrorKind::InvalidData);
    }
}
