//! One read of a Stream from Xmip Storage, the last chunks it took, and
//! the departures taking from it (`super`): what it keeps for them, which
//! departure one more may join it at, and when one ahead waits for one
//! behind and when it leaves that one behind — the stall counted on the
//! node's Clock (ADR-0068, amendment 2026-11-15).

use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use persist::storage::ChunkReader;
use xcore::Clock;
use xcore::clock::between;
use xcore::wake::Wake;

use xcore::lock::Locked;

use super::KEPT_PER_READER;

/// One read of Xmip Storage and the last chunks it took, the word a
/// departure held back waits on, how long one taking nothing is waited for
/// (`[tuning] stream_stall`), and the Clock that is counted on.
pub(super) struct OneRead {
    pub(super) source: Mutex<Source>,
    took: Wake,
    stall: Duration,
    clock: Arc<dyn Clock>,
}

pub(super) struct Source {
    /// What reads on; `None` while a departure reads the next chunk with it
    /// ([`Taking`]), the source's lock let go of meanwhile.
    reader: Option<ChunkReader<'static>>,
    #[expect(
        clippy::rc_buffer,
        reason = "a chunk is kept as Xmip Storage read it, its Vec moved in whole: an Arc<[u8]> \
                  would copy every chunk once more"
    )]
    pub(super) window: VecDeque<Arc<Vec<u8>>>,
    /// The place in the Stream of the window's first chunk; the read's
    /// next is the window's end, `first + window.len()`.
    first: u64,
    ended: bool,
    /// Why the read failed, said to every departure of it.
    failed: Option<(io::ErrorKind, String)>,
    /// The departures taking from it.
    pub(super) readers: Vec<Reader>,
}

/// A departure taking from a read: its number, the place of the next chunk
/// it takes, and when it last took one, or joined, on the node's clock.
pub(super) struct Reader {
    number: u64,
    next: u64,
    took: i128,
}

/// What a read gives a departure for the chunk at its place.
pub(super) enum Next {
    #[expect(
        clippy::rc_buffer,
        reason = "a chunk is lent as Xmip Storage read it: an Arc<[u8]> would copy it once more"
    )]
    Chunk(Arc<Vec<u8>>),
    End,
    Behind,
}

/// The chunks a read keeps while `readers` departures take from it: the
/// one lent where one does, and [`KEPT_PER_READER`] for each other.
fn kept(readers: usize) -> usize {
    (KEPT_PER_READER * readers.saturating_sub(1)).max(1)
}

/// The shortest wait left at `now` of the `readers` whose next chunk is
/// `first`, each waited for until it took nothing for `stall`; none where
/// every one of them has.
fn left(readers: &[Reader], first: u64, stall: Duration, now: i128) -> Option<Duration> {
    readers
        .iter()
        .filter(|reader| reader.next == first)
        .filter_map(|reader| stall.checked_sub(between(reader.took, now)))
        .filter(|left| !left.is_zero())
        .min()
}

/// The read's next chunk being read by one departure of it, with the
/// source's lock let go of: the reader, given back however that ends.
struct Taking<'a> {
    read: &'a OneRead,
    reader: Option<ChunkReader<'static>>,
}

impl Drop for Taking<'_> {
    /// The reader given back and those waiting for its chunk woken. One that
    /// panicked reads no more: where it stands is not known.
    fn drop(&mut self) {
        let mut source = self.read.source.locked();
        source.reader = self.reader.take();
        if std::thread::panicking() {
            let why = "the read of the Stream's next chunk panicked";
            source.failed = Some((io::ErrorKind::Other, why.to_string()));
        }
        drop(source);
        self.read.took.notify_all();
    }
}

impl Source {
    /// Whether a departure reads its next chunk from Xmip Storage now.
    pub(super) const fn taking(&self) -> bool {
        self.reader.is_none()
    }

    /// What Xmip Storage answered for the next chunk, kept.
    fn answered(&mut self, next: io::Result<Option<Vec<u8>>>) {
        match next {
            Ok(Some(chunk)) => {
                self.window.push_back(Arc::new(chunk));
                while self.window.len() > kept(self.readers.len()) {
                    self.window.pop_front();
                    self.first += 1;
                }
            }
            Ok(None) => self.ended = true,
            Err(failed) => self.failed = Some((failed.kind(), failed.to_string())),
        }
    }

    /// Whether one more departure, at `place`, may take from this read: a
    /// chunk it keeps, the next it takes, or one ahead it reads on to
    /// while what it keeps for the rest stays within what it may keep.
    pub(super) fn reaches(&self, place: u64) -> bool {
        let Some(ahead) = place.checked_sub(self.first) else {
            return false;
        };
        self.failed.is_none()
            && (ahead <= self.window.len() as u64 || ahead < kept(self.readers.len() + 1) as u64)
    }

    /// Departure `number` taking from it from `place` on, joined `now`.
    pub(super) fn join(&mut self, number: u64, place: u64, now: i128) {
        self.readers.push(Reader {
            number,
            next: place,
            took: now,
        });
    }

    /// How much longer the next chunk waits at `now`: the read keeps all
    /// it may, and a departure whose next is the first kept took a chunk
    /// less than `stall` before — the shortest such wait left. One that
    /// took nothing for `stall` is left behind.
    fn waits(&self, stall: Duration, now: i128) -> Option<Duration> {
        if self.window.len() < kept(self.readers.len()) {
            return None;
        }
        left(&self.readers, self.first, stall, now)
    }

    fn reader(&mut self, number: u64) -> Option<&mut Reader> {
        self.readers
            .iter_mut()
            .find(|reader| reader.number == number)
    }
}

impl OneRead {
    /// `reader`, read on from `place`, its chunk next; one of its
    /// departures taking nothing for `stall` on `clock` is left behind.
    pub(super) fn opened(
        reader: ChunkReader<'static>,
        place: u64,
        (stall, clock): (Duration, &Arc<dyn Clock>),
    ) -> Self {
        Self {
            source: Mutex::new(Source {
                reader: Some(reader),
                window: VecDeque::new(),
                first: place,
                ended: false,
                failed: None,
                readers: Vec::new(),
            }),
            took: Wake::new(),
            stall,
            clock: Arc::clone(clock),
        }
    }

    /// The chunk at `place` for departure `number`: kept, or read on to —
    /// the chunks between kept for those behind it, and the next held back
    /// while one of them is to take the first kept and is still taking
    /// ([`Source::waits`]). Xmip Storage is asked with the source's lock let
    /// go of, by one departure at a time; those waiting for its chunk wait
    /// for that one, and whoever takes a chunk kept, joins or leaves does not.
    pub(super) fn chunk(&self, number: u64, place: u64) -> io::Result<Next> {
        let mut source = self.source.locked();
        loop {
            if let Some((kind, why)) = &source.failed {
                return Err(io::Error::new(*kind, why.clone()));
            }
            let Some(ahead) = place.checked_sub(source.first) else {
                return Ok(Next::Behind);
            };
            let ahead = usize::try_from(ahead).unwrap_or(usize::MAX);
            if let Some(chunk) = source.window.get(ahead).map(Arc::clone) {
                if let Some(me) = source.reader(number) {
                    me.next = place + 1;
                    me.took = self.clock.monotonic_nanos();
                }
                drop(source);
                self.took.notify_all();
                return Ok(Next::Chunk(chunk));
            }
            if source.ended {
                return Ok(Next::End);
            }
            if let Some(left) = source.waits(self.stall, self.clock.monotonic_nanos()) {
                source = self.took.wait_timeout(&self.source, source, left).0;
                continue;
            }
            let Some(mut reader) = source.reader.take() else {
                source = self.took.wait(&self.source, source);
                continue;
            };
            drop(source);
            let mut taking = Taking {
                read: self,
                reader: None,
            };
            let next = reader.next_chunk();
            taking.reader = Some(reader);
            self.source.locked().answered(next);
            drop(taking);
            source = self.source.locked();
        }
    }
}

/// Departure `number` gone from `read`, which is let go from `reads` once
/// none takes from it; one held back for it goes on.
pub(super) fn leave(reads: &mut Vec<Arc<OneRead>>, read: &Arc<OneRead>, number: u64) {
    let mut source = read.source.locked();
    source.readers.retain(|reader| reader.number != number);
    let none = source.readers.is_empty();
    drop(source);
    read.took.notify_all();
    if none {
        reads.retain(|kept| !Arc::ptr_eq(kept, read));
    }
}

#[cfg(test)]
mod tests {
    use xcore::clock::Stepped;

    use super::*;

    #[test]
    fn one_behind_is_waited_for_what_is_left_of_its_stall_and_left_behind_after() {
        let clock = Stepped::default();
        let stall = Duration::from_millis(100);
        let reader = |number, next| Reader {
            number,
            next,
            took: clock.monotonic_nanos(),
        };
        // Departure 1 is ahead; 2 and 3 are to take the first kept, 3 last
        // having taken 40 ms after 2.
        let mut readers = vec![reader(1, 9), reader(2, 4)];
        clock.pass(Duration::from_millis(40));
        readers.push(reader(3, 4));
        clock.pass(Duration::from_millis(30));
        let waited = left(&readers, 4, stall, clock.monotonic_nanos());
        assert_eq!(waited, Some(Duration::from_millis(30)), "2's is shortest");
        clock.pass(Duration::from_millis(30));
        let waited = left(&readers, 4, stall, clock.monotonic_nanos());
        assert_eq!(waited, Some(Duration::from_millis(40)), "2 left; 3's left");
        clock.pass(Duration::from_millis(40));
        assert_eq!(left(&readers, 4, stall, clock.monotonic_nanos()), None);
        assert_eq!(readers[0].number, 1);
    }
}
