//! The push side of Ledger streaming. A full chunk waits until the next
//! byte or finish, so the final chunk and Stream record always go together.
use super::{
    Kept, Written, XmipStorage, XmipStreamChunk, XmipStreamDigest, XmipStreamId, XmipStreamRecord,
};
use crate::encoding::Head;
use std::io::{self, Write};

pub(crate) struct Sink<'a> {
    storage: &'a dyn XmipStorage,
    private: Option<&'a crate::message_path::Source>,
    kept: Kept,
    digest: XmipStreamDigest,
    pending: Vec<u8>,
    chunk: usize,
    remaining: u64,
    pub(crate) failure: Option<String>,
    pub(crate) exceeded: bool,
    /// How what is written begins.
    pub(crate) head: Head,
}

impl<'a> Sink<'a> {
    pub(crate) fn new(
        storage: &'a dyn XmipStorage,
        stream: XmipStreamId,
        chunk: usize,
        most: u64,
    ) -> Self {
        Self {
            storage,
            private: None,
            kept: Kept {
                stream,
                length: 0,
                chunks: 0,
            },
            digest: XmipStreamDigest::default(),
            pending: Vec::new(),
            chunk: chunk.max(1),
            remaining: most,
            failure: None,
            exceeded: false,
            head: Head::new(),
        }
    }

    pub(crate) fn staging(mut self, private: Option<&'a crate::message_path::Source>) -> Self {
        self.private = private;
        self
    }

    fn take(&mut self) -> io::Result<XmipStreamChunk> {
        let index = self.kept.chunks;
        self.kept.chunks = index
            .checked_add(1)
            .ok_or_else(|| io::Error::other("too many chunks"))?;
        let bytes = std::mem::take(&mut self.pending);
        self.digest.update(&bytes);
        self.kept.length += bytes.len() as u64;
        Ok(XmipStreamChunk {
            stream: self.kept.stream,
            index,
            bytes: bytes.into(),
        })
    }

    pub(crate) fn finish(mut self) -> Result<Written, String> {
        if let Some(reason) = self.failure.take() {
            return Err(reason);
        }
        if self.exceeded {
            return Err("receive step exceeded its byte ceiling".into());
        }
        let last = self.take().map_err(|why| why.to_string())?;
        let record = XmipStreamRecord {
            stream: self.kept.stream,
            length: self.kept.length,
            chunks: self.kept.chunks,
            digest: self.digest.finish(),
            written_unix_nanos: 0,
        };
        let (digest, bytes) = (record.digest, last.bytes.clone());
        if let Some(private) = self.private {
            private.append(last, Some(record))
        } else if last.index == 0 {
            self.storage.write_stream(&last, &record)
        } else {
            self.storage.prepare_chunk(last, Some(record))
        }
        .map_err(|why| why.to_string())?;
        Ok(Written::of(self.kept, digest, &bytes))
    }
}

impl Write for Sink<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        if bytes.len() as u64 > self.remaining || self.exceeded {
            self.exceeded = true;
            return Err(io::Error::other("receive step exceeded its byte ceiling"));
        }
        if self.pending.len() == self.chunk {
            let result = self.take().and_then(|piece| {
                if let Some(private) = self.private {
                    return private.append(piece, None).map_err(io::Error::other);
                }
                self.storage
                    .prepare_chunk(piece, None)
                    .map_err(io::Error::other)
            });
            if let Err(why) = result {
                self.failure = Some(why.to_string());
                return Err(why);
            }
        }
        let n = bytes.len().min(self.chunk - self.pending.len());
        self.head.pass(&bytes[..n]);
        self.pending.extend_from_slice(&bytes[..n]);
        self.remaining -= n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn only_a_finished_stream_has_a_record_even_at_an_exact_chunk_boundary() {
        let storage = crate::ledger::in_memory();
        for length in [0_u8, 1, 7, 8, 9, 64] {
            let id = XmipStreamId::new(u128::from(length) + 1);
            let mut sink = Sink::new(storage.as_ref(), id, 8, 64);
            let bytes: Vec<_> = (0..length).collect();
            for piece in bytes.chunks(3) {
                sink.write_all(piece).expect("piece");
                assert!(sink.pending.len() <= 8);
            }
            assert!(storage.read_stream(id).expect("uncommitted").is_none());
            let kept = sink.finish().expect("finished").kept;
            assert_eq!(kept.chunks, u32::from(length).div_ceil(8).max(1));
            let stream = kept.stream(storage, None);
            let mut read = Vec::new();
            stream
                .reader()
                .expect("open")
                .read_to_end(&mut read)
                .expect("read");
            assert_eq!(read, bytes);
        }
    }

    #[test]
    fn a_rejected_output_never_becomes_a_complete_stream() {
        let storage = crate::ledger::in_memory();
        let id = XmipStreamId::new(700);
        let mut sink = Sink::new(storage.as_ref(), id, 4, 7);
        sink.write_all(b"123456").expect("fits");
        assert!(sink.write_all(b"78").is_err());
        assert!(sink.finish().is_err());
        assert!(storage.read_stream(id).expect("absent").is_none());
    }
}
