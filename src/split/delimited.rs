//! Explicit literal framing, shared by receive and Work Processes.
//! A separator can cross chunks. The last separator terminates the last record.
use super::{Record, Split};

#[derive(Clone, Debug)]
pub(crate) struct Records {
    delimiter: Vec<u8>,
    prefix: Vec<usize>,
    maximum: usize,
    count: usize,
}

impl Records {
    pub(crate) fn new(delimiter: &str, count: i64, maximum: i64) -> Result<Self, String> {
        if delimiter.is_empty() || count < 1 || maximum < 1 {
            return Err("Debatch needs a nonempty delimiter and positive record limits".into());
        }
        let delimiter = delimiter.as_bytes().to_vec();
        let mut prefix = vec![0; delimiter.len()];
        let mut matched = 0;
        for i in 1..delimiter.len() {
            while matched > 0 && delimiter[matched] != delimiter[i] {
                matched = prefix[matched - 1];
            }
            if delimiter[matched] == delimiter[i] {
                matched += 1;
            }
            prefix[i] = matched;
        }
        let size = |n| {
            usize::try_from(n)
                .map_err(|_overflow| "Debatch limit exceeds this machine's address space")
        };
        Ok(Self {
            delimiter,
            prefix,
            count: size(count)?,
            maximum: size(maximum)?,
        })
    }

    pub(crate) fn bounded(&self, maximum: u64) -> Self {
        let mut rules = self.clone();
        rules.maximum = rules
            .maximum
            .min(usize::try_from(maximum).unwrap_or(usize::MAX));
        rules
    }

    pub(crate) fn splitter(&self) -> impl Split + use<> {
        Delimited {
            rules: self.clone(),
            matched: 0,
            seen: 0,
            bytes: Vec::new(),
            too_long: false,
            stopped: false,
        }
    }
}

struct Delimited {
    rules: Records,
    matched: usize,
    seen: usize,
    bytes: Vec<u8>,
    too_long: bool,
    stopped: bool,
}

impl Delimited {
    fn finish(&mut self, records: &mut Vec<Record>) {
        if self.seen == self.rules.count {
            self.stopped = true;
            records.push(Record::Refused("record count exceeds max_records".into()));
            return;
        }
        self.seen += 1;
        if self.too_long || self.bytes.len() - self.matched > self.rules.maximum {
            records.push(Record::Refused("record exceeds max_record_bytes".into()));
            self.bytes.clear();
        } else if self.bytes.len() == self.matched {
            records.push(Record::Refused("empty record".into()));
            self.bytes.clear();
        } else {
            self.bytes.truncate(self.bytes.len() - self.matched);
            records.push(Record::Part(std::mem::take(&mut self.bytes)));
        }
        self.matched = 0;
        self.too_long = false;
    }
}

impl Split for Delimited {
    fn feed(&mut self, mut chunk: &[u8], records: &mut Vec<Record>) {
        while !chunk.is_empty() {
            let used = self.feed_prefix(chunk, records);
            chunk = &chunk[used..];
        }
    }

    fn feed_prefix(&mut self, chunk: &[u8], records: &mut Vec<Record>) -> usize {
        for (index, &byte) in chunk.iter().enumerate() {
            if self.stopped {
                break;
            }
            let delimiter = &self.rules.delimiter;
            while self.matched > 0 && delimiter[self.matched] != byte {
                self.matched = self.rules.prefix[self.matched - 1];
            }
            if delimiter[self.matched] == byte {
                self.matched += 1;
            }
            if !self.too_long {
                self.bytes.push(byte);
                self.too_long = self.bytes.len() - self.matched > self.rules.maximum;
            }
            if self.matched == delimiter.len() {
                self.finish(records);
                return index + 1;
            }
        }
        chunk.len()
    }

    fn end(&mut self, records: &mut Vec<Record>) {
        if !self.stopped && (!self.bytes.is_empty() || self.seen == 0 || self.too_long) {
            self.matched = 0;
            self.finish(records);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_dense_chunk_yields_one_record_at_a_time() {
        let bytes = b"A||".repeat(4096);
        let mut input = bytes.as_slice();
        let mut split = Records::new("||", 4096, 1).expect("settings").splitter();
        let mut records = Vec::new();
        for _ in 0..4096 {
            crate::split::advance(&mut split, &mut input, &mut records).expect("progress");
            assert_eq!(records, [Record::Part(vec![b'A'])]);
            records.clear();
        }
        assert_eq!(input, b"");
        split.end(&mut records);
        assert_eq!(records, Vec::<Record>::new());
    }

    #[test]
    fn boundaries_and_limits_are_independent_of_chunk_size() {
        let bytes = b"AabaBabaaba12345abaZab";
        for width in 1..=bytes.len() {
            let mut reader = Records::new("aba", 6, 3).expect("settings").splitter();
            let mut records = Vec::new();
            for chunk in bytes.chunks(width) {
                reader.feed(chunk, &mut records);
            }
            reader.end(&mut records);
            assert_eq!(
                records,
                vec![
                    Record::Part(b"A".to_vec()),
                    Record::Part(b"B".to_vec()),
                    Record::Refused("empty record".into()),
                    Record::Refused("record exceeds max_record_bytes".into()),
                    Record::Part(b"Zab".to_vec())
                ]
            );
        }
    }
}
