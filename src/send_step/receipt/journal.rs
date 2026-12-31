//! A confirmed Send whose hand-on was lost. Keep the whole record in
//! the name so that creation is atomic. No payload, destination address,
//! identity or credentials are kept. This directory has the same trust
//! boundary as the node's other private data.
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::Path;

use codec::cursor::Cursor;
use codec::field::{optional, read_optional};
use codec::form::Form;
use codec::writer::ByteWriter;
use codec::{CodecError, base64};
use journey::{Attempts, Prepared};

use super::{ExecutionId, Progress, Receipt, SendStep, Version, XmipJourneyId, XmipMessageId};

/// What a receipt's name opens with, the number of its form in it.
const OPENS: &str = "v3-";

/// A receipt as its file's name says it: its form in the base 64 of names,
/// which leaves room for it within the 255 characters a file's name may have.
struct Named {
    id: XmipJourneyId,
    version: Version,
    attempts: Attempts,
    /// What left for the far end that took it, where a step made it.
    prepared: Option<Prepared>,
}

impl Form for Named {
    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.id.value())
            .u128_be(self.version.message.value())
            .u128_be(self.version.queue);
        optional(out, self.version.last, |out, entry| {
            out.u128_be(entry.value());
        });
        out.varint(u64::from(self.attempts.location))
            .varint(u64::from(self.attempts.tries));
        optional(out, self.prepared, |out, one| one.write(out));
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            id: XmipJourneyId::new(cursor.u128_be()?),
            version: Version {
                message: XmipMessageId::new(cursor.u128_be()?),
                queue: cursor.u128_be()?,
                last: read_optional(cursor, |c| Ok(ExecutionId::new(c.u128_be()?)))?,
            },
            attempts: Attempts {
                location: count(cursor)?,
                tries: count(cursor)?,
            },
            prepared: read_optional(cursor, Prepared::read)?,
        })
    }
}

fn count(cursor: &mut Cursor<'_>) -> codec::Result<u32> {
    u32::try_from(cursor.varint()?).map_err(|why| CodecError::new(why.to_string()))
}

fn name(id: XmipJourneyId, receipt: &Receipt) -> String {
    let named = Named {
        id,
        version: receipt.version,
        attempts: receipt.progress.attempts(),
        prepared: receipt.progress.prepared.last().copied(),
    };
    format!("{OPENS}{}", base64::encode_url_unpadded(&named.bytes()))
}

fn decode(text: &str) -> Option<(XmipJourneyId, Receipt)> {
    let bytes = base64::decode_url(text.strip_prefix(OPENS)?).ok()?;
    let named = Named::read(&mut Cursor::new(&bytes)).ok()?;
    let receipt = Receipt {
        version: named.version,
        progress: Progress {
            sent: true,
            prepared: named.prepared.into_iter().collect(),
            ..Progress::of(named.attempts)
        },
        departed: Vec::new(),
    };
    // A name with more in it than a receipt says is no receipt.
    (name(named.id, &receipt) == text).then_some((named.id, receipt))
}

pub(super) fn keep(folder: &Path, id: XmipJourneyId, receipt: &Receipt) -> io::Result<()> {
    fs::create_dir_all(folder)?;
    file::synced::directory(folder)?;
    let path = folder.join(name(id, receipt));
    match File::create_new(&path) {
        Ok(marker) => marker.sync_all()?,
        Err(why) if why.kind() == ErrorKind::AlreadyExists => {}
        Err(why) => return Err(why),
    }
    file::synced::directory(&path)
}

pub(super) fn remove(folder: &Path, id: XmipJourneyId, receipt: &Receipt) -> io::Result<()> {
    let path = folder.join(name(id, receipt));
    match fs::remove_file(&path) {
        Ok(()) => file::synced::directory(&path),
        Err(why) if why.kind() == ErrorKind::NotFound => Ok(()),
        Err(why) => Err(why),
    }
}

impl SendStep {
    /// Load before any Send worker can claim a Journey. A recovered
    /// receipt still has to match its exact Ledger version on reclaim.
    pub(crate) fn restore_receipts(&mut self, data: &Path) -> io::Result<()> {
        let folder = data.join("pending-sends");
        self.receipts_at = Some(folder.clone());
        let entries = match fs::read_dir(&folder) {
            Ok(entries) => entries,
            Err(why) if why.kind() == ErrorKind::NotFound => return Ok(()),
            Err(why) => return Err(why),
        };
        let invalid = || io::Error::new(ErrorKind::InvalidData, "invalid pending Send receipt");
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_file() || entry.metadata()?.len() != 0 {
                return Err(invalid());
            }
            let (id, receipt) = entry
                .file_name()
                .to_str()
                .and_then(decode)
                .ok_or_else(invalid)?;
            if self.lock().receipts.pending.insert(id, receipt).is_some() {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::send_step::fixture::step;
    use file::temporary::Folder;
    use xcore::XmipStreamId;

    /// A Message sent as another, transformed and prepared.
    fn transformed() -> Prepared {
        Prepared {
            message: XmipMessageId::new(6),
            taken: XmipStreamId::new(4),
            made: XmipStreamId::new(5),
            length: u64::MAX,
            digest: [0xff; 32],
        }
    }

    /// A receipt with the longest name there is.
    fn longest() -> (XmipJourneyId, Receipt) {
        let receipt = Receipt {
            version: Version {
                message: XmipMessageId::new(u128::MAX),
                queue: u128::MAX,
                last: Some(ExecutionId::new(u128::MAX)),
            },
            progress: Progress {
                location: u32::MAX as usize,
                tries: u32::MAX,
                prepared: vec![transformed()],
                ..Progress::default()
            },
            departed: Vec::new(),
        };
        (XmipJourneyId::new(u128::MAX), receipt)
    }

    #[test]
    fn a_malformed_confirmation_cannot_authorize_skipping_delivery() {
        let data = Folder::new("invalid-send");
        let folder = data.join("pending-sends");
        fs::create_dir(&folder).expect("folder");
        let marker = folder.join(name(longest().0, &longest().1));
        fs::write(&marker, b"unexpected contents").expect("corrupt marker");
        let mut sender = step();
        let why = sender.restore_receipts(&data).expect_err("invalid record");
        assert_eq!(why.kind(), ErrorKind::InvalidData);
        assert!(marker.exists());
    }

    #[test]
    fn what_left_is_read_back_from_a_name_every_file_system_takes() {
        let (id, receipt) = longest();
        let said = name(id, &receipt);
        assert!(said.len() <= 255, "{} characters", said.len());
        let (read, back) = decode(&said).expect("a receipt");
        assert_eq!(read, id);
        assert_eq!(back.progress.prepared, [transformed()]);
        let bytes = base64::decode_url(&said[OPENS.len()..]).expect("base 64");
        let (short, long) = (&bytes[..bytes.len() - 1], [&bytes[..], &[0]].concat());
        for wrong in [short, &long] {
            let wrong = format!("{OPENS}{}", base64::encode_url_unpadded(wrong));
            assert!(decode(&wrong).is_none(), "{wrong}");
        }
    }

    #[test]
    fn only_a_confirmed_matching_version_survives_restart_until_retired() {
        let data = Folder::new("pending-send");
        let id = XmipJourneyId::new(1);
        let version = Version {
            message: XmipMessageId::new(2),
            queue: 3,
            last: Some(ExecutionId::new(4)),
        };
        let mut first = step();
        first.restore_receipts(&data).expect("fresh node");
        let mut progress = Progress {
            location: 2,
            tries: 3,
            prepared: vec![transformed()],
            ..Progress::default()
        };
        first.remember(id, version, &progress, &[]);
        assert!(!data.join("pending-sends").exists());
        progress.sent = true;
        first.remember(id, version, &progress, &[]);
        first.remember(id, version, &progress, &[]);
        drop(first);

        let mut second = step();
        second.restore_receipts(&data).expect("restart");
        assert_eq!(second.receipt(id, version).expect("confirmed").0, progress);
        for other in [
            Version {
                last: None,
                ..version
            },
            Version {
                queue: 4,
                ..version
            },
            Version {
                message: XmipMessageId::new(5),
                ..version
            },
        ] {
            assert!(second.receipt(id, other).is_none());
            second.forget(id, other);
        }
        assert!(second.receipt(id, version).is_some());
        second.forget(id, version);
        let mut third = step();
        third
            .restore_receipts(&data)
            .expect("restart after hand-on");
        assert!(third.receipt(id, version).is_none());
    }
}
