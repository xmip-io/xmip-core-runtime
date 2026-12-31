//! A confirmed Send whose hand-on was lost. Keep the whole record in
//! the name so that creation is atomic. No payload, destination address,
//! identity or credentials are kept. This directory has the same trust
//! boundary as the node's other private data.
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::Path;

use journey::Prepared;
use xcore::XmipStreamId;

use super::{ExecutionId, Progress, Receipt, SendStep, Version, XmipJourneyId, XmipMessageId};

fn name(id: XmipJourneyId, receipt: &Receipt) -> String {
    let Version {
        message,
        queue,
        last,
    } = receipt.version;
    let last = last.map_or_else(|| "none".into(), |entry| format!("{:x}", entry.value()));
    // The Stream the far end took, where one was prepared for it, and the
    // Message, where it is another than the one sent.
    let prepared = receipt.progress.prepared.last().map_or_else(
        || "none".into(),
        |one| {
            let streams = format!("{:x}.{:x}", one.taken.value(), one.made.value());
            if one.message == message {
                streams
            } else {
                format!("{streams}.{:x}", one.message.value())
            }
        },
    );
    format!(
        "v2-{:x}-{:x}-{queue:x}-{last}-{}-{}-{prepared}",
        id.value(),
        message.value(),
        receipt.progress.location,
        receipt.progress.tries
    )
}

fn decode(text: &str) -> Option<(XmipJourneyId, Receipt)> {
    let mut fields = text.strip_prefix("v2-")?.split('-');
    let number = |word| u128::from_str_radix(word, 16).ok();
    let id = XmipJourneyId::new(number(fields.next()?)?);
    let version = Version {
        message: XmipMessageId::new(number(fields.next()?)?),
        queue: number(fields.next()?)?,
        last: match fields.next()? {
            "none" => None,
            word => Some(ExecutionId::new(number(word)?)),
        },
    };
    let progress = Progress {
        sent: true,
        location: fields.next()?.parse().ok()?,
        tries: fields.next()?.parse().ok()?,
        prepared: match fields.next()? {
            "none" => Vec::new(),
            said => {
                let mut ids = said.split('.').map(number);
                let (taken, made) = (ids.next()??, ids.next()??);
                let left = ids
                    .next()
                    .map_or(Some(version.message), |id| id.map(XmipMessageId::new))?;
                vec![Prepared {
                    message: left,
                    taken: XmipStreamId::new(taken),
                    made: XmipStreamId::new(made),
                }]
            }
        },
        ..Progress::default()
    };
    let receipt = Receipt {
        version,
        progress,
        departed: Vec::new(),
    };
    (name(id, &receipt) == text).then_some((id, receipt))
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

    #[test]
    fn a_malformed_confirmation_cannot_authorize_skipping_delivery() {
        let data = Folder::new("invalid-send");
        let folder = data.join("pending-sends");
        fs::create_dir(&folder).expect("folder");
        let marker = folder.join("v2-1-2-3-none-0-1-none");
        fs::write(&marker, b"unexpected contents").expect("corrupt marker");
        let mut sender = step();
        let why = sender.restore_receipts(&data).expect_err("invalid record");
        assert_eq!(why.kind(), ErrorKind::InvalidData);
        assert!(marker.exists());
        assert!(decode("v2-1-2-3-none-0-1-none-extra").is_none());
        assert!(decode("v2-1-2-3-none-0-1-4.5").is_some());
        let (_, transformed) = decode("v2-1-2-3-none-0-1-4.5.6").expect("another Message");
        assert_eq!(
            transformed.progress.prepared[0].message,
            XmipMessageId::new(6)
        );
        assert!(decode("v2-1-2-3-none-0-1-4.5.6.7").is_none());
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
            prepared: vec![Prepared {
                message: version.message,
                taken: XmipStreamId::new(8),
                made: XmipStreamId::new(9),
            }],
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
