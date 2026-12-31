//! A page of audit records as its archive keeps it (ADR-0040, amendment
//! 2026-12-28): JSON, each record as its writer said it in words, and beside
//! them the exact bytes its digest was taken over, so the page proves itself
//! years later with nothing of the node left.

use codec::form::Form;
use codec::{base64, digest};
use persist::PersistError;
use persist::storage::{
    ArchivedAudit, AuditBody, AuditPage, KeptAudit, XmipArchivedStream, XmipStreamRecord,
    chain_digest,
};
use serde::{Deserialize, Serialize};
use xaudit::audit_chain::{Link, Verdict, walk_after};
use xcore::audit_chain::{self, FIRST, Head};

#[derive(Serialize, Deserialize)]
struct Page {
    writer: String,
    /// The number and the digest of the record before the first.
    after: u64,
    previous: String,
    records: Vec<Record>,
}

#[derive(Serialize, Deserialize)]
struct Record {
    id: String,
    number: u64,
    occurred: String,
    action: String,
    /// The record as its writer wrote it, to be read.
    #[serde(rename = "record")]
    said: String,
    digest: String,
    /// Its row and its body as Xmip Storage kept them, in base 64.
    kept: String,
    body: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    streams: Vec<XmipStreamEntry>,
}

#[derive(Serialize, Deserialize)]
struct XmipStreamEntry {
    id: String,
    length: u64,
    sha256: String,
    /// Its record as Xmip Storage kept it, in base 64.
    kept: String,
    /// Its bytes in base 64; absent where they are items of their own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bytes: Option<String>,
}

/// `page` as its archive keeps it.
pub(super) fn written_page(page: &AuditPage) -> Result<Vec<u8>, PersistError> {
    let records = page.records.iter().map(written).collect::<Result<_, _>>()?;
    serde_json::to_vec_pretty(&Page {
        writer: page.writer.clone(),
        after: page.after.position,
        previous: audit_chain::written(&page.after.digest),
        records,
    })
    .map_err(not_one)
}

fn written(record: &ArchivedAudit) -> Result<Record, PersistError> {
    let facts = &record.kept.facts;
    let said = AuditBody::from_bytes(&record.body)?.body;
    Ok(Record {
        id: record.kept.id.to_string(),
        number: facts.position,
        occurred: codec::civil::rfc3339_nanos(i128::from(facts.occurred_unix_nanos)),
        action: facts.action.clone(),
        said: String::from_utf8_lossy(&said).into_owned(),
        digest: audit_chain::written(&facts.digest),
        kept: base64::encode(&record.kept.bytes()),
        body: base64::encode(&record.body),
        streams: record
            .streams
            .iter()
            .map(|stream| XmipStreamEntry {
                id: stream.record.stream.to_string(),
                length: stream.record.length,
                sha256: audit_chain::written(&stream.record.digest),
                kept: base64::encode(&stream.record.bytes()),
                bytes: stream.bytes.as_deref().map(base64::encode),
            })
            .collect(),
    })
}

/// The page an archive kept as `bytes`.
///
/// # Errors
///
/// Where they are not a page of audit records.
pub fn read_page(bytes: &[u8]) -> Result<AuditPage, PersistError> {
    let page: Page = serde_json::from_slice(bytes).map_err(not_one)?;
    let digest = audit_chain::read(&page.previous).ok_or_else(|| not_one("no digest"))?;
    Ok(AuditPage {
        writer: page.writer,
        after: Head {
            position: page.after,
            digest,
        },
        records: page.records.iter().map(read).collect::<Result<_, _>>()?,
    })
}

fn read(record: &Record) -> Result<ArchivedAudit, PersistError> {
    let streams = record.streams.iter().map(|stream| {
        Ok(XmipArchivedStream {
            record: XmipStreamRecord::from_bytes(&base64::decode(&stream.kept)?)?,
            bytes: stream.bytes.as_deref().map(base64::decode).transpose()?,
        })
    });
    Ok(ArchivedAudit {
        kept: KeptAudit::from_bytes(&base64::decode(&record.kept)?)?,
        body: base64::decode(&record.body)?,
        streams: streams.collect::<Result<_, PersistError>>()?,
    })
}

/// Whether an archived page is its writer's chain, whole, from the record it
/// says it is after: each record, its body and the Streams the page carries
/// held to their digests, each chained to the one before. A Stream archived
/// in parts is held to the digest its record says by whoever reads it.
#[must_use]
pub fn whole_page(page: &AuditPage) -> Verdict {
    let links = page.records.iter().map(|one| {
        let streams: Vec<XmipStreamRecord> = one.streams.iter().map(|s| s.record).collect();
        let held = digest::sha256(&one.body) == one.kept.facts.body_digest
            && one.streams.iter().all(|stream| {
                let bytes = stream.bytes.as_deref();
                bytes.is_none_or(|bytes| digest::sha256(bytes) == stream.record.digest)
            });
        Link {
            record: one.kept.id.to_string(),
            position: one.kept.facts.position,
            previous: one.kept.facts.previous,
            digest: one.kept.facts.digest,
            computed: if held {
                chain_digest(&one.kept, &streams)
            } else {
                FIRST
            },
        }
    });
    walk_after(&page.writer, page.after, links)
}

fn not_one(why: impl std::fmt::Display) -> PersistError {
    PersistError::Failed {
        reason: format!("not a page of archived audit records: {why}"),
    }
}
