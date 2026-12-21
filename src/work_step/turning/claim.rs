//! A Work turn's durable claim and dependent reads, in one Storage packet.

use super::{Running, Turned, written};
use crate::message_path::Runtime;
use crate::send_step::Steps;
use crate::send_step::under_claim::{Under, under_read};
use crate::sequence::Queued;
use persist::storage::{Claim, InstanceRecord, ReadWorkError, Taken};

pub(super) fn take(
    runtime: &Runtime<'_>,
    running: &Running,
    queued: &Queued,
) -> Result<(Box<Taken>, i128), Turned> {
    let step = runtime.work;
    if runtime
        .send
        .preference
        .as_ref()
        .is_some_and(|p| !p.processes(&running.name))
    {
        return Err(Turned::Waits {
            why: "another executor is preferred".into(),
            on: Vec::new(),
        });
    }
    let id = queued.journey;
    let asked = step.clock.monotonic_nanos();
    let claim = (id, step.node.as_str(), runtime.ids.next_u128());
    let instance = running.sets.is_empty().then_some(id.value());
    match runtime
        .storage
        .claim_read(running.queue, queued.place(), claim, step.lease, instance)
    {
        Ok(Some(taken)) => Ok((taken, asked)),
        Ok(None) => Err(Turned::Waits {
            why: "another holds it".to_string(),
            on: Vec::new(),
        }),
        Err(why) => Err(Turned::Unwritten(why.to_string())),
    }
}

pub(super) fn read(
    runtime: &Runtime<'_>,
    running: &Running,
    queued: &Queued,
    claim: &Claim,
    taken: Taken,
    asked: i128,
) -> Result<(Under, Option<InstanceRecord>), Turned> {
    let id = queued.journey;
    let (read, record) = match taken.work {
        Ok(work) => (Ok(work.claimed), work.instance),
        Err(ReadWorkError::Unanswered(why)) => (Err(why), None),
        Err(ReadWorkError::Panicked(why)) => {
            return Err(written::panicked(runtime, running, (id, claim), &why));
        }
    };
    let read = under_read(
        runtime,
        (id, queued.place()),
        asked,
        read,
        &mut Steps::default(),
    );
    Ok((read, record))
}
