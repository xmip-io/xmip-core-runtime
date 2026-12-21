//! Assemble a Batch in member order with a cache local to this act.
use super::{Made, Running, Runtime, arrival, stored};
use message::{Message, MessageCreationSource};
use process::Event;
use std::collections::HashMap;
use xcore::MessageId;

/// The Messages `messages` made one at `node`: their Sections in order,
/// the first one's context.
pub(in crate::work_step) fn combine(
    runtime: &Runtime<'_>,
    running: &Running,
    made: &mut Made,
    (node, mut messages): (u32, impl Iterator<Item = u128>),
) -> Result<Event, String> {
    let Some(head) = messages.next() else {
        return Ok(Event::Done {
            node,
            made: Vec::new(),
        });
    };
    let budget = runtime.budget;
    let available = budget.batches.most().saturating_sub(budget.batches.held());
    let window = budget.chunk.min(available);
    // Only Combine can reuse these reads. Release even a small cached
    // prefix as soon as the adaptive policy switches to Ledger reads.
    let mut cache = HashMap::<u128, Message>::new();
    let mut bytes = 0_u64;
    let mut persisted = budget.batch_persist == Some(true);
    let mut member = |id| {
        // A Message created in this turn has no Ledger row yet.
        if let Some(message) = made.messages.get(&id) {
            return Ok(message.message.clone());
        }
        if persisted {
            return stored(runtime, id);
        }
        if let Some(message) = cache.get(&id) {
            return Ok(message.clone());
        }
        let message = stored(runtime, id)?;
        if budget.batch_persist.is_none() {
            let metadata = size_of::<Message>().saturating_add(size_of_val(message.sections()));
            bytes = bytes
                .saturating_add(message.length())
                .saturating_add(metadata as u64);
            if bytes > window {
                persisted = true;
                cache = HashMap::new();
                return Ok(message);
            }
        }
        cache.insert(id, message.clone());
        Ok::<_, String>(message)
    };
    let first = member(head)?;
    let mut sections = first.sections().to_vec();
    for id in messages {
        sections.extend_from_slice(member(id)?.sections());
    }
    drop(cache);
    let batch = first.transformed(
        MessageId::new(runtime.ids.next_u128()),
        sections,
        first.context().clone(),
        MessageCreationSource::Batch,
    );
    let id = made.add(batch);
    Ok(Event::Done {
        node,
        made: vec![arrival(running, id, made)?],
    })
}
