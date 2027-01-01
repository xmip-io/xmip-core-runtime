//! Assemble a Batch in member order with a cache local to this act.
use super::{Keyed, Made, Running, Runtime, arrival, stored};
use crate::budget::Budget;
use message::XmipMessage;
use process::Event;
use std::collections::HashMap;
use xcore::XmipMessageId;

/// The Messages `messages` made one at `node`: their Sections in order,
/// the first one's context.
pub(in crate::work_step) fn combine(
    runtime: &Runtime<'_>,
    at: (&Running, Keyed<'_>),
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
    let mut cache = Members::new(&budget.batches, budget.chunk, budget.batch_persist);
    let mut member = |id| {
        // A Message created in this turn has no Ledger row yet.
        if let Some(message) = made.messages.get(&id) {
            return Ok(message.message.clone());
        }
        cache.get(id, || stored(runtime, id))
    };
    let first = member(head)?;
    let mut sections = first.sections().to_vec();
    for id in messages {
        sections.extend_from_slice(member(id)?.sections());
    }
    drop(cache);
    let batch = first.batched(XmipMessageId::new(runtime.ids.next_u128()), sections);
    let id = made.add(batch);
    Ok(Event::Done {
        node,
        made: vec![arrival(at, id, made)?],
    })
}

/// A cache belongs to one Combine. Only automatic mode competes for
/// spare room with other automatic Batches and staged Debatches.
struct Members<'a> {
    budget: &'a Budget,
    chunk: u64,
    charged: u64,
    persist: Option<bool>,
    cached: HashMap<u128, XmipMessage>,
}

impl<'a> Members<'a> {
    fn new(budget: &'a Budget, chunk: u64, persist: Option<bool>) -> Self {
        Self {
            budget,
            chunk,
            charged: 0,
            persist,
            cached: HashMap::new(),
        }
    }

    fn get(
        &mut self,
        id: u128,
        read: impl FnOnce() -> Result<XmipMessage, String>,
    ) -> Result<XmipMessage, String> {
        if self.persist == Some(true) {
            return read();
        }
        if let Some(message) = self.cached.get(&id) {
            return Ok(message.clone());
        }
        let message = read()?;
        if self.persist.is_none() {
            let metadata = size_of::<XmipMessage>().saturating_add(size_of_val(message.sections()));
            let bytes = message.length().saturating_add(metadata as u64);
            // Never wait while holding a prefix. A concurrent worker may
            // have taken the last available bytes during the Ledger read.
            if bytes > self.chunk.saturating_sub(self.charged)
                || self.budget.try_charge(bytes).is_err()
            {
                self.release();
                self.persist = Some(true);
                return Ok(message);
            }
            self.charged += bytes;
        }
        self.cached.insert(id, message.clone());
        Ok(message)
    }

    fn release(&mut self) {
        self.cached = HashMap::new();
        self.budget.release(std::mem::take(&mut self.charged));
    }
}

impl Drop for Members<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use context::Context;
    use message::XmipMessageTreatment;

    fn member(id: u128) -> XmipMessage {
        XmipMessage::received(
            XmipMessageId::new(id),
            Vec::new(),
            Context::new(),
            XmipMessageTreatment::default(),
        )
    }

    #[test]
    fn concurrent_assemblies_cannot_spend_the_same_allowance() {
        let one = size_of::<XmipMessage>() as u64;
        let budget = Budget::new(2 * one);
        let mut first = Members::new(&budget, 3 * one, None);
        first.get(1, || Ok(member(1))).expect("first");
        first.get(1, || Err("read twice".into())).expect("cached");
        assert_eq!(budget.held(), one);
        let mut second = Members::new(&budget, 3 * one, None);
        second.get(2, || Ok(member(2))).expect("second");
        assert_eq!(budget.held(), 2 * one);
        first.get(3, || Ok(member(3))).expect("fall back");
        assert_eq!(budget.held(), one);
        drop(second);
        assert_eq!(budget.held(), 0);
        assert!(first.get(1, || Err("missing".into())).is_err());
        first.get(4, || Ok(member(4))).expect("still reading");
        assert_eq!(budget.held(), 0);
    }

    #[test]
    fn a_failed_member_read_returns_the_allowance_to_debatch() {
        let one = size_of::<XmipMessage>() as u64;
        let budget = Budget::new(2 * one);
        budget.try_charge(one).expect("staged child");
        let combine = || -> Result<XmipMessage, String> {
            let mut members = Members::new(&budget, 2 * one, None);
            members.get(1, || Ok(member(1)))?;
            assert_eq!(budget.held(), 2 * one);
            members.get(2, || Err("missing".into()))
        };
        assert_eq!(combine().expect_err("missing member"), "missing");
        assert_eq!(budget.held(), one);
        budget.release(one);
    }

    #[test]
    fn the_chunk_limit_releases_the_prefix_and_explicit_modes_keep_their_choice() {
        let one = size_of::<XmipMessage>() as u64;
        let budget = Budget::new(3 * one);
        let mut auto = Members::new(&budget, one, None);
        auto.get(1, || Ok(member(1))).expect("fits");
        auto.get(2, || Ok(member(2))).expect("over chunk");
        assert_eq!(budget.held(), 0);
        let busy = budget.hold(budget.most()).expect("busy");
        for persist in [true, false] {
            let mut configured = Members::new(&budget, one, Some(persist));
            configured.get(1, || Ok(member(1))).expect("first");
            assert_eq!(
                configured.get(1, || Err("missing".into())).is_err(),
                persist
            );
        }
        drop(busy);
        assert_eq!(budget.held(), 0);
    }
}
