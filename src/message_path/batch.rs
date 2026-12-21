//! One publication decision per parent. Release reservations on every refusal.
use super::{Arrived, Pickup, Published, ReceiveGate, Runtime};
use crate::arrival::Staged;
use journey::Journey;

pub(super) fn publish(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    stage: &Staged,
    children: &[Arrived],
) -> Result<(usize, Vec<Journey>), String> {
    use codec::form::Form;
    let publisher = super::publisher(runtime);
    let mut scratch = Vec::new();
    stage.charge(
        children
            .len()
            .saturating_mul(size_of::<Published>() + size_of::<persist::storage::Publication>()),
    )?;
    let mut plans = Vec::<Published>::with_capacity(children.len());
    let mut writes = Vec::with_capacity(children.len());
    let withdraw = |plans: &[Published]| {
        for plan in plans {
            runtime.send.withdrawn(&plan.lined);
        }
    };
    for child in children {
        stage.keep().inspect_err(|_| withdraw(&plans))?;
        let (write, plan) =
            super::plan(&publisher, pickup, gate, child).inspect_err(|_| withdraw(&plans))?;
        plans.push(plan);
        scratch.clear();
        write.write(&mut scratch);
        stage
            .charge(scratch.len())
            .inspect_err(|_| withdraw(&plans))?;
        writes.push(write);
    }
    runtime.send.carry_crossed(runtime.storage.as_ref());
    let records = stage.inline().inspect_err(|_| withdraw(&plans))?;
    let (claims, durable) = if records.is_empty() {
        runtime
            .storage
            .publish_records(stage.parent, writes, stage.ids())
    } else {
        runtime
            .storage
            .publish_inline(stage.parent, writes, records)
    }
    .map_err(|why| {
        withdraw(&plans);
        why.to_string()
    })?;
    durable.wait().map_err(|why| {
        withdraw(&plans);
        why.to_string()
    })?;
    stage.committed();
    let mut journeys = Vec::new();
    let mut held = 0;
    for (child, mut plan) in children.iter().zip(plans) {
        runtime.send.confirmed(&mut plan.lined, &claims);
        if let Arrived::Routed { work, facts, .. } = child {
            for &(_, queue) in &plan.lined.queued {
                runtime.work.ask(queue);
            }
            runtime
                .send
                .handed(plan.lined, &plan.journeys, work, facts, &durable);
        } else {
            runtime.send.withdrawn(&plan.lined);
        }
        pickup.published(&plan.holding);
        held += plan.holding.holds().len();
        journeys.extend(plan.journeys);
    }
    Ok((held, journeys))
}
