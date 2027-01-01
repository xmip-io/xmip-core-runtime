//! One publication decision per parent. Release reservations on every refusal.
use super::{Arrived, Pickup, Published, ReceiveGate, Runtime};
use crate::arrival::Staged;
use journey::XmipJourneyStanding;
use persist::storage::{Claim, Durable, SourceWrite};

pub(super) fn publish(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    stage: &Staged,
    children: &[Arrived],
    source: Option<super::Source>,
) -> Result<(usize, Vec<XmipJourneyStanding>), String> {
    let (plans, decision) = planned(runtime, pickup, gate, stage, children)?;
    runtime.send.carry_crossed(runtime.storage.as_ref());
    let answer = match (source, decision) {
        (Some(record), decision) => record.publish(decision),
        (None, SourceWrite::Records(parent, writes, ids)) => runtime
            .storage
            .publish_records(parent, writes, ids)
            .map(|(held, durable)| (Some(held), durable)),
        (None, SourceWrite::Inline(parent, writes, records)) => runtime
            .storage
            .publish_inline(parent, writes, records)
            .map(|(held, durable)| (Some(held), durable)),
        (None, SourceWrite::One(_) | SourceWrite::Seal(..)) => {
            withdraw(runtime, &plans);
            return Err("a Debatch publishes its children together".into());
        }
    };
    let (claims, durable) = answer.map_err(|why| {
        withdraw(runtime, &plans);
        why.to_string()
    })?;
    durable.wait().map_err(|why| {
        withdraw(runtime, &plans);
        why.to_string()
    })?;
    let Some(claims) = claims else {
        withdraw(runtime, &plans);
        return Ok((0, Vec::new()));
    };
    stage.committed();
    Ok(handed(
        runtime,
        pickup,
        (children, plans),
        (&claims, &durable),
    ))
}

/// What each of `plans` lined up on this node's Send pool, let go of: its
/// Publication was not written, or was written by another.
pub(super) fn withdraw(runtime: &Runtime<'_>, plans: &[Published]) {
    for plan in plans {
        runtime.send.withdrawn(&plan.lined);
    }
}

/// The Publication of each of `children`, and the one decision that writes
/// them all under `stage`'s parent; none of them lined up where it fails.
pub(super) fn planned(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    stage: &Staged,
    children: &[Arrived],
) -> Result<(Vec<Published>, SourceWrite), String> {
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
    let withdraw = |plans: &[Published]| withdraw(runtime, plans);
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
    let records = stage.inline().inspect_err(|_| withdraw(&plans))?;
    let decision = if records.is_empty() {
        SourceWrite::Records(stage.parent, writes, stage.ids())
    } else {
        SourceWrite::Inline(stage.parent, writes, records)
    };
    Ok((plans, decision))
}

/// Each of `children`, published as its plan says, handed to the steps that
/// carry it on: how many of its Messages are held, and the Journeys created.
pub(super) fn handed(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    (children, plans): (&[Arrived], Vec<Published>),
    (claims, durable): (&[Claim], &Durable),
) -> (usize, Vec<XmipJourneyStanding>) {
    let mut journeys = Vec::new();
    let mut held = 0;
    for (child, mut plan) in children.iter().zip(plans) {
        runtime.send.confirmed(&mut plan.lined, claims);
        if let Arrived::Routed { message, facts, .. } = child {
            for &(_, queue) in &plan.lined.queued {
                runtime.work.ask(queue);
            }
            runtime
                .send
                .handed(plan.lined, &plan.journeys, message, facts, durable);
        } else {
            runtime.send.withdrawn(&plan.lined);
        }
        pickup.published(&plan.holding);
        held += plan.holding.holds().len();
        journeys.extend(plan.journeys);
    }
    (held, journeys)
}
