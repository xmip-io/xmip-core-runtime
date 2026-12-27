//! A batch its far end sends again whole, published whole: every Stream of
//! it through arrival, then one write for all of them. Azure Event Grid
//! posts many events and reads one status for them all; until 2026-12-27
//! each was published as it was carried, so where one failed the others were
//! published again when the batch returned (open problem 701).
//!
//! **One that fails fails them all**, and nothing of any is kept, so every
//! one is new when the batch returns. **One refused is refused alone**: it is
//! refused again however often it is sent, so it holds no other back, and its
//! original is kept once the others are sure to be published.

use persist::storage::{BatchInput, PRIVATE_IDLE, SourceWrite};
use xcore::clock::between;

use super::{
    Arrived, Carried, Pickup, Published, ReceiveGate, ReceivedStream, Runtime, Source, batch,
    crossing, kept_where_refused, plan, publisher,
};

/// One Stream of the batch, arrived: what became of it, and its private
/// Streams until they are published.
struct Member {
    arrived: Arrived,
    source: Option<Source>,
}

/// Every one of `received`, one batch, through the receive cycle
/// ([`super::carry`]), and what became of each, in the order given.
#[must_use]
pub fn carry_together(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    received: Vec<ReceivedStream>,
) -> Vec<Carried> {
    // One statement, one Storage node, as one Stream's cycle asks.
    let statement = persist::storage::statement(runtime.storage);
    let runtime = &runtime.over(&statement);
    let count = received.len();
    match arrived(runtime, gate, received)
        .and_then(|members| published(runtime, pickup, gate, members))
    {
        Ok(carried) => carried,
        Err(reason) => (0..count)
            .map(|_| Carried::failed(format!("nothing of its batch was published: {reason}")))
            .collect(),
    }
}

/// Every Stream of the batch arrived, or why one failed.
fn arrived(
    runtime: &Runtime<'_>,
    gate: &ReceiveGate,
    received: Vec<ReceivedStream>,
) -> Result<Vec<Member>, String> {
    let mut members = Vec::<Member>::with_capacity(received.len());
    let mut renewed = runtime.clock.monotonic_nanos();
    for one in received {
        // The private Streams of those before it, kept from expiring while a
        // long batch arrives.
        if between(renewed, runtime.clock.monotonic_nanos()) >= PRIVATE_IDLE / 5 {
            for source in members.iter().filter_map(|member| member.source.as_ref()) {
                source.progress().map_err(|why| why.to_string())?;
            }
            renewed = runtime.clock.monotonic_nanos();
        }
        let mut source = Some(Source::new(None, std::sync::Arc::clone(runtime.storage)));
        // No pickup: a Debatch among them publishes with the batch, never
        // page by page before it.
        let arrived = crossing(runtime, gate, one, None, None, &mut source);
        if let Arrived::Failed { reason } = arrived {
            return Err(reason);
        }
        members.push(Member { arrived, source });
    }
    // Each arrived, so what was refused is kept now, and only now.
    members
        .into_iter()
        .map(
            |Member { arrived, source }| match kept_where_refused(arrived, source.as_ref()) {
                Arrived::Failed { reason } => Err(reason),
                arrived => Ok(Member { arrived, source }),
            },
        )
        .collect()
}

/// Every one of `members` that was not refused published in one write, and
/// each handed on.
fn published(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    members: Vec<Member>,
) -> Result<Vec<Carried>, String> {
    let mut plans = Vec::with_capacity(members.len());
    let mut inputs = Vec::with_capacity(members.len());
    let withdraw = |plans: &[Vec<Published>]| {
        for of_one in plans {
            batch::withdraw(runtime, of_one);
        }
    };
    for member in &members {
        if matches!(member.arrived, Arrived::Refused { .. }) {
            plans.push(Vec::new());
            continue;
        }
        let (planned, input) =
            input(runtime, pickup, gate, member).inspect_err(|_| withdraw(&plans))?;
        plans.push(planned);
        inputs.push(input);
    }
    if inputs.is_empty() {
        return Ok(members
            .into_iter()
            .map(|member| refused(member.arrived))
            .collect());
    }
    runtime.send.carry_crossed(runtime.storage.as_ref());
    let (claims, durable) = runtime
        .storage
        .publish_inputs(inputs)
        .and_then(|(claims, durable)| durable.wait().map(|()| (claims, durable)))
        .map_err(|why| {
            withdraw(&plans);
            format!("Xmip Storage did not take its Publications: {why}")
        })?;
    let mut carried = Vec::with_capacity(members.len());
    for (Member { arrived, source }, plans) in members.into_iter().zip(plans) {
        if matches!(arrived, Arrived::Refused { .. }) {
            carried.push(refused(arrived));
            continue;
        }
        let debatched = if let Arrived::Debatched { staged, .. } = &arrived {
            staged.committed();
            true
        } else {
            false
        };
        if let Some(source) = &source {
            source.in_batch(debatched);
        }
        let children = match &arrived {
            Arrived::Debatched { children, .. } => children.as_slice(),
            one => std::slice::from_ref(one),
        };
        let written = (claims.as_slice(), &durable);
        let (held, journeys) = batch::handed(runtime, pickup, (children, plans), written);
        carried.push(Carried {
            arrived,
            held,
            journeys,
        });
    }
    Ok(carried)
}

/// What `member` publishes: its plans, one for each Message, and its part of
/// the one write.
fn input(
    runtime: &Runtime<'_>,
    pickup: &Pickup,
    gate: &ReceiveGate,
    member: &Member,
) -> Result<(Vec<Published>, BatchInput), String> {
    let (plans, write) = if let Arrived::Debatched {
        staged, children, ..
    } = &member.arrived
    {
        batch::planned(runtime, pickup, gate, staged, children)?
    } else {
        let (write, planned) = plan(&publisher(runtime), pickup, gate, &member.arrived)?;
        (vec![planned], SourceWrite::from(write))
    };
    let source = member.source.as_ref();
    if let Some(input) = source.and_then(|source| source.input(write)) {
        return Ok((plans, input));
    }
    batch::withdraw(runtime, &plans);
    Err("its original is not in the Ledger".into())
}

/// One refused, with nothing published.
const fn refused(arrived: Arrived) -> Carried {
    Carried {
        arrived,
        held: 0,
        journeys: Vec::new(),
    }
}
