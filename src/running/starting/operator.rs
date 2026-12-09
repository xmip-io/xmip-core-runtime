//! What an operator holds on a node as it starts, read back from Xmip
//! Storage before anything serves: its Subscriptions as an operator pauses
//! them (`crate::pickup`), and the scopes an operator paused on it
//! (`crate::scope_pause`; ADR-0014, amendment 2026-12-09).

use std::sync::Arc;

use node::Stage;
use xcore::Clock;

use crate::budget::Ceiling;
use crate::configured_subscription::ConfiguredSubscription;
use crate::linked::Linked;
use crate::pickup::Pickup;
use crate::receiving::Receiving;
use crate::running::Refusal;
use crate::scope_pause::ScopePause;
use crate::send_step::SendStep;
use crate::sending::Sends;
use crate::service::StartupPhase;
use crate::storage::Reached;
use crate::work_step::WorkStep;

/// What an operator pauses on the node: the scopes that take work on it —
/// each Receive Location, Send Port and Work Process it runs — and what was
/// paused there before, read back from `storage`; the node's `send` and
/// `work` steps keep to it.
pub(super) fn paused(
    scope: &str,
    (receiving, sends): (&[Receiving], &Sends),
    (send, work): (&Arc<SendStep>, &Arc<WorkStep>),
    (storage, linked): (&Reached, &Linked),
) -> Result<Arc<ScopePause>, Refusal> {
    let at = |stage: Stage, name: &str| format!("{scope}/{}/{name}", stage.name());
    let works = receiving
        .iter()
        .map(|one| at(Stage::Receive, &one.configured.name))
        .chain(sends.served().iter().map(|to| at(Stage::Send, to.name())))
        .chain(
            work.running()
                .iter()
                .map(|one| at(Stage::Process, &one.name)),
        )
        .collect();
    let storage = Arc::clone(storage.storage());
    let pause = ScopePause::open(scope, works, storage, linked.audit.clone())
        .map_err(|problem| Refusal::at(StartupPhase::AcceptWork, vec![problem]))?;
    pause.links(send, work);
    Ok(pause)
}

/// The node's Subscriptions as an operator pauses them: `configured` where
/// it routes, none where it does not ([`Pickup::routing_none`]); a queue
/// read again waits on `clock`; a Replay weighs a Message by `ceiling`.
pub(super) fn picked_up(
    scope: &str,
    configured: Option<Vec<ConfiguredSubscription>>,
    (storage, linked): (&Reached, &Linked),
    (clock, ceiling): (&Arc<dyn Clock>, Ceiling),
) -> Result<Arc<Pickup>, Refusal> {
    let (storage, audit) = (Arc::clone(storage.storage()), linked.audit.clone());
    let timed = (audit, Arc::clone(clock));
    Pickup::timed_by(scope, configured, storage, timed, ceiling)
        .map_err(|problem| Refusal::at(StartupPhase::AcceptWork, vec![problem]))
}
