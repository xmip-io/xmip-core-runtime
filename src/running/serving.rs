//! Startup phase 9's second half, begun at the node's activation
//! (`super::activation`; ADR-0031, amendment 2026-11-12): what the serving
//! thread owns for the node's life, the Runtime built once from it, every
//! Receive Location serving, the pickup, and the send step dispatching
//! until they stop.

use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use identity::authenticate::Authenticator;
use identity::authorize::Authorizer;
use identity::identify::{TransportIdentifier, XmipStreamIdentifier};
use message::XmipMessageTreatment;
use route::Gathering;
use xaudit::origin::Origin;
use xcore::{Clock, UuidV7Generator};

use crate::budget::NodeBudget;
use crate::held_work::pick_up_released;
use crate::linked::Linked;
use crate::message_path::Runtime;
use crate::outcome::Tally;
use crate::parties::Parties;
use crate::pickup::Pickup;
use crate::receiving::Receiving;
use crate::send_step::{self, SendStep};
use crate::sending::Sends;
use crate::stopping::Stopping;
use crate::work_step::{self, WorkStep};

/// What the serving thread owns for the node's life.
pub(super) struct Served {
    pub(super) storage: Arc<dyn persist::storage::XmipStorage>,
    pub(super) chunk: usize,
    pub(super) origin: Origin,
    pub(super) linked: Linked,
    pub(super) gathering: Arc<Gathering>,
    pub(super) subscriptions: Vec<route::Subscription>,
    /// The Parties the configuration declares: what a verified identity
    /// resolves to, and what the send side reads a Party's identity from;
    /// lent to the process for as long as this thread holds them.
    pub(super) parties: Arc<Parties>,
    pub(super) pickup: Arc<Pickup>,
    pub(super) send: Arc<SendStep>,
    pub(super) work: Arc<WorkStep>,
    /// Its budgets and its pools' gauges, which its publication reads too.
    pub(super) budget: Arc<NodeBudget>,
    pub(super) sends: Sends,
    pub(super) receiving: Vec<Receiving>,
    /// The nodes one Clock, which the message path tells time by.
    pub(super) clock: Arc<dyn Clock>,
    /// How long one wait on Xmip Storage lasts at most: `[tuning]
    /// storage_wait`, what the debugger waits on a change by.
    pub(super) storage_wait: Duration,
}

/// Startup phase 9's second half: the Runtime built once, and every Receive
/// Location serving on a thread of its own until `stopping` is raised. What
/// the thread owns is let go when the last Location has stopped — listeners
/// closed, sessions ended.
pub(super) fn serve(served: Served, stopping: Arc<Stopping>, tally: Arc<Tally>) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let Served {
            storage,
            chunk,
            origin,
            linked,
            gathering,
            subscriptions,
            parties,
            pickup,
            sends,
            send,
            work,
            budget,
            receiving,
            clock,
            storage_wait,
        } = served;
        let authenticators: Vec<&dyn Authenticator> =
            linked.authenticators.iter().map(AsRef::as_ref).collect();
        let policies: Vec<&dyn Authorizer> = linked.policies.iter().map(AsRef::as_ref).collect();
        let transport_identifiers: Vec<&dyn TransportIdentifier> = linked
            .transport_identifiers
            .iter()
            .map(AsRef::as_ref)
            .collect();
        let stream_identifiers: Vec<&dyn XmipStreamIdentifier> = linked
            .stream_identifiers
            .iter()
            .map(AsRef::as_ref)
            .collect();
        let runtime = Runtime {
            ids: &UuidV7Generator,
            authenticators: &authenticators,
            parties: &*parties,
            subscriptions: &subscriptions,
            gathering: gathering.as_ref(),
            treatment: XmipMessageTreatment::default(),
            sends: &sends,
            send: &send,
            work: &work,
            budget: &budget,
            transport_identifiers: &transport_identifiers,
            stream_identifiers: &stream_identifiers,
            policies: &policies,
            clock: &*clock,
            storage: &storage,
            chunk,
            origin: &origin,
        };

        // The send step dispatches until every Receive Location and the
        // pickup have stopped, so nothing they hand it is left unsent; then
        // it is closed, and what it has in flight is sent before the scope
        // ends.
        let counted = |departure: &send_step::Departure, ended: &send_step::Ended| match ended {
            send_step::Ended::Completed(_) => tally.sent(departure.measured),
            send_step::Ended::Failed { .. } => tally.not_sent(),
            _ => {}
        };
        std::thread::scope(|scope| {
            let (runtime, tally, counted) = (&runtime, &*tally, &counted);
            scope.spawn(move || send_step::dispatch(scope, runtime, counted));
            let pickup_ref = &*pickup;
            scope.spawn(move || work_step::dispatch(scope, runtime, pickup_ref));
            std::thread::scope(|serving| {
                for location in &receiving {
                    let (pickup, stopping) = (&*pickup, &*stopping);
                    // Where it counts, resolved once as it starts.
                    let place = tally.place(&location.configured.name);
                    serving.spawn(move || {
                        let served =
                            location.serve(serving, runtime, pickup, stopping, |carried| {
                                tally.record(place, carried);
                            });
                        if let Err(why) = served {
                            tally.fail(&location.configured.name, why);
                        }
                    });
                }
                let (pickup, stopping) = (&*pickup, &*stopping);
                serving.spawn(move || pick_up_released(runtime, pickup, stopping));
                // The debugger: told of each change, and moving on what is resumed.
                let debugging = pickup.debugging();
                serving.spawn(move || debugging.run(runtime, pickup, storage_wait));
                let receiving = &receiving;
                // A receive that waits on its far end is ended, not waited out.
                serving.spawn(move || {
                    while !stopping.wait(Duration::MAX) {}
                    debugging.stop();
                    for location in receiving {
                        location.transport.stop_waiting();
                    }
                });
            });
            runtime.send.close();
            runtime.work.close();
        });
    })
}
