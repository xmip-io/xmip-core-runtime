//! A batch its far end sends again whole, carried by one thread and
//! published in one write (`message_path::carry_together`): one thread, so
//! no thread of the Location's pool waits for another of its batch.

use std::sync::mpsc;

use xcore::spent::Spent;

use super::telling::Telling;
use super::turn::Ticket;
use super::{Receiving, received};
use crate::budget::Held;
use crate::flow::Pacing;
use crate::message_path::{Carried, Runtime, carry_together};
use crate::pickup::Pickup;
use crate::pool::Pool;

impl Receiving {
    /// `arrivals`, one batch holding `places` of its lane, carried on
    /// `pool`, and each told and settled in its place.
    pub(super) fn carry_batch<'env>(
        &'env self,
        pool: &Pool<'_, 'env>,
        runtime: &'env Runtime<'env>,
        pickup: &'env Pickup,
        (arrivals, places, paced): (Vec<transport::Arrived>, Held<'env>, &Pacing),
        (ticket_at, tell): (
            impl Fn(usize) -> Option<Ticket>,
            &mpsc::Sender<(Carried, transport::Result<()>)>,
        ),
    ) {
        let (tellings, streams) = arrivals
            .into_iter()
            .enumerate()
            .map(|(place, arrived)| {
                let (received, acknowledgement) = received::received(arrived, paced);
                let telling = Telling {
                    tell: Some(tell.clone()),
                    ticket: ticket_at(place),
                    acknowledgement: Some(acknowledgement),
                };
                (telling, received)
            })
            .unzip::<_, _, Vec<_>, Vec<_>>();
        let spent = Spent::begin();
        pool.run(Box::new(move || {
            let _entered = spent.entered();
            let lane = runtime.budget.lane(self.gate.lane);
            let bytes = lane.received.hold(runtime.budget.carry());
            let carried = carry_together(runtime, pickup, &self.gate, streams);
            drop(bytes);
            for (telling, carried) in tellings.into_iter().zip(carried) {
                self.audit_refused(&carried);
                telling.told(carried);
            }
            drop(places);
        }));
    }
}
