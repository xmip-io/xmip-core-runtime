//! Resumed Journeys moved on (`super`): each from the cluster's queue of
//! paused Journeys to the end of its destination's, in one hand-on under a
//! claim, as a resumed Subscription's held Message is
//! (`crate::held_work`), and its record done with after it. A node lost
//! between the two leaves the record, and the next to look finds the
//! Journey moved and ends the record.

use debugger::{Change, Read, Which, XmipPausedJourney, of_subscription};
use persist::storage::{Hold, named};
use route::Subscriber;
use xcore::XmipJourneyId;
use xcore::told::told;

use super::Debugging;
use crate::held_work::moved_on;
use crate::message_path::Runtime;
use crate::pickup::Pickup;
use crate::send_step::{Found, read};

/// How many paused Journeys one read takes.
const PAGE: u32 = 256;

impl Debugging {
    /// Every Journey resumed moved on: whether none is left.
    pub(super) fn move_on(&self, runtime: &Runtime<'_>, pickup: &Pickup) -> Result<bool, String> {
        let mut every = true;
        self.each(Which::Resumed, |paused| {
            every &= self.one_moved(runtime, pickup, paused)?;
            Ok(())
        })?;
        Ok(every)
    }

    /// `paused` moved on, its record ended: `false` where another holds its
    /// claim, or its Publication is not written yet, whose write wakes the
    /// next look.
    fn one_moved(
        &self,
        runtime: &Runtime<'_>,
        pickup: &Pickup,
        paused: &XmipPausedJourney,
    ) -> Result<bool, String> {
        let id = XmipJourneyId::new(paused.journey);
        if !self.written(paused.journey)? {
            return Ok(true);
        }
        let token = runtime.ids.next_u128();
        let said = |why: persist::PersistError| why.to_string();
        let claim = runtime
            .storage
            .claim(id, &self.node, token, runtime.send.lease())
            .map_err(said)?;
        let Some(claim) = claim else {
            return Ok(false);
        };
        let given_back = || {
            told(
                runtime.storage.release(&claim),
                "a resumed Journey's claim given back as it was not moved on",
            )
        };
        let mut work = match read(runtime, id, &paused.kept) {
            Ok(Found::Waiting(found)) => found.0,
            Ok(Found::Unreadable(why)) => {
                given_back();
                self.failed("debugger.resume", &format!("the Journey {id}: {why}"));
                return Ok(true);
            }
            Ok(Found::Failed(_) | Found::Finished) => {
                // Moved on before, and done.
                given_back();
                return self.ended(paused.journey).map(|()| true);
            }
            Err(why) => {
                given_back();
                return Err(why);
            }
        };
        let Some(to) = destination(&work.journey, pickup, &paused.subscription) else {
            given_back();
            let why = format!("the Journey {id} leads nowhere this node knows");
            self.failed("debugger.resume", &why);
            return Ok(true);
        };
        let queue = runtime.send.queue(&to);
        let onward = Hold {
            queue,
            journey: id,
            body: paused.kept.clone(),
        };
        // Its Subscription's queue too, where a held Message paused as it
        // was picked up and the write that took it from there was not taken.
        let held = named(&of_subscription(&paused.node, &paused.subscription));
        let journey = (&mut work.journey, "debugger.resume");
        let mut moved = moved_on(runtime, claim.clone(), journey, onward);
        moved.leaves = vec![self.queue, held];
        match runtime.storage.hand_on(moved) {
            Ok((true, _)) => {}
            Ok((false, _)) => return Ok(false),
            Err(why) => {
                given_back();
                return Err(why.to_string());
            }
        }
        self.ended(paused.journey)?;
        runtime.send.ask(queue);
        Ok(true)
    }

    /// The record of the Journey `journey` done with.
    fn ended(&self, journey: u128) -> Result<(), String> {
        self.storage
            .change_debugger(&Change::Release { journey })
            .map(drop)
            .map_err(|why| why.to_string())
    }

    /// The records this node left of Journeys whose Publication it never
    /// wrote, a stop between the two, ended as it starts: nothing of its
    /// own is being written yet.
    pub(super) fn own_unwritten(&self) -> Result<(), String> {
        for which in [Which::Paused, Which::Resumed] {
            self.each(which, |paused| {
                if paused.node == self.node && !self.written(paused.journey)? {
                    self.ended(paused.journey)?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    /// `asked` of each paused Journey `which` finds, a page at a time.
    fn each(
        &self,
        which: Which,
        mut asked: impl FnMut(&XmipPausedJourney) -> Result<(), String>,
    ) -> Result<(), String> {
        let mut after = 0;
        loop {
            let most = PAGE;
            let page = self.read(Read { which, after, most })?.paused;
            for paused in &page {
                asked(paused)?;
            }
            match page.last() {
                Some(last) if page.len() == PAGE as usize => after = last.place,
                _ => return Ok(()),
            }
        }
    }
}

/// Where `journey`, matched to `subscription`, goes on to: its own Send
/// Port, the Work Process it is caused for, or where the Subscription
/// leads.
fn destination(
    journey: &journey::XmipJourney,
    pickup: &Pickup,
    subscription: &str,
) -> Option<Subscriber> {
    let process = || journey.cause().work_process.clone();
    journey
        .send_port
        .clone()
        .map(Subscriber::SendPort)
        .or_else(|| process().map(Subscriber::WorkProcess))
        .or_else(|| pickup.leads_to(subscription))
}
