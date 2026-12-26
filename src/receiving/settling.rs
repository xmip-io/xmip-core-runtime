//! A Receive Location's arrivals settled once each is carried and told, and
//! whether the Location goes on.

use std::sync::mpsc;

use xcore::told::told;

use super::Receiving;
use super::carrying::Carrying;
use crate::message_path::Carried;

impl Receiving {
    /// Wait for one arrival to be carried and told, hand it to `each`, and
    /// say whether the Location goes on: a telling that failed in a way
    /// saying again will not mend stops it; one that may mend leaves the
    /// far end to deliver it again — at-least-once, never a loss.
    pub(super) fn settle(
        &self,
        each: &mut impl FnMut(&Carried),
        told: &mpsc::Receiver<(Carried, transport::Result<()>)>,
        carrying: &mut Carrying<'_>,
    ) -> Result<(), String> {
        let Ok(one) = told.recv() else {
            carrying.count = 0;
            return Err(self.stopped("a carrying thread ended without telling"));
        };
        self.settled(each, one, carrying)
    }

    /// One arrival carried and told, `one`, handed to `each`; whether the
    /// Location goes on, as [`Receiving::settle`] says.
    pub(super) fn settled(
        &self,
        each: &mut impl FnMut(&Carried),
        (carried, telling): (Carried, transport::Result<()>),
        carrying: &mut Carrying<'_>,
    ) -> Result<(), String> {
        carrying.count -= 1;
        carrying.settled(carried.cycle());
        each(&carried);
        match telling {
            Err(failure) if !failure.retryable => Err(self.stopped(&failure.message)),
            Err(failure) => {
                self.not_told(carrying, &failure.message);
                Ok(())
            }
            Ok(()) => Ok(()),
        }
    }

    /// A telling that may mend, audited the first time its reason is heard
    /// on this Location's serve.
    pub(super) fn not_told(&self, carrying: &mut Carrying<'_>, why: &str) {
        self.heard_once(
            carrying,
            why,
            "could not tell its far end, which sends it again",
        );
    }

    /// `why`, a failure that may mend, audited once for each reason it is
    /// heard for, `what` saying what the Location met and does.
    pub(super) fn heard_once(&self, carrying: &mut Carrying<'_>, why: &str, what: &str) {
        if !carrying.first_heard(why) {
            return;
        }
        if let Some(audit) = &self.audit {
            told(
                audit.failed(
                    "receive",
                    &format!(
                        "{}: the Receive Location '{}' {what}: {why}",
                        carrying.node, self.configured.name
                    ),
                ),
                "a Receive Location's failure that may mend was not audited",
            );
        }
    }
}
