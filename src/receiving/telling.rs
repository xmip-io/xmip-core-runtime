//! One arrival's far end and its Location's settling, told once however
//! its carry ends.

use std::sync::mpsc;

use transport::{Acknowledgement, Verdict};
use xcore::spent::on_io;
use xcore::told::told;

use super::refusal::verdict;
use super::turn::Ticket;
use crate::message_path::Carried;
use crate::outcome::Arrived;

/// One arrival's far end and the Location's settling, told once however
/// its carry ends. Carried to its end, it tells the cycle's verdict. A
/// carry that panicked tells it on the way out: the far end hears
/// [`Verdict::Failed`] and keeps the Stream to send again, and the
/// Location settles the arrival as failed — never left waiting for a
/// telling that will not come, which held its receives and its node's
/// stop for good until 2026-10-03.
///
/// Where its arrival has a turn, both are told in it, so the Location
/// settles a receive's ordered arrivals in the order their far ends were
/// told. Until 2026-12-05 the settling was sent once the turn had passed,
/// and a loaded machine could settle the arrival after first (open
/// problem 289).
pub(super) struct Telling {
    pub(super) tell: Option<mpsc::Sender<(Carried, transport::Result<()>)>>,
    pub(super) ticket: Option<Ticket>,
    pub(super) acknowledgement: Option<Acknowledgement>,
}

impl Telling {
    /// The cycle `carried` ended: its far end told and its settling sent.
    pub(super) fn told(mut self, carried: Carried) {
        self.settle(verdict(&carried), carried);
    }

    /// The far end told `verdict` and the Location `carried`, in this
    /// arrival's turn where it has one. The settling is taken only once
    /// the far end is told, so an acknowledgement that panics leaves it
    /// for the drop to send.
    fn settle(&mut self, verdict: Verdict, carried: Carried) {
        let ticket = self.ticket.take();
        let settle = || {
            let answered = self.acknowledge(verdict);
            if let Some(tell) = self.tell.take() {
                told(
                    tell.send((carried, answered)),
                    "an arrival's settling reached no serve of its Location",
                );
            }
        };
        match ticket {
            Some(ticket) => ticket.in_turn(settle),
            None => settle(),
        }
    }

    /// The far end told `verdict`, once: the acknowledgement is taken
    /// before it is given, so one that panics is not given again.
    ///
    /// Telling it is the transport's I/O with its far end — a file deleted
    /// from its drop directory, a reply on a connection — as its Stream's
    /// read is, so it is not its Message's own share (`xcore::spent`).
    /// Counted, its share took it or not by which thread came first: the
    /// telling, or the send reading the share once its far end had it.
    fn acknowledge(&mut self, verdict: Verdict) -> transport::Result<()> {
        let Some(acknowledgement) = self.acknowledgement.take() else {
            return Ok(());
        };
        on_io(|| acknowledgement.acknowledge(verdict))
    }
}

impl Drop for Telling {
    fn drop(&mut self) {
        if self.tell.is_none() {
            return;
        }
        let reason = "its carrying thread panicked before the receive cycle ended";
        let carried = Carried {
            unconfirmed: None,
            arrived: Arrived::Failed {
                reason: reason.to_string(),
            },
            held: 0,
            journeys: Vec::new(),
        };
        self.settle(Verdict::Failed, carried);
    }
}
