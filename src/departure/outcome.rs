//! One account of a Send attempt for Journey history and operator views.
use super::{Delivery, Departed};
use route::Subscriber;
use std::fmt;

impl Departed {
    /// What failed before `to` was sent a byte.
    pub(super) fn unsent(to: &Subscriber, retryable: bool, detail: String) -> Self {
        Self::Failed {
            to: to.clone(),
            retryable,
            delivery: Delivery::NotSent,
            detail,
        }
    }
}

/// What departures came to, in words, as a Journey records it.
#[must_use]
pub fn said(departed: &[Departed]) -> String {
    Said(departed).to_string()
}

/// Departures in words, each written straight into the one text
/// [`said`] makes.
struct Said<'a>(&'a [Departed]);

impl fmt::Display for Said<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            return f.write_str("nowhere to go");
        }
        for (place, one) in self.0.iter().enumerate() {
            if place > 0 {
                f.write_str("; ")?;
            }
            match one {
                Departed::Sent { to, presented } if presented.presented() => {
                    write!(f, "sent to {to} presenting {presented}")
                }
                Departed::Sent { to, .. } => write!(f, "sent to {to}"),
                Departed::NoSuchDestination { to } => write!(f, "no Send Location for {to}"),
                Departed::ProcessNotRun { to } => write!(f, "{to} is run by no runtime yet"),
                Departed::NotPermitted { to, decision } => {
                    write!(f, "not permitted to {to}: {decision}")
                }
                Departed::Failed {
                    to,
                    detail,
                    delivery,
                    ..
                } => {
                    let status = match delivery {
                        Delivery::NotSent => "not sent to",
                        Delivery::Rejected => "Delivery rejected by",
                        Delivery::Unconfirmed | Delivery::UnconfirmedNoReplay => {
                            "Delivery unconfirmed for"
                        }
                    };
                    write!(f, "{status} {to}: {detail}")
                }
            }?;
        }
        Ok(())
    }
}
