//! The node's ceiling: the most of one Message a step that must hold it
//! whole takes, and above which a Message is large, and the words of a
//! Message over it (`runtime-model.md` section 3, *Nothing above the
//! ceiling is held whole*; open problems 38, 50 and 256).

use std::fmt;

use super::NodeBudget;
use crate::tuning::Tuning;

/// What a refusal says a Message above the ceiling is over, after its size
/// and the ceiling (`codec::ceiling`, the one sentence of a size over its
/// ceiling).
const HELD_WHOLE: &str = "bytes a step that holds a Message whole takes ([tuning] whole_chunks)";

/// The most bytes of one Message a step that must hold it whole takes: a
/// node's is `[tuning] whole_chunks` chunks, or where it says nothing the
/// smaller of its two byte budgets, so a Message held whole fits either
/// ([`NodeBudget::of`]). A Message above it is large: a Receive Location
/// that takes none refuses it before its sender is told, and routing sends
/// it only to a destination that takes them ([`Ceiling::taken_by`]; open
/// problem 256), the ceiling lifted for them alone; a step that must hold
/// it whole still holds it only to the node's
/// (`crate::receiving::ReceiveGate::ceiling`), and a send whose transport
/// gathers is held to it ([`NodeBudget::hold_send`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ceiling(u64);

impl Ceiling {
    /// `bytes`, one at least.
    #[must_use]
    pub const fn of(bytes: u64) -> Self {
        Self(if bytes == 0 { 1 } else { bytes })
    }

    /// The ceiling of a node run by `tuning`, on this machine.
    #[must_use]
    pub fn node(tuning: &Tuning) -> Self {
        NodeBudget::of(tuning).ceiling
    }

    /// The bytes it is.
    #[must_use]
    pub const fn bytes(self) -> u64 {
        self.0
    }

    /// `Ok` where `size` bytes may be held whole.
    ///
    /// # Errors
    /// `size` is above the ceiling: refused in words, never held.
    pub fn admits(self, size: u64) -> Result<(), Over> {
        self.within(size, HELD_WHOLE)
    }

    /// `Ok` where a Message of `size` bytes is no large Message for
    /// `taker` — a Receive Location, a Send Port or Group, a Work Process,
    /// by its words (`the Send Port 'Billing'`) — that takes none.
    ///
    /// # Errors
    /// `size` is above the ceiling, in words naming `taker` and the switch
    /// it lacks: `"70000000 bytes is over the 64240000 bytes the Send Port
    /// 'Billing' takes: it takes no large Messages (allow_large_message;
    /// [tuning] whole_chunks)"`.
    pub fn taken_by(self, size: u64, taker: &str) -> Result<(), Over> {
        self.within(size, &NoLarge(taker).to_string())
    }

    /// Why `taker`, a Receive Location that takes no large Messages,
    /// refused one it read no further than its ceiling and a byte of: how
    /// large it is, nothing read to know — `"a Message over the 64240000
    /// bytes the Receive Location 'In' takes: it takes no large Messages
    /// (allow_large_message; [tuning] whole_chunks)"`.
    #[must_use]
    pub fn refused_by(self, taker: impl fmt::Display) -> Over {
        Over(format!("a Message over the {} {}", self.0, NoLarge(taker)))
    }

    fn within(self, size: u64, what: &str) -> Result<(), Over> {
        let wide = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
        codec::ceiling::within(wide(size), wide(self.0), what)
            .map_err(|refused| Over(refused.message))
    }
}

/// What a taker takes and the switch it lacks, after the ceiling's bytes:
/// `"bytes the Send Port 'Billing' takes: it takes no large Messages
/// (allow_large_message; [tuning] whole_chunks)"`, written into the
/// refusal's own words rather than built apart first.
struct NoLarge<T>(T);

impl<T: fmt::Display> fmt::Display for NoLarge<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "bytes {} takes: it takes no large Messages ({}; [tuning] whole_chunks)",
            self.0,
            configure::port::ALLOW_LARGE_MESSAGE
        )
    }
}

/// Why a Message was not held whole: its size is above the ceiling, in
/// words — `"70000000 bytes is over the 64240000 bytes a step that holds a
/// Message whole takes ([tuning] whole_chunks)"`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Over(String);

impl fmt::Display for Over {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Over {}
