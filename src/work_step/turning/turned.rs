//! How a turn ended.

use persist::storage::Position;

/// How a turn ended.
#[derive(Debug)]
pub enum Turned {
    /// Written: the Instance moved on.
    Done,
    /// No longer at its queued place, or failed there: nothing was tried.
    Gone,
    /// Not now, its claim given back, `why`: another holds it, its Stream does not head its
    /// sequence, no step of its Instance waits for it, its Instance moved on since it was read,
    /// or another Instance took a key it starts by — taken again, it joins that one. And `on`,
    /// what it waits on: a sequence's head, the Instance as it read it, each key it correlates
    /// by that no Instance holds — taken up the moment any node moves one, at once where one
    /// moved already (open problem 46, 2026-11-12); none where another holds it, or it is no
    /// Message to take a turn of.
    Waits { why: String, on: Vec<Position> },
    /// Not now, its claim given back, `why`: what it splits holds `needs` bytes of the node's
    /// batch allowance, which has them and lends them to other work at the moment. Taken again
    /// on this node once that work lets go, or by another node meanwhile. Until 2026-12-25 its
    /// Journey was written Failed for it, though nothing was wrong with the Message.
    NoRoom { why: String, needs: u64 },
    /// Written Failed with why, kept in its queue for an operator.
    Failed(String),
    /// Xmip Storage did not take it, in words.
    Unwritten(String),
}
