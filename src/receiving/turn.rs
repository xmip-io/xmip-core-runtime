//! The turn a receive's ordered arrivals tell their far ends in: one
//! after another, in the order they came, however their carries end.
//!
//! **A pass wakes the one arrival whose turn it is**, never every arrival
//! waiting (learn-rust-performance P9): each waiting arrival is kept by its
//! place, and the pass unparks the next place's thread alone. Woken all at
//! each pass, every waiting carry of a burst side by side was woken once a
//! Message to find it was not yet its turn, 8% of a node's processor time
//! through 20,000 files of 1 KB (the 2026-12-09 performance hunt).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::thread::Thread;
use xcore::lock::Locked;

/// Whose turn it is to tell its far end: the place, among one receive's
/// arrivals, of the next to be told, and the arrivals waiting for theirs.
#[derive(Default)]
pub(super) struct Turn {
    next: Mutex<Next>,
}

#[derive(Default)]
struct Next {
    /// The place whose turn it is.
    place: usize,
    /// Each arrival waiting for its turn, by its place.
    waiting: HashMap<usize, Thread>,
}

/// One arrival's place in its receive's turn. Its turn passes when it has
/// told its far end, or when it is dropped without — a carry that panicked
/// — so the arrivals after it are never left waiting.
pub(super) struct Ticket {
    pub(super) turn: Arc<Turn>,
    pub(super) place: usize,
    pub(super) passed: bool,
}

impl Ticket {
    /// `tell` once every arrival before this one has told, and then the
    /// next one's turn.
    pub(super) fn in_turn<T>(mut self, tell: impl FnOnce() -> T) -> T {
        self.wait();
        let told = tell();
        self.pass();
        told
    }

    /// Parked until its turn. A park may end with nothing unparked, and an
    /// unpark given before the park is kept for it, so the turn is read
    /// again each time it ends.
    fn wait(&self) {
        let mut next = self.turn.next.locked();
        while next.place != self.place {
            next.waiting.insert(self.place, std::thread::current());
            drop(next);
            std::thread::park();
            next = self.turn.next.locked();
        }
        next.waiting.remove(&self.place);
    }

    fn pass(&mut self) {
        self.passed = true;
        let mut next = self.turn.next.locked();
        next.place = self.place + 1;
        if let Some(waiter) = next.waiting.get(&next.place) {
            waiter.unpark();
        }
    }
}
impl Drop for Ticket {
    fn drop(&mut self) {
        if !self.passed {
            self.wait();
            self.pass();
        }
    }
}
