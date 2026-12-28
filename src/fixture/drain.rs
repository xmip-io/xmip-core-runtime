//! A Send Location's far end that takes each body as it is sent, a piece at
//! a time, and keeps only how long it was: what a test of what a send holds
//! sends large Messages to, as a transport that streams sends them — at the
//! machine's pace, or at a far end's — or one that stops taking until let go.

use std::io::{self, Write};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::time::{Duration, Instant};
use xcore::lock::{Locked, Waited};

/// A far end that reads every body it is sent as it comes and keeps its
/// length, in the order taken, and the deduplication key it came under.
#[derive(Clone, Debug, Default)]
pub struct Drain {
    taken: Arc<Mutex<Vec<(u64, String)>>>,
    /// How long it takes over each piece, where it is slower than the
    /// machine: a network's far end.
    pace: Option<Duration>,
    /// Where it stops taking once it took a piece, until let go.
    stall: Option<Stopped>,
    /// Where it takes its first piece only once every far end of its set
    /// has one to take: sends that depart together, whenever the system
    /// schedules their threads.
    together: Option<Arc<Barrier>>,
}

/// Whether a stalled far end was let go, and the word it waits on.
type Stopped = Arc<(Mutex<bool>, Condvar)>;

/// A far end stopped: let go by [`Stall::release`], or once dropped, so a
/// test that fails never leaves a send waiting for good.
#[derive(Debug)]
pub struct Stall(Stopped);

impl Stall {
    /// The far end takes again.
    pub fn release(&self) {
        let (released, word) = &*self.0;
        *released.locked() = true;
        word.notify_all();
    }
}

impl Drop for Stall {
    fn drop(&mut self) {
        self.release();
    }
}

/// Waits until the far end stopped by `stopped` is let go.
fn stopped_until_released(stopped: &Stopped) {
    let (released, word) = &**stopped;
    let mut held = released.locked();
    while !*held {
        held = word.waited(held);
    }
    drop(held);
}

impl Drain {
    /// A far end that takes its first piece and then stops, taking nothing
    /// until the [`Stall`] is released or dropped: a stuck Send Port.
    #[must_use]
    pub fn stalled() -> (Self, Stall) {
        let stopped = Stopped::default();
        let drain = Self {
            stall: Some(Arc::clone(&stopped)),
            ..Self::default()
        };
        (drain, Stall(stopped))
    }

    /// A far end that takes over each piece written to it at least `pace`,
    /// as a far end across a network sets a send's pace.
    #[must_use]
    pub fn paced(pace: Duration) -> Self {
        Self {
            pace: Some(pace),
            ..Self::default()
        }
    }

    /// `count` far ends, each paced as [`Drain::paced`], that take their
    /// first piece together: a fan-out whose sends depart at once, as a
    /// test of what they share needs, and not when a loaded machine
    /// happens to start each one's thread.
    #[must_use]
    pub fn paced_together(count: usize, pace: Duration) -> Vec<Self> {
        let together = Arc::new(Barrier::new(count));
        (0..count)
            .map(|_| Self {
                pace: Some(pace),
                together: Some(Arc::clone(&together)),
                ..Self::default()
            })
            .collect()
    }

    /// Each body's length it took, with its key, in the order taken.
    #[must_use]
    pub fn taken(&self) -> Vec<(u64, String)> {
        self.taken.locked().clone()
    }

    /// The Send Location `name` sending to it.
    #[must_use]
    pub fn at(self, name: &str) -> crate::sending::Sending {
        let mut sending = super::FarEnd::answering(Box::new(|_| Ok(()))).0.at(name);
        sending.transport = Box::new(self);
        sending
    }
}

/// Bytes counted as they are written, and let go of — each piece taken
/// over at least `pace`, where there is one, and none past the first while
/// stopped.
struct Counted {
    bytes: u64,
    pace: Option<Duration>,
    stall: Option<Stopped>,
    together: Option<Arc<Barrier>>,
}

impl Write for Counted {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Some(together) = self.together.take() {
            together.wait();
        }
        if let Some(stopped) = self.stall.as_ref().filter(|_| self.bytes > 0) {
            stopped_until_released(stopped);
        }
        if let Some(pace) = self.pace {
            // A far end's pace, held to the microsecond: a sleep ends on the
            // system's tick.
            let until = Instant::now() + pace;
            while Instant::now() < until {
                std::hint::spin_loop();
            }
        }
        self.bytes += bytes.len() as u64;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl transport::Transport for Drain {
    fn name(&self) -> &'static str {
        "drain"
    }

    fn directions(&self) -> transport::Directions {
        transport::Directions::SEND
    }

    fn receive_up_to(&self, _most: usize) -> transport::Result<Vec<transport::Arrived>> {
        Ok(Vec::new())
    }

    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Unordered("it receives nothing")
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Polled("it looks and finds nothing")
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Streamed("it counts each piece of the body as it is read")
    }

    fn taking(&self) -> transport::Taking {
        transport::Taking::Streamed("nothing is held, as it finds nothing")
    }

    fn send_from(&self, _target: &str, outgoing: transport::Outgoing<'_>) -> transport::Result<()> {
        let mut counted = Counted {
            bytes: 0,
            pace: self.pace,
            stall: self.stall.clone(),
            together: self.together.clone(),
        };
        let length = outgoing.write_to(&mut counted)?;
        let key = outgoing.key().unwrap_or_default().to_string();
        self.taken.locked().push((length.min(counted.bytes), key));
        Ok(())
    }
}
