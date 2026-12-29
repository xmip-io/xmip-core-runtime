//! How each Work Process a node runs stands, beside its Instances: what its
//! queue holds in the Ledger, how much of that waits behind the head of a
//! sequence, and what failed there — what a Send Port's figures say of its
//! own queue (`crate::send_step::PortFigures`; open problem 93).
//!
//! What waits behind a head is what the step keeps by its sequences
//! (`crate::sequence::Heads`), a page a sequence at most: past a page it is
//! said as *at least*, and the queue's own count says the rest.

use std::fmt;

use xcore::lock::Locked;

use super::WorkStep;

/// One Work Process as its node publishes it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkFigures {
    pub name: String,
    /// The Messages its queue holds, as Xmip Storage counted them at the
    /// last scan, those that failed among them; none before one answered.
    pub queued: Option<u64>,
    /// Those of them this node knows to wait behind the head of a sequence.
    pub behind: usize,
    /// Whether more than it keeps wait behind one.
    pub more: bool,
    /// Those that failed and wait for an operator.
    pub failed: u64,
    /// Since when the oldest of those waits, on Xmip Storage's clock.
    pub oldest_failure: Option<i128>,
}

/// In one line, as its node's snapshot says it.
impl fmt::Display for WorkFigures {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.queued {
            Some(queued) => write!(f, "in its queue {queued}")?,
            None => f.write_str("its queue not read yet")?,
        }
        let least = if self.more { "at least " } else { "" };
        write!(
            f,
            ", waiting behind the head of their sequence {least}{}, failed in its queue {}",
            self.behind, self.failed
        )
    }
}

impl WorkStep {
    /// How each Work Process this node runs stands, as its last publication
    /// read the Ledger ([`WorkStep::published`]) and as its step keeps what
    /// waits behind a sequence's head now.
    #[must_use]
    pub fn figures(&self) -> Vec<WorkFigures> {
        let mut figures = Vec::with_capacity(self.running.len());
        for (at, running) in self.running.iter().enumerate() {
            let (behind, more) = {
                let heads = self.heads[at].locked();
                (heads.kept(), heads.cut())
            };
            let windows = self.windows.locked();
            let (queued, failed, oldest_failure) = windows[at].queue();
            drop(windows);
            figures.push(WorkFigures {
                name: running.name.clone(),
                queued,
                behind,
                more,
                failed,
                oldest_failure,
            });
        }
        figures
    }
}

#[cfg(test)]
mod tests {
    use super::WorkFigures;

    #[test]
    fn a_work_process_says_what_waits_in_its_queue_and_behind_a_head() {
        let read = WorkFigures {
            queued: Some(10_777),
            behind: 256,
            more: true,
            failed: 1,
            ..WorkFigures::default()
        };
        assert_eq!(
            read.to_string(),
            "in its queue 10777, waiting behind the head of their sequence at least 256, \
             failed in its queue 1"
        );
        let unread = WorkFigures::default().to_string();
        assert!(unread.starts_with("its queue not read yet, "), "{unread}");
    }
}
