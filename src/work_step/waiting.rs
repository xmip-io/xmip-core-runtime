//! Sequence waits owned locally are rechecked when their turn ends,
//! instead of asking Storage to echo this node's own head movement.

use std::collections::HashMap;

use persist::storage::{Position, Watched};

use super::WorkStep;
use crate::sequence::Queued;

#[derive(Debug, Default)]
pub(super) struct Local {
    holders: HashMap<u128, usize>,
    deferred: HashMap<u128, Vec<usize>>,
}

impl Local {
    pub(super) fn hold(&mut self, places: &[(u128, u128)]) {
        for (head, _) in places {
            *self.holders.entry(*head).or_default() += 1;
        }
    }

    pub(super) fn waiting(
        &mut self,
        positions: &[Position],
        at: usize,
        except: Option<&Queued>,
    ) -> Vec<Position> {
        positions
            .iter()
            .copied()
            .filter(|position| {
                let Watched::Head(head) = position.watched else {
                    return true;
                };
                let own = except.map_or(0, |queued| {
                    queued
                        .places
                        .iter()
                        .filter(|(queue, _)| *queue == head)
                        .count()
                });
                if self.holders.get(&head).copied().unwrap_or(0) <= own {
                    return true;
                }
                let queues = self.deferred.entry(head).or_default();
                if !queues.contains(&at) {
                    queues.push(at);
                }
                false
            })
            .collect()
    }

    pub(super) fn release(&mut self, places: &[(u128, u128)]) -> Vec<(u128, usize)> {
        let mut recheck = Vec::new();
        for (head, _) in places {
            let Some(held) = self.holders.get_mut(head) else {
                continue;
            };
            *held = held.saturating_sub(1);
            if *held == 0 {
                self.holders.remove(head);
                for at in self.deferred.remove(head).unwrap_or_default() {
                    recheck.push((*head, at));
                }
            }
        }
        recheck
    }
}

impl WorkStep {
    pub(super) fn wait_on(&self, positions: &[Position], at: usize, except: Option<&Queued>) {
        let remote = self.lock().local.waiting(positions, at, except);
        if !remote.is_empty() {
            self.watch.wait_on(&remote, self.running[at].queue);
        }
    }

    pub(super) fn recheck(&self, heads: &[(u128, usize)]) {
        let mut state = self.lock();
        for (head, at) in heads {
            state.readings[*at].moved(*head);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_local_turn_ending_rechecks_every_queue_waiting_on_its_head() {
        let mut local = Local::default();
        local.hold(&[(7, 1), (7, 2)]);
        let position = Position {
            watched: Watched::Head(7),
            at: 3,
        };
        assert_eq!(local.waiting(&[position], 1, None), []);
        assert_eq!(local.waiting(&[position], 2, None), []);
        assert_eq!(local.release(&[(7, 1)]), []);
        assert_eq!(local.release(&[(7, 2)]), [(7, 1), (7, 2)]);
        assert_eq!(local.waiting(&[position], 1, None), [position]);
    }

    #[test]
    fn a_turn_does_not_defer_a_wait_on_itself_when_the_actual_head_is_remote() {
        let mut local = Local::default();
        let queued = Queued {
            journey: xcore::XmipJourneyId::new(1),
            at: (0, 0),
            since: 0,
            places: vec![(7, 1)],
        };
        local.hold(&queued.places);
        let position = Position {
            watched: Watched::Head(7),
            at: 3,
        };
        assert_eq!(local.waiting(&[position], 0, Some(&queued)), [position]);
        assert_eq!(local.release(&queued.places), []);
    }
}
