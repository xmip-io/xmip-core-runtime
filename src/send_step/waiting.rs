//! A sequence headed by a send here is rechecked when that send settles.
//! Ask Storage to wake only heads this node is not already sending.

use std::collections::HashMap;

use super::state::Ahead;
use persist::storage::{Position, Watched};

use super::SendStep;

fn remote(positions: &[Position], ahead: &HashMap<u128, Ahead>) -> Vec<Position> {
    positions
        .iter()
        .copied()
        .filter(|position| match position.watched {
            Watched::Head(head) => !ahead.contains_key(&head),
            _ => true,
        })
        .collect()
}

impl SendStep {
    pub(super) fn wait_on_remote(&self, positions: &[Position], queue: u128) {
        let positions = remote(positions, &self.lock().ahead);
        if !positions.is_empty() {
            self.watch.wait_on(&positions, queue);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_locally_headed_sequence_defers_its_storage_watch() {
        let local = Position {
            watched: Watched::Head(7),
            at: 1,
        };
        let other = Position {
            watched: Watched::Head(8),
            at: 2,
        };
        let instance = Position {
            watched: Watched::Instance(7),
            at: 3,
        };
        let positions = [local, other, instance];
        let mut ahead = HashMap::from([(
            7,
            Ahead {
                id: xcore::XmipJourneyId::new(1),
                holder: 9,
                next: None,
            },
        )]);
        assert_eq!(remote(&positions, &ahead), [other, instance]);
        ahead.clear();
        assert_eq!(remote(&positions, &ahead), positions);
    }
}
