//! A turn may make and publish many children. Keep only the history that
//! can survive the checkpoint, with the input separate for failure recovery.
use super::written::entry;
use process::{Handling, Instance, instance::MOST_HISTORY};
use std::collections::VecDeque;

#[derive(Default)]
pub(super) struct History {
    input: Vec<(Handling, u128)>,
    output: VecDeque<(Handling, u128)>,
    earlier: u64,
}

impl History {
    pub(super) fn push(&mut self, event: (Handling, u128)) {
        if matches!(event.0, Handling::Made | Handling::Published) {
            if self.output.len() == MOST_HISTORY {
                self.output.pop_front();
                self.earlier = self.earlier.saturating_add(1);
            }
            self.output.push_back(event);
        } else {
            // Resume and the incoming Message or timer precede all output.
            self.input.push(event);
        }
    }

    pub(super) fn apply(self, instance: &mut Instance, now: i128, journey: u128, failed: bool) {
        for (what, message) in self.input {
            instance.handled(entry(now, what, message, journey));
        }
        if !failed {
            instance.earlier = instance.earlier.saturating_add(self.earlier);
            for (what, message) in self.output {
                instance.handled(entry(now, what, message, journey));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_large_turn_preserves_the_same_tail_or_only_its_input_on_failure() {
        for failed in [false, true] {
            let mut actual = Instance::new();
            actual.handled(entry(1, Handling::Arrived, 9, 8));
            let mut expected = actual.clone();
            let mut history = History::default();
            history.push((Handling::Started, 10));
            expected.handled(entry(2, Handling::Started, 10, 11));
            for what in [Handling::Made, Handling::Published] {
                for id in 12..4108 {
                    history.push((what, id));
                    if !failed {
                        expected.handled(entry(2, what, id, 11));
                    }
                }
            }
            assert_eq!(history.output.len(), MOST_HISTORY);
            history.apply(&mut actual, 2, 11, failed);
            assert_eq!(actual, expected);
        }
    }
}
