//! Advance a Work Process and prepare its outputs in event order.
use super::{ReceivedWork, Taking, acts, publications};
use process::program::Work;
use process::{Act, Event, Handling, Instance, Outcome, Refused, form};
use publications::Children;

impl Taking<'_> {
    fn publish(&mut self, work: &ReceivedWork, message: u128) -> Result<(), Refused> {
        acts::publish(
            self.runtime,
            self.pickup,
            &mut self.made,
            (&work.journey, self.body),
            message,
        )
        .map_err(Refused::Unfit)?;
        self.history.push((Handling::Published, message));
        Ok(())
    }

    fn perform(
        &mut self,
        input: &ReceivedWork,
        node: u32,
        work: &Work,
        message: u128,
    ) -> Result<(Event, Children), String> {
        let split = matches!(work, Work::Debatch(_));
        let direct = split && self.running.flow.publishes_debatch(node);
        let start = direct.then(|| self.made.prepare_direct());
        let mut plan = acts::Plan::default();
        let event = acts::work(
            self.runtime,
            (self.running, (&input.journey).into()),
            &mut self.made,
            (node, work, message),
            direct.then_some(acts::Direct {
                pickup: self.pickup,
                source: (&input.journey, self.body),
                plan: &mut plan,
            }),
        )?;
        let children = match start {
            _ if !split || !matches!(event, Event::Done { .. }) => Children::None,
            Some(first) => Children::Direct(first..self.made.records.len(), Box::new(plan)),
            None => Children::Reported,
        };
        Ok((event, children))
    }

    fn record_outputs(&mut self, event: &Event, children: &Children) {
        if let Children::Direct(range, _) = children {
            for record in &self.made.records[range.clone()] {
                self.history.push((Handling::Made, record.message.value()));
            }
        } else if let Event::Done { made, .. } = event {
            for child in made {
                self.history.push((Handling::Made, child.message));
            }
        }
    }

    /// `instance` advanced on `event` and every act carried out, until no
    /// work is asked for: how it ended, where it did.
    pub(super) fn advance(
        &mut self,
        work: &ReceivedWork,
        instance: &mut Instance,
        checkpoint: &mut form::Checkpoint,
        event: Event,
        now: i128,
    ) -> Result<Option<Outcome>, Refused> {
        let mut events = std::collections::VecDeque::from([(event, Children::None)]);
        let mut ended = None;
        let mut carried = 0;
        while let Some((event, children)) = events.pop_front() {
            let acts = self
                .running
                .flow
                .advance_checkpoint(instance, checkpoint, &event, now)?;
            let mut expected = children.reported(&event);
            if let Children::Direct(range, plan) = children {
                self.made.plan.append(*plan);
                for record in &self.made.records[range] {
                    self.history
                        .push((Handling::Published, record.message.value()));
                }
            }
            for act in acts {
                publications::charge(&mut carried, &mut expected, &act)?;
                let (next, output) = match act {
                    Act::Work {
                        node,
                        work: asked,
                        message,
                    } => self.perform(work, node, &asked, message),
                    Act::Combine { node, messages } => acts::combine(
                        self.runtime,
                        (self.running, (&work.journey).into()),
                        &mut self.made,
                        (node, checkpoint.members().chain(messages)),
                    )
                    .map(|event| (event, Children::None)),
                    Act::Publish { message } => {
                        self.publish(work, message)?;
                        continue;
                    }
                    Act::Ended(outcome) => {
                        ended = Some(outcome);
                        continue;
                    }
                }
                .map_err(Refused::Unfit)?;
                self.record_outputs(&next, &output);
                events.push_back((next, output));
            }
        }
        Ok(ended)
    }
}
