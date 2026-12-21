//! The Debatch call already paid for its work. Count control flow, not
//! the ordered children it produced. Loaded units keep their original ABI.
use super::MOST_ACTS;
use process::{Act, Arrival, Event, Refused};

pub(super) enum Children {
    None,
    Direct(std::ops::Range<usize>, Box<super::acts::Plan>),
    Reported,
}

impl Children {
    pub(super) fn reported<'a>(&self, event: &'a Event) -> &'a [Arrival] {
        match (self, event) {
            (Self::Reported, Event::Done { made, .. }) => made,
            _ => &[],
        }
    }
}

pub(super) fn charge(
    carried: &mut usize,
    expected: &mut &[Arrival],
    act: &Act,
) -> Result<(), Refused> {
    if let Act::Publish { message } = act
        && let Some((first, rest)) = expected.split_first()
        && first.message == *message
    {
        *expected = rest;
        return Ok(());
    }
    // Only the exact leading sequence may accompany this completion.
    *expected = &[];
    *carried += 1;
    if *carried > MOST_ACTS {
        return Err(Refused::Unfit(format!(
            "it asked for more than {MOST_ACTS} acts"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_debatch_can_publish_its_ordered_children_once_at_the_limit() {
        let event = Event::Done {
            node: 1,
            made: (1..=12_000)
                .map(|message| Arrival {
                    message,
                    keys: vec![],
                    values: vec![],
                })
                .collect(),
        };
        let mut expected = Children::Reported.reported(&event);
        let mut carried = MOST_ACTS;
        for message in 1..=12_000 {
            charge(&mut carried, &mut expected, &Act::Publish { message }).expect("ordered child");
        }
        let first = Act::Publish { message: 1 };
        assert!(charge(&mut carried, &mut expected, &first).is_err());
        let mut full = MOST_ACTS;
        assert!(charge(&mut full, &mut Children::None.reported(&event), &first).is_err());
        let mut reordered = Children::Reported.reported(&event);
        let mut count = 0;
        charge(&mut count, &mut reordered, &Act::Publish { message: 2 }).expect("extra act");
        charge(&mut count, &mut reordered, &first).expect("ordinary act");
        assert_eq!(count, 2);
    }
}
