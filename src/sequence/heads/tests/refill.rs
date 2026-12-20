//! Sharing a due page across interleaved Work Process sequences.

use super::{Heads, SEQUENCE, queued};

#[test]
fn one_page_refills_interleaved_cuts_without_crossing_the_read_frontier() {
    let mut heads = Heads::default();
    let mut page = Vec::new();
    for place in 10_u64..16 {
        let queue = u128::from(place % 2);
        let id = u128::from(place);
        let mut one = queued(id, place, id);
        one.places[0].0 = queue;
        page.push(one);
    }
    heads.lanes.entry(0).or_default().cut = Some(10);
    heads.lanes.entry(1).or_default().cut = Some(11);
    heads.refill_page((0, 10), &page, (Some(16), 14));
    assert_eq!(heads.kept(), 4);
    for queue in [0, 1] {
        let lane = &heads.lanes[&queue];
        assert_eq!(lane.waiting.len(), 2);
        assert!(lane.waiting.iter().all(|one| one.place() < 14));
        assert_eq!(lane.cut, None);
    }
}

#[test]
fn a_page_cannot_fill_a_lane_with_an_earlier_gap() {
    let mut heads = Heads::default();
    let mut other = queued(58, 11, 58);
    other.places[0].0 = 7;
    heads.lanes.entry(SEQUENCE).or_default().cut = Some(10);
    heads.lanes.entry(7).or_default().cut = Some(8);
    heads.refill_page((SEQUENCE, 10), &[queued(57, 10, 57), other], (Some(12), 20));
    assert_eq!(heads.lanes[&7].cut, Some(8));
    assert!(heads.lanes[&7].waiting.is_empty());
    assert_eq!(heads.kept(), 1);
}

#[test]
fn a_page_with_a_shared_message_keeps_other_lanes_independent() {
    let mut heads = Heads::default();
    heads.lanes.entry(SEQUENCE).or_default().cut = Some(10);
    heads.lanes.entry(7).or_default().cut = Some(11);
    let mut other = queued(58, 11, 58);
    other.places[0].0 = 7;
    let mut shared = queued(59, 12, 59);
    shared.places.push((7, 59));
    heads.refill_page(
        (SEQUENCE, 10),
        &[queued(57, 10, 57), other, shared],
        (Some(13), 20),
    );
    assert_eq!(heads.lanes[&7].cut, Some(11));
    assert_eq!(heads.lanes[&SEQUENCE].waiting.len(), 2);
    assert!(heads.lanes[&7].waiting.is_empty());
}
