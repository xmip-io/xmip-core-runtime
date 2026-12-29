//! A sequence met again behind a page, and the head it is cut at.

use super::*;

/// Holders `own + 1` onward placed in [`SEQUENCE`]; the first met and taken
/// up, then a page kept behind the second, which no read met (a send let it
/// go, its reads gone past it); the first ended. The Messages, in their
/// sequence's order.
pub(super) fn a_page_behind_one_passed(
    storage: &dyn XmipStorage,
    heads: &mut Heads,
    own: u128,
) -> Vec<Queued> {
    let count = u128::try_from(KEPT).expect("small") + 2;
    for holder in own + 1..=own + count {
        placed(storage, holder);
    }
    let all: Vec<Queued> = (1..=count)
        .map(|at| queued(own + 100 + at, u64::try_from(at).expect("small"), own + at))
        .collect();
    assert_eq!(heads.met(storage, &all[0]).expect("met").0, Met::Goes);
    for behind in &all[2..] {
        assert_eq!(heads.met(storage, behind).expect("met").0, Met::Waits);
    }
    let_go(storage, all[0].places[0].1);
    heads.ended(&all[0], TakenUp::Gone);
    all
}

#[test]
fn the_one_heading_a_full_sequence_met_again_goes_and_is_never_cut() {
    let storage = counted();
    let mut heads = Heads::default();
    let all = a_page_behind_one_passed(storage.as_ref(), &mut heads, 2000);
    let (goes, _) = heads.handed(storage.as_ref()).expect("handed");
    assert!(goes.is_empty(), "the one heading is kept nowhere: {goes:?}");
    assert_eq!(
        heads.met(storage.as_ref(), &all[1]).expect("met").0,
        Met::Goes,
        "heading its sequence as read, past a full page"
    );
    let_go(storage.as_ref(), all[1].places[0].1);
    heads.ended(&all[1], TakenUp::Gone);
    let (goes, _) = heads.handed(storage.as_ref()).expect("handed");
    assert_eq!(goes, std::slice::from_ref(&all[2]), "those behind it go on");
}

#[test]
fn a_sequence_cut_before_the_one_heading_it_is_read_on_though_a_page_waits() {
    let storage = counted();
    let mut heads = Heads::default();
    let all = a_page_behind_one_passed(storage.as_ref(), &mut heads, 3000);
    // Met again before its head is read: past a full page, cut.
    assert_eq!(
        heads.met(storage.as_ref(), &all[1]).expect("met").0,
        Met::Unkept
    );
    assert_eq!(heads.refill(), None, "its head not read yet");
    let (goes, _) = heads.handed(storage.as_ref()).expect("handed");
    assert!(goes.is_empty(), "the one heading is kept nowhere: {goes:?}");
    let cut = all[1].place();
    assert_eq!(
        heads.refill(),
        Some((SEQUENCE, cut)),
        "read on from the cut: what is kept waits on what lies past it"
    );
    heads.refilled(SEQUENCE, &all[1..], (None, u64::MAX));
    let (goes, _) = heads.handed(storage.as_ref()).expect("handed");
    assert_eq!(goes, std::slice::from_ref(&all[1]), "the one heading goes");
}
