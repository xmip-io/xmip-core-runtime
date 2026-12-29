//! The heads a hand-on answered, remembered for what goes on behind it.

use super::*;

#[test]
fn the_next_goes_on_the_head_its_predecessors_hand_on_answered() {
    let storage = counted();
    let (first, next, after) = (332_001, 332_002, 332_003);
    for holder in [first, next, after] {
        placed(storage.as_ref(), holder);
    }
    let_go(storage.as_ref(), first);
    let left = storage.read_heads(&[SEQUENCE], 2).expect("read");
    super::super::super::head::remember(&[SEQUENCE], left);
    storage.fail(Operation::ReadHeld, u32::MAX);
    let check =
        |member| super::super::super::head::standing_with_next(storage.as_ref(), SEQUENCE, member);
    let (standing, behind) = check(next).expect("nothing asked");
    assert!(matches!(standing, Stands::Heads(_)));
    assert_eq!(behind, Some(after), "who waits beside it");
    check(after).expect_err("a head not answered is asked");
}
