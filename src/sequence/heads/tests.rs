use std::sync::Arc;
use std::time::Duration;

use persist::fixture::Memory;
use persist::storage::{
    AuditEntry, AuditFacts, Embedded, HandOn, Hold, Publication, Watched, XmipJourneyEntryFacts,
    XmipJourneyEntryRecord, XmipJourneyFacts, XmipJourneyRecord, XmipMessageFacts,
    XmipMessageRecord,
};
use secret::KekName;
use xcore::{AuditId, XmipMessageId};

use super::*;
use crate::fixture::{Failing, Operation};

/// The sequence the tests' Messages wait in.
const SEQUENCE: u128 = 0x5e9;

/// Xmip Storage in memory, every request counted.
fn counted() -> Arc<Failing> {
    let keys = secret::Held::new(secret::fixture::Memory::default());
    let kek = KekName::new("storage").expect("a name");
    let node = Embedded::open(
        Memory::default(),
        Memory::default(),
        Memory::default(),
        &keys,
        &kek,
    );
    let beneath: Arc<dyn XmipStorage> = Arc::new(node.expect("opened"));
    Failing::over(beneath)
}

/// The Stream of origin `holder` holding the next place in [`SEQUENCE`].
fn placed(storage: &dyn XmipStorage, holder: u128) {
    let journey = XmipJourneyId::new(holder);
    storage
        .publish(Publication {
            message: XmipMessageRecord {
                message: XmipMessageId::new(holder),
                body: Vec::new(),
                facts: XmipMessageFacts::default(),
            },
            journeys: vec![XmipJourneyRecord {
                journey,
                body: Vec::new(),
                facts: XmipJourneyFacts::default(),
            }],
            held: vec![Hold {
                queue: SEQUENCE,
                journey,
                body: Vec::new(),
            }],
            dead: None,
            audit: AuditEntry {
                id: AuditId::new(holder),
                body: Vec::new(),
                audited: None,
                facts: AuditFacts::default(),
            },
            claims: Vec::new(),
            lease_nanos: 0,
            hop: None,
        })
        .expect("published");
}

/// The place `holder` holds in [`SEQUENCE`] let go of: its head moves on.
fn let_go(storage: &dyn XmipStorage, holder: u128) {
    let journey = XmipJourneyId::new(holder);
    let node = configure::fixture::test_cluster().node_scope(0);
    let claim = storage
        .claim(journey, &node, holder, Duration::from_secs(30))
        .expect("asked")
        .expect("claimed");
    let hand_on = HandOn {
        claim,
        result: XmipJourneyEntryRecord {
            journey,
            number: 1,
            body: Vec::new(),
            facts: XmipJourneyEntryFacts::default(),
        },
        messages: Vec::new(),
        next: Vec::new(),
        leaves: vec![SEQUENCE],
        queued: Vec::new(),
        requeued: Vec::new(),
        failed: None,
        cleared: Vec::new(),
        waits: None,
        kept_for_nanos: None,
        audit: None,
        hop: None,
    };
    assert!(storage.hand_on(hand_on).expect("handed on").0);
}

/// The Message of the Journey `journey`, at `place` in its queue, of the
/// Stream of origin `holder`.
fn queued(journey: u128, place: u64, holder: u128) -> Queued {
    Queued {
        journey: XmipJourneyId::new(journey),
        at: (0, place),
        since: 0,
        places: vec![(SEQUENCE, holder)],
    }
}

/// The Journeys of `taken`.
fn journeys(taken: &[Queued]) -> Vec<u128> {
    taken.iter().map(|one| one.journey.value()).collect()
}

#[test]
fn a_local_successor_defers_the_head_read_until_it_ends() {
    // A heading proof outlives a test database. Use distinct Stream origins.
    const FIRST: u128 = 100_001;
    let storage = counted();
    for holder in FIRST..=FIRST + 2 {
        placed(storage.as_ref(), holder);
    }
    let mut heads = Heads::default();
    let first = queued(101, 0, FIRST);
    let db = storage.as_ref();
    heads.met(db, &first).expect("first");
    heads.met(db, &queued(102, 1, FIRST + 1)).expect("second");
    heads.met(db, &queued(103, 2, FIRST + 2)).expect("third");
    let next = heads.next_of(SEQUENCE).expect("next");
    let_go(db, FIRST);
    heads.ended(&first, TakenUp::Gone);
    let reads = storage.asked_times(Operation::ReadHeld);
    let (goes, waits) = heads.handed_for_send(db).expect("local");
    assert!(goes.is_empty() && waits.is_empty());
    assert_eq!(storage.asked_times(Operation::ReadHeld), reads);

    // Giving the claim back rechecks the same Message. A successful send
    // then releases the next one without waiting for a scan.
    heads.ended(&next, TakenUp::Back);
    let (goes, _) = heads.handed_for_send(db).expect("retry");
    assert_eq!(journeys(&goes), [102]);
    let_go(db, FIRST + 1);
    heads.ended(&goes[0], TakenUp::Gone);
    let (goes, _) = heads.handed_for_send(db).expect("handed");
    assert_eq!(journeys(&goes), [103]);
}

#[test]
fn a_backlog_behind_one_head_is_kept_its_head_read_once_and_each_next_handed_over() {
    let storage = counted();
    for holder in 1..=5 {
        placed(storage.as_ref(), holder);
    }
    let mut heads = Heads::default();
    let met = heads
        .met(storage.as_ref(), &queued(101, 0, 1))
        .expect("met");
    assert_eq!(met, (Met::Goes, Vec::new()), "the first met, as before");
    let reads = storage.asked_times(Operation::ReadHeld);
    let (second, ahead) = heads
        .met(storage.as_ref(), &queued(102, 1, 2))
        .expect("met");
    assert_eq!(second, Met::Waits);
    assert!(
        matches!(
            ahead[..],
            [Position {
                watched: Watched::Head(SEQUENCE),
                ..
            }]
        ),
        "its head waited on: {ahead:?}"
    );
    for (journey, holder) in (103..=105).zip(3..=5) {
        let place = u64::try_from(journey - 101).expect("small");
        let met = heads.met(storage.as_ref(), &queued(journey, place, holder));
        assert_eq!(met.expect("met"), (Met::Waits, Vec::new()), "kept, unread");
    }
    assert_eq!(
        storage.asked_times(Operation::ReadHeld) - reads,
        1,
        "one head read"
    );
    assert_eq!(heads.kept(), 4);

    // Its head moves on: one read, the next handed over, no read of a queue.
    let_go(storage.as_ref(), 1);
    heads.ended(&queued(101, 0, 1), TakenUp::Gone);
    let (goes, _) = heads.handed(storage.as_ref()).expect("handed");
    assert_eq!(journeys(&goes), [102], "the next of it");
    assert_eq!(storage.asked_times(Operation::ReadHeld) - reads, 2);
    assert_eq!(
        storage.asked_times(Operation::ReadDue),
        0,
        "no read of a queue"
    );

    // Found behind after all, it is kept again, and handed over once it heads.
    heads.ended(&goes[0], TakenUp::Back);
    let (goes, _) = heads.handed(storage.as_ref()).expect("handed");
    assert_eq!(journeys(&goes), [102], "it heads: handed over again");
    let_go(storage.as_ref(), 2);
    heads.ended(&goes[0], TakenUp::Gone);
    let (goes, _) = heads.handed(storage.as_ref()).expect("handed");
    assert_eq!(journeys(&goes), [103]);
    assert_eq!(
        heads
            .met(storage.as_ref(), &queued(104, 3, 4))
            .expect("met")
            .0,
        Met::Known,
        "a Message kept is passed when read again"
    );
}

#[test]
fn past_a_page_a_sequence_is_cut_and_read_on_from_where_it_was_cut() {
    let storage = counted();
    let count = u128::try_from(KEPT).expect("small") + 3;
    // Holders of its own: what this process saw head a sequence is known
    // process-wide (`super::super::head`), and the tests run side by side.
    let own = 1000;
    for holder in own + 1..=own + count {
        placed(storage.as_ref(), holder);
    }
    let mut heads = Heads::default();
    let all: Vec<Queued> = (1..=count)
        .map(|at| {
            let place = u64::try_from(at).expect("small");
            queued(own + 100 + at, place, own + at)
        })
        .collect();
    let met: Vec<Met> = all
        .iter()
        .map(|one| heads.met(storage.as_ref(), one).expect("met").0)
        .collect();
    assert_eq!(met[0], Met::Goes);
    assert!(
        met[1..=KEPT].iter().all(|met| *met == Met::Waits),
        "a page kept"
    );
    assert_eq!(met[KEPT + 1..], [Met::Unkept, Met::Unkept], "the rest cut");
    assert_eq!(
        heads.refill(),
        None,
        "read on only once those kept are gone"
    );

    // Each kept handed over in turn as its head moves on.
    let mut ahead = all[0].clone();
    for next in &all[1..=KEPT] {
        let_go(storage.as_ref(), ahead.places[0].1);
        heads.ended(&ahead, TakenUp::Gone);
        let (goes, _) = heads.handed(storage.as_ref()).expect("handed");
        assert_eq!(goes, std::slice::from_ref(next));
        ahead = next.clone();
    }
    let cut = all[KEPT + 1].place();
    assert_eq!(
        heads.refill(),
        Some((SEQUENCE, cut)),
        "read on from where it was cut"
    );
    heads.refilled(SEQUENCE, &all, (None, u64::MAX));
    assert_eq!(heads.refill(), None, "read on to its end");
    let_go(storage.as_ref(), ahead.places[0].1);
    heads.ended(&ahead, TakenUp::Gone);
    let (goes, _) = heads.handed(storage.as_ref()).expect("handed");
    assert_eq!(
        goes,
        std::slice::from_ref(&all[KEPT + 1]),
        "the first past the cut heads now"
    );
}

/// A Message whose queue names no place of it, its place taken late and
/// found behind under its claim: kept by that place, passed by every read,
/// and handed over as the head moves; and the head named to wait on again
/// where the watch let go of it.
#[test]
fn one_found_behind_a_place_its_queue_does_not_name_is_kept_and_handed_over() {
    let storage = counted();
    let db = storage.as_ref();
    let (first, next) = (300_001, 300_002);
    placed(db, first);
    placed(db, next);
    let mut heads = Heads::default();
    let unnamed = Queued {
        places: Vec::new(),
        ..queued(402, 1, next)
    };
    assert_eq!(heads.met(db, &unnamed).expect("met").0, Met::Goes);
    heads.behind(None, &queued(402, 1, next));
    assert_eq!(heads.met(db, &unnamed).expect("met").0, Met::Known);
    let (goes, waits) = heads.handed(db).expect("handed");
    assert!(goes.is_empty(), "behind: {goes:?}");
    assert_eq!(heads.waits_at(SEQUENCE), waits.first().copied());
    let read = waits[0].at;
    assert!(
        heads.moved_to(SEQUENCE, read),
        "kept, its move read already"
    );
    assert!(heads.waits_at(SEQUENCE).is_some(), "still to wait on");
    let_go(db, first);
    assert!(heads.moved_to(SEQUENCE, read + 1));
    assert_eq!(heads.waits_at(SEQUENCE), None, "to be read again");
    let (goes, _) = heads.handed(db).expect("handed");
    assert_eq!(journeys(&goes), [402]);

    // Taken up from here and behind again: kept once, by its places.
    heads.behind(goes.first(), &queued(402, 1, next));
    assert_eq!(heads.kept(), 1);
    let (goes, _) = heads.handed(db).expect("handed");
    assert_eq!(journeys(&goes), [402], "it heads");
}

/// A full page kept behind a head that stands elsewhere: its queue is read
/// on from the cut once for that head, not at every hand-over.
#[test]
fn a_full_sequence_is_read_on_once_for_each_head() {
    let storage = counted();
    let mut heads = Heads::default();
    let all = a_page_behind_one_passed(storage.as_ref(), &mut heads, 400_000);
    let past = queued(500_000, u64::MAX - 1, 500_000);
    assert_eq!(
        heads.met(storage.as_ref(), &past).expect("met").0,
        Met::Unkept
    );
    heads.handed(storage.as_ref()).expect("handed");
    assert!(heads.refill().is_some(), "the one heading may lie past it");
    heads.refilled(SEQUENCE, std::slice::from_ref(&past), (None, u64::MAX));
    assert_eq!(heads.refill(), None, "read on for this head");
    let_go(storage.as_ref(), all[1].places[0].1);
    heads.moved(SEQUENCE);
    let (goes, _) = heads.handed(storage.as_ref()).expect("handed");
    assert_eq!(goes, std::slice::from_ref(&all[2]), "those behind it go on");
}

#[test]
fn a_message_holding_no_place_goes_and_is_not_kept() {
    let storage = counted();
    let mut heads = Heads::default();
    let free = Queued {
        journey: XmipJourneyId::new(1),
        at: (0, 0),
        since: 0,
        places: Vec::new(),
    };
    assert_eq!(
        heads.met(storage.as_ref(), &free).expect("met").0,
        Met::Goes
    );
    assert_eq!(
        heads.met(storage.as_ref(), &free).expect("met").0,
        Met::Goes
    );
    assert_eq!(heads.kept(), 0);
    assert_eq!(storage.asked_times(Operation::ReadHeld), 0);
}

#[test]
fn the_successor_hint_never_proves_the_next_send() {
    let storage = counted();
    let (first, next) = (200_011, 200_012);
    placed(storage.as_ref(), first);
    placed(storage.as_ref(), next);
    let check = |member| {
        super::super::head::standing_with_next(storage.as_ref(), SEQUENCE, member).expect("read")
    };
    let (standing, hint) = check(first);
    assert!(matches!(standing, Stands::Heads(_)));
    assert_eq!(hint, Some(next));
    assert_eq!(check(first).1, None, "cached proof gives no hint");
    assert!(matches!(check(next).0, Stands::Behind(_)));
    let_go(storage.as_ref(), first);
    assert!(matches!(check(next).0, Stands::Heads(_)));
}

mod answered;
mod passed;

use passed::a_page_behind_one_passed;
mod refill;
