//! A backlog behind its Receive Location's sequences, drained through a
//! Work Process (open problem 93; ADR-0066, amendment 2026-11-22): a pass of
//! its queue takes a turn of the Message heading each sequence only, each
//! sequence's head read once, and passes every Message behind one — not
//! claimed, its Journey not read, no turn — so a backlog of a thousand over
//! four sequences drains claiming each Message once, each in its sequence's
//! order. Until 2026-11-22 every pass claimed every entry, read it, asked
//! the Ledger whether its Stream headed and gave it back, and completed one
//! Message a sequence: on the Hyper-V environment 10,777 sales orders went
//! through at two to four a minute.

use std::io::Read;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use journey::XmipJourneyState;
use message::XmipMessage;
use persist::storage::XmipStorage;
use process::program::Call;
use xcore::lock::Locked;
use xcore::{IdGenerator, XmipJourneyId, XmipMessageId};
use xmip_core_runtime::fixture::{Failing, Operation};
use xmip_core_runtime::ledger::CHUNK;
use xmip_core_runtime::split::Split;
use xmip_core_runtime::work_step::{NoUnits, Thrown, WorkUnits};

use super::receive_cycle::on_working_node;
use super::sending::{PATIENCE, journey, memory, until};
use super::work_bounded::PAGE;
use super::work_design::{CALLS, carried_through, compiled, opened, routes_to, running_as};
use super::work_turning::{counted_node, turning};

/// The sequences: one a client, each client's Streams one at a time.
const CLIENTS: usize = 4;

/// The Messages of each client.
const EACH: usize = 250;

/// Units that record the text of each Message they are called with, in the
/// order called, and answer it assigned to a new one.
#[derive(Default)]
struct Recording(Mutex<Vec<String>>);

impl WorkUnits for Recording {
    #[expect(
        clippy::unwrap_in_result,
        reason = "a test's units: a Message they cannot read fails the test where it happens"
    )]
    fn call(
        &self,
        _: &Call,
        message: &XmipMessage,
        ids: &dyn IdGenerator,
    ) -> Result<Vec<XmipMessage>, Thrown> {
        let mut text = String::new();
        let section = &message.sections()[0];
        let mut reader = section.stream().reader().expect("its Stream");
        reader.read_to_string(&mut text).expect("text");
        self.0.locked().push(text);
        let id = XmipMessageId::new(ids.next_u128());
        Ok(vec![message.assigned(id, message.shared_context())])
    }

    fn splitter(&self, call: &Call) -> Result<Box<dyn Split>, Thrown> {
        NoUnits.splitter(call)
    }
}

#[test]
fn a_backlog_over_a_few_sequences_drains_claiming_each_message_once_in_its_order() {
    let beneath = memory();
    let failing = Failing::over(Arc::clone(&beneath));
    let storage: Arc<dyn XmipStorage> = Arc::<Failing>::clone(&failing);
    let recording = Arc::new(Recording::default());
    let units: Arc<dyn WorkUnits> = Arc::<Recording>::clone(&recording);
    let calls = running_as("Calls", Box::new(compiled(CALLS)), units);
    let routes = routes_to(&["Calls"]);
    let runs = (counted_node(), vec![calls]);
    on_working_node(&storage, (CHUNK, &routes), runs, |works, pickup, gate| {
        // Each client's Streams one at a time through its Receive Location.
        let gate = opened(gate);
        let mut ids = Vec::with_capacity(CLIENTS * EACH);
        for number in 0..EACH {
            for client in 0..CLIENTS {
                let who = format!("C{client}");
                let text = format!("{who} {number}");
                ids.push(carried_through(
                    (works, pickup),
                    &gate,
                    "Calls",
                    (&who, &text),
                ));
            }
        }
        let asked = |operation| failing.asked_times(operation);
        let before = (asked(Operation::Claim), asked(Operation::ReadJourney));
        let heads_before = asked(Operation::ReadHeld) + asked(Operation::ReadHeads);
        let claimed_before = asked(Operation::ReadClaimed);
        let pages_before = asked(Operation::ReadDue);
        let completed = |id: &XmipJourneyId| {
            journey(beneath.as_ref(), *id).state() == XmipJourneyState::Completed
        };
        failing.fail(Operation::ReadPlace, u32::MAX);
        turning(works, pickup, || {
            let deadline = Instant::now() + PATIENCE;
            let mut done = 0;
            while done < ids.len() {
                if completed(&ids[done]) {
                    done += 1;
                    continue;
                }
                if Instant::now() >= deadline {
                    let turned = ids.iter().filter(|id| completed(id)).count();
                    panic!(
                        "never every Message turned: {turned} of {}, the first waiting {done}",
                        ids.len()
                    );
                }
                std::thread::yield_now();
            }
        });
        assert_eq!(asked(Operation::ReadPlace), 0, "no pre-claim place fetch");
        let count = ids.len() as u64;
        let claims = asked(Operation::Claim) - before.0;
        let read = asked(Operation::ReadJourney) - before.1;
        let claimed = asked(Operation::ReadClaimed) - claimed_before;
        // Failing also counts a claimed read as each logical read it replaces.
        // Its queue place is part of that request, never a separate round trip.
        let heads =
            asked(Operation::ReadHeld) + asked(Operation::ReadHeads) - heads_before - claimed;
        let pages = asked(Operation::ReadDue) - pages_before;
        eprintln!(
            "{count} Messages over {CLIENTS} sequences: {claims} claims, {read} Journeys read, \
             {heads} head requests, {pages} pages of the queue read"
        );
        // Each Message claimed and read once, as it heads its sequence; the
        // first of a sequence met before its head was read is taken up as
        // before, and may be given back once.
        let sequences = CLIENTS as u64;
        let most = count + 2 * sequences;
        assert!(claims <= most, "{claims} claims for {count} Messages");
        assert!(read <= most, "{read} Journeys read for {count} Messages");
        assert!(
            claimed >= count && claimed <= most,
            "{claimed} combined reads"
        );
        // A hand-over reads its head; the cached proof avoids another under
        // the claim. Allow initial contention, never a read per waiting Message.
        assert!(
            heads <= 2 * most,
            "{heads} head requests for {count} Messages"
        );
        // The queue read once, and each sequence read on from where it was
        // cut: a few times its length over a page, never a pass a Message.
        let page = PAGE as u64;
        let pages_most = (sequences + 1) * count.div_ceil(page) + 2 * sequences;
        assert!(
            pages <= pages_most,
            "{pages} pages read for {count} Messages"
        );
    });
    let recorded = recording.0.locked().clone();
    assert_eq!(recorded.len(), CLIENTS * EACH, "each Message turned once");
    for client in 0..CLIENTS {
        let who = format!("C{client}");
        let numbers: Vec<usize> = recorded
            .iter()
            .filter_map(|text| text.strip_prefix(&format!("{who} ")))
            .map(|number| number.parse().expect("a number"))
            .collect();
        let ordered: Vec<usize> = (0..EACH).collect();
        assert_eq!(
            numbers, ordered,
            "{who}'s Messages in their sequence's order"
        );
    }
}

/// The first of a client's Messages failed in its turn and holds their
/// sequence: the Work Process says how many wait behind it, and what its
/// queue holds, where an operator looks.
#[test]
fn a_work_process_says_how_many_wait_behind_the_head_of_their_sequence() {
    let storage = memory();
    let failing = running_as("Calls", Box::new(compiled(CALLS)), Arc::new(NoUnits));
    let routes = routes_to(&["Calls"]);
    let runs = (counted_node(), vec![failing]);
    on_working_node(&storage, (CHUNK, &routes), runs, |works, pickup, gate| {
        let gate = opened(gate);
        for number in 0..4 {
            let text = format!("work {number}");
            carried_through((works, pickup), &gate, "Calls", ("work", &text));
        }
        turning(works, pickup, || {
            let told = || {
                drop(works.work.published());
                works.work.figures().swap_remove(0)
            };
            until(
                || (told().failed, told().behind) == (1, 3),
                "three behind the one that failed",
            );
            let said = told();
            assert_eq!((said.queued, said.more), (Some(4), false), "{said}");
            assert!(said.oldest_failure.is_some(), "{said}");
        });
    });
}
