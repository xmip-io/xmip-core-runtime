//! The send step's queues' due times, kept under its lock: when each
//! queue's earliest retry is due and how many wait, as `xmip-core-schedule`
//! decides them ([`Due`], counted by the newest read; ADR-0058, amendment
//! 2026-11-13), read from Xmip Storage and woken for here. A hand-on that
//! set a Message waiting is read again once Xmip Storage took it
//! (`super::reading::waiting`), which begins after that hand-on and so
//! counts it, once. A read that starts from what a wake brought began when
//! that wait was asked: what is due was read for it then or after, and maybe
//! before a hand-on noted since (corrected 2026-11-14: such a page, read
//! before a hand-on and scanned after its note, counted none waiting).

use schedule::due::{Due, earliest};

use crate::queue_watch::Woken;

impl super::State {
    /// When the dispatching wakes with nothing handed or asked: the
    /// earliest retry due in any queue, or `until`, the next scan — each a
    /// reading of the step's Clock.
    pub(super) fn wakes_at(&self, until: i128) -> i128 {
        earliest(self.due.values(), until)
    }
}

impl super::SendStep {
    /// A read of `queue` begins, from what `woken` brought of it where a
    /// wake brought what is due: when it began. One Xmip Storage answers
    /// now finds what a hand-on noted before now. One from a wake's page
    /// began as that wait was asked, and keeps every due time noted, which
    /// the page may not hold: it neither counts over a newer note nor
    /// forgets one.
    pub(super) fn reading(&self, queue: u128, woken: Option<&Woken>) -> i128 {
        if let Some(woken) = woken.filter(|woken| woken.due.is_some()) {
            return woken.asked;
        }
        let began = self.clock.monotonic_nanos();
        if let Some(due) = self.lock().due.get_mut(&queue) {
            due.reading();
        }
        began
    }

    /// A hand-on that set a Message of `queue`, the queue of the Send Port
    /// `port`, waiting for a retry due at `at`, once Xmip Storage took it:
    /// woken for at that time, kept across a read under way, and how many
    /// wait read now, after it (`super::reading::waiting`); where Xmip
    /// Storage does not answer, one more than were counted.
    pub(super) fn noted(&self, (port, queue): (&str, u128), at: i128) {
        self.lock()
            .due
            .entry(queue)
            .or_insert_with(|| Due::of(port))
            .wakes(at);
        let began = self.clock.monotonic_nanos();
        let read = super::reading::waiting(self, queue);
        let mut state = self.lock();
        let due = state.due.entry(queue).or_insert_with(|| Due::of(port));
        match read {
            Ok(waiting) => due.count(began, waiting),
            Err(_) => due.unanswered(),
        }
        drop(state);
        self.wake.notify_all();
    }

    /// The retry at a place of `queue`, the queue of the Send Port `port`,
    /// found not yet due under a scan's claim: woken for at `at`.
    pub(super) fn not_due(&self, (port, queue): (&str, u128), at: i128) {
        self.lock()
            .due
            .entry(queue)
            .or_insert_with(|| Due::of(port))
            .wakes(at);
        self.wake.notify_all();
    }

    /// What a scan of `queue`, begun at `began`, found waiting, `waits`,
    /// reading `whole` the queue or part of it (`Due::found`).
    pub(super) fn waited(&self, queue: u128, (waits, began): (Due, i128), whole: bool) {
        self.lock()
            .due
            .entry(queue)
            .or_insert_with(|| Due::of(&waits.port))
            .found(&waits, began, whole);
        self.wake.notify_all();
    }
}

#[cfg(any(test, feature = "test-support"))]
use xcore::clock::{between, nanos};

#[cfg(any(test, feature = "test-support"))]
impl super::SendStep {
    /// How late this send step, nothing dispatching it, wakes for a queue's
    /// retry due `after` from now: what the module's timing program holds
    /// to the millisecond rule (`tests/measured`). A test's, never a node's.
    ///
    /// # Panics
    ///
    /// Where the wake asks for another queue than the one due.
    #[must_use]
    pub fn woken_late(&self, after: std::time::Duration) -> std::time::Duration {
        const QUEUE: u128 = 1;
        let now = || self.clock.monotonic_nanos();
        let due = now().saturating_add(nanos(after));
        self.lock()
            .due
            .entry(QUEUE)
            .or_insert_with(|| Due::of("Out"))
            .at = Some(due);
        let scan = now().saturating_add(nanos(std::time::Duration::from_secs(10)));
        let (_, _, (asked, _), _) = self.next(scan);
        let late = between(due, now());
        assert_eq!(asked, vec![QUEUE], "woken for the retry");
        late
    }

    /// How many scans of every queue it made: what a test waits for before
    /// another node publishes, so only a wake can send what it publishes.
    #[must_use]
    pub fn scans(&self) -> u64 {
        self.lock().scans
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use persist::fixture::crowd::{QUEUE, crowded};
    use persist::storage::{DueQueue, XmipStorage};
    use schedule::due::Due;
    use xcore::clock::nanos;
    use xcore::{Clock, SystemClock};

    use crate::queue_watch::Woken;
    use crate::send_step::SendStep;
    use crate::send_step::fixture::step;
    use crate::tuning::Tuning;

    /// A send step over a Storage node holding three Messages due in
    /// [`QUEUE`], `waiting` waiting an hour for a retry and one failed.
    fn over(waiting: u128) -> SendStep {
        let cluster = configure::fixture::test_cluster();
        let node = cluster.node_scope(0);
        let storage: Arc<dyn XmipStorage> = Arc::new(crowded(&node, waiting, 1));
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        SendStep::new(
            (&cluster.scope(), &node),
            storage,
            &Tuning::default(),
            (None, clock),
        )
    }

    /// `span` from now on `step`'s clock.
    fn from_now(step: &SendStep, span: Duration) -> i128 {
        step.clock.monotonic_nanos() + nanos(span)
    }

    /// A hand-on that set a Message of [`QUEUE`] waiting an hour, noted.
    fn noted(step: &SendStep) {
        step.noted(("Out", QUEUE), from_now(step, Duration::from_hours(1)));
    }

    /// What a read of the whole queue finds: `waiting` waiting.
    fn found(waiting: u64) -> Due {
        let mut found = Due::of("Out");
        found.waiting = waiting;
        found
    }

    fn waiting(step: &SendStep) -> u64 {
        step.lock().due[&QUEUE].waiting
    }

    /// A read of the whole queue that passed a Message's place before its
    /// hand-on landed, answering after the hand-on noted its due time: the
    /// node still wakes for that due time, exactly, not at the next scan,
    /// and the queue is read again then.
    #[test]
    fn a_hand_on_during_a_read_is_woken_for_at_its_due_time() {
        let step = step();
        let began = step.reading(QUEUE, None);
        let due = from_now(&step, Duration::from_millis(20));
        step.noted(("Out", QUEUE), due);
        step.waited(QUEUE, (Due::of("Out"), began), true);
        let scan = from_now(&step, Duration::from_secs(10));

        assert_eq!(step.lock().wakes_at(scan), due, "woken at its due time");
        let (closed, _, (asked, _), _) = step.next(scan);
        let woke = step.clock.monotonic_nanos();

        assert!(!closed);
        assert_eq!(asked, vec![QUEUE], "the queue is read again");
        assert!(woke >= due, "not before it is due");
        assert!(woke < scan, "nor at the next scan");
    }

    /// How many wait is every retry Xmip Storage holds less those due, the
    /// failed apart, read past the Messages due since they were held.
    #[test]
    fn how_many_wait_is_every_retry_held_but_those_due_and_the_failed() {
        let step = over(4);
        let read = crate::send_step::reading::waiting(&step, QUEUE);
        assert_eq!(read.expect("answered"), 4);
    }

    /// Two found waiting by a read before a third hand-on landed, and that
    /// hand-on noted: three wait, as Xmip Storage holds them after it.
    #[test]
    fn a_hand_on_after_a_read_that_found_two_waiting_counts_three() {
        let step = over(3);
        let began = step.reading(QUEUE, None);
        step.waited(QUEUE, (found(2), began), true);
        assert_eq!(waiting(&step), 2, "as the read found");
        noted(&step);
        assert_eq!(waiting(&step), 3, "the one it set waiting counted once");
    }

    /// A read begun before a hand-on's count, however late it ends, says
    /// nothing of how many wait; one begun after it does.
    #[test]
    fn a_read_begun_before_the_count_says_nothing_of_how_many_wait() {
        let step = over(2);
        let stale = step.reading(QUEUE, None);
        noted(&step);
        step.waited(QUEUE, (found(1), stale), true);
        assert_eq!(waiting(&step), 2, "the newer count kept");
        let fresh = step.reading(QUEUE, None);
        step.waited(QUEUE, (found(5), fresh), true);
        assert_eq!(waiting(&step), 5, "a newer read's count");
    }

    /// What a hand-on noted before a read began, the read finds: a read of
    /// the whole queue that found nothing waiting forgets it.
    #[test]
    fn a_read_begun_after_a_hand_on_answers_for_it() {
        let step = step();
        noted(&step);
        let began = step.reading(QUEUE, None);
        step.waited(QUEUE, (Due::of("Out"), began), true);

        assert_eq!(step.lock().due[&QUEUE].at, None);
        assert_eq!(waiting(&step), 0);
    }

    /// A wake's page read before a hand-on landed, scanned after the
    /// hand-on was noted: the scan began as its wait was asked, so the one
    /// waiting the hand-on counted stands and its due time is kept. Until
    /// 2026-11-14 the scan began as it started, after the note, and its
    /// page counted none waiting until the next scan.
    #[test]
    fn a_wake_s_page_read_before_a_hand_on_counts_nothing_over_it() {
        let step = over(1);
        let woken = Woken {
            due: Some(DueQueue {
                held: Vec::new(),
                retrying: 0,
                next_due_unix_nanos: None,
                read_unix_nanos: 0,
            }),
            at: step.clock.monotonic_nanos(),
            asked: step.clock.monotonic_nanos(),
            moved: None,
        };
        noted(&step);
        assert_eq!(waiting(&step), 1, "the hand-on counted");

        let began = step.reading(QUEUE, Some(&woken));
        step.waited(QUEUE, (found(0), began), true);

        assert_eq!(waiting(&step), 1, "the older page counts nothing over it");
        assert!(step.lock().due[&QUEUE].at.is_some(), "its due time kept");
    }
}
