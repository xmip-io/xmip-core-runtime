//! One call on a surface's asking line, bounded by the surface's patience:
//! the held connection first, a fresh one where it was lost meanwhile, and
//! a node that took longer said so in one sentence
//! (`deadline::not_answered`). A call that only reads is asked again on the
//! fresh connection; one that changes what the node holds is written once,
//! and once any of it was written, a connection lost before the answer says
//! nothing of whether the node took it ([`Unanswered::Uncertain`]). The line
//! is held on what the surface shares
//! (`Shared::line`), so a call made without the surface — a caller let go,
//! told to the node (`remote::relayed`) — is bounded alike. How long a call
//! waited is counted on the surface's Clock (`Shared::ran_out`; ADR-0068,
//! amendment 2026-11-16).
use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use xcore::lock::Locked;

use crate::plane::call::{self, REFUSED_CALL};
use crate::plane::deadline;
use crate::plane::line::Line;
use crate::plane::shared::Shared;

/// Why a call brought no answer, in words, and what that says of the node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Unanswered {
    /// The node refused the call; it is there, and did nothing.
    Refused(String),
    /// The node is lost, and what was asked was not done: nothing of the
    /// call was written, or it only read.
    Lost(String),
    /// The node is lost after a call that changes what it holds was
    /// written: it may have done it.
    Uncertain(String),
}

impl Unanswered {
    /// The same, its words made `said` of them.
    pub(crate) fn worded(self, said: impl FnOnce(String) -> String) -> Self {
        match self {
            Self::Refused(why) => Self::Refused(said(why)),
            Self::Lost(why) => Self::Lost(said(why)),
            Self::Uncertain(why) => Self::Uncertain(said(why)),
        }
    }
}

impl fmt::Display for Unanswered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (Self::Refused(why) | Self::Lost(why) | Self::Uncertain(why)) = self;
        f.write_str(why)
    }
}

impl std::error::Error for Unanswered {}

impl Shared {
    /// The call itself, for the caller the node's handle `caller` names
    /// where this side relays for one, waiting at most the surface's
    /// patience: its answer, or why there is none — a node that took longer
    /// said so in one sentence (`deadline::not_answered`).
    pub(crate) fn called(
        &self,
        method: &str,
        message: &serde_json::Value,
        caller: Option<u64>,
    ) -> Result<serde_json::Value, Unanswered> {
        if let Some(within) = call::held_for(method, message) {
            return self.waiting(method, message, caller, within);
        }
        let began = self.clock.monotonic_nanos();
        let patience = self.patience;
        self.deadline.arm(patience);
        let answered = self.calling(method, message, caller, began);
        let fired = self.deadline.disarm();
        answered.map_err(|unanswered| match unanswered {
            refused @ Unanswered::Refused(_) => refused,
            lost if self.ran_out(began, fired) => lost.worded(|_| deadline::not_answered(patience)),
            lost => lost,
        })
    }

    /// A call the node holds until what it waits for changed, `within` at
    /// most, on a line of its own the surface's end ends with the others.
    fn waiting(
        &self,
        method: &str,
        message: &serde_json::Value,
        caller: Option<u64>,
        within: Duration,
    ) -> Result<serde_json::Value, Unanswered> {
        let patience = self.patience;
        let cancel = Mutex::new(None);
        let (cuts, clock) = (&self.cuts, &self.clock);
        let mut line = Line::open(&self.reach, patience, patience, cuts, &cancel, clock)
            .map_err(Unanswered::Lost)?;
        line.hold(within + patience);
        asked(&mut line, method, message, caller, false)
    }

    fn calling(
        &self,
        method: &str,
        message: &serde_json::Value,
        caller: Option<u64>,
        began: i128,
    ) -> Result<serde_json::Value, Unanswered> {
        let patience = self.patience;
        let mut asking = self.line.locked();
        if let Some(line) = asking.as_mut() {
            match asked(line, method, message, caller, true) {
                Err(Unanswered::Lost(why)) => {
                    *asking = None;
                    // Silent for as long as a call waits: not tried again.
                    if self.ran_out(began, self.deadline.passed()) {
                        return Err(Unanswered::Lost(why));
                    }
                    // Lost since it last answered: a fresh connection is
                    // tried.
                }
                Err(uncertain @ Unanswered::Uncertain(_)) => {
                    *asking = None;
                    return Err(uncertain);
                }
                answered => return answered,
            }
        }
        let opened = Line::open(
            &self.reach,
            patience,
            patience,
            &self.cuts,
            &self.asking,
            &self.clock,
        );
        let mut line = opened.map_err(Unanswered::Lost)?;
        let answered = asked(&mut line, method, message, caller, false);
        if matches!(answered, Ok(_) | Err(Unanswered::Refused(_))) {
            *asking = Some(line);
        }
        answered
    }
}

/// `method` called once on `line`. A call that changes what the node holds
/// is written on a line held since an earlier call (`held`) only once the
/// line answered a ping, so one the node closed meanwhile is found out with
/// nothing of the call written.
fn asked(
    line: &mut Line,
    method: &str,
    message: &serde_json::Value,
    caller: Option<u64>,
    held: bool,
) -> Result<serde_json::Value, Unanswered> {
    let reads = call::reads(method);
    if held && !reads {
        line.answers().map_err(Unanswered::Lost)?;
    }
    line.call(method, message, caller).map_err(|why| {
        if why.starts_with(REFUSED_CALL) {
            Unanswered::Refused(why)
        } else if !reads && line.wrote() {
            Unanswered::Uncertain(why)
        } else {
            Unanswered::Lost(why)
        }
    })
}

#[cfg(feature = "node")]
#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::thread::JoinHandle;
    use std::time::Duration;

    use action::JOURNEY;
    use net::http2::{BoxedServer, Now};
    use serde_json::json;
    use xcore::SystemClock;

    use super::super::{Outcome, Remote};
    use crate::plane::call::{self, ACT, SECRET};
    use crate::plane::local::{Acceptor, Admitting, place};

    /// The scope of the node asked.
    fn asked() -> String {
        configure::fixture::test_cluster().node_scope(0)
    }

    /// What a stand-in node does next on a connection.
    #[derive(Clone, Copy)]
    enum Does {
        /// Reads a call and answers it.
        Answers,
        /// Reads a call and closes the connection, never answering.
        Vanishes,
        /// Closes the connection between two calls, once told to.
        Leaves,
    }

    /// A stand-in node, and what tells it to go on.
    struct Node {
        thread: JoinHandle<Vec<String>>,
        goes: Sender<()>,
    }

    impl Node {
        fn goes_on(&self) {
            self.goes.send(()).expect("the node is there");
        }

        /// Every method it read, in order, once every connection was made.
        fn read(self) -> Vec<String> {
            self.goes_on();
            self.thread.join().expect("it ends")
        }
    }

    /// A node at the endpoint `name` that takes one connection after
    /// another, each doing what `connections` says. One it answered on is
    /// held open to the end, as a node holds it: closed at once, it could
    /// be gone while the surface still writes.
    fn node(name: &str, connections: Vec<Vec<Does>>) -> Node {
        let path = place(name).expect("a name");
        let acceptor = Acceptor::bind(&path, Admitting::default()).expect("bound");
        let (goes, told) = channel();
        let thread = std::thread::spawn(move || {
            let (mut read, mut held) = (Vec::new(), Vec::new());
            for script in connections {
                let stream = acceptor.accept().expect("a connection");
                let clock: Arc<dyn xcore::Clock> = Arc::new(SystemClock);
                let now: Now = Box::new(xcore::clock::reading(&clock));
                let mut server = BoxedServer::handshake(Box::new(stream), now).expect("HTTP/2");
                if served(&mut server, &script, &told, &mut read) {
                    held.push(server);
                }
            }
            told.recv().expect("the test tells it");
            read
        });
        Node { thread, goes }
    }

    /// `script` done on one connection: whether it is still open.
    fn served(
        server: &mut BoxedServer<'static>,
        script: &[Does],
        told: &Receiver<()>,
        read: &mut Vec<String>,
    ) -> bool {
        for does in script {
            if matches!(does, Does::Leaves) {
                told.recv().expect("the test tells it");
                return false;
            }
            let (id, request) = server.next_request().expect("a frame").expect("a call");
            read.extend(call::method(&request.path).map(str::to_string));
            if matches!(does, Does::Vanishes) {
                return false;
            }
            server
                .respond(id, &call::answer(&answer()))
                .expect("answered");
        }
        true
    }

    /// One answer that reads as every method's.
    fn answer() -> serde_json::Value {
        json!({
            "revision": 1,
            "publication": "",
            "outcome": "taken",
            "said": "done",
            "results": [{ "outcome": "taken", "said": "done" }],
        })
    }

    fn surface(name: &str) -> Remote {
        let retry = vec![Duration::from_secs(30)];
        Remote::local_retrying(name, Duration::from_secs(5), retry, Arc::new(SystemClock))
            .expect("a surface")
    }

    fn named(case: &str) -> String {
        format!("xmip-asking-{case}-{}", std::process::id())
    }

    fn act(surface: &Remote) -> Outcome {
        let acted = surface.act(0, &asked(), JOURNEY.actions[0].id, &[("j1", "")]);
        acted.expect("the node was asked").remove(0).0
    }

    fn times(read: &[String], method: &str) -> usize {
        read.iter().filter(|one| *one == method).count()
    }

    #[test]
    fn an_act_whose_answer_was_lost_on_a_held_line_is_uncertain_and_written_once() {
        let name = named("act");
        let node = node(
            &name,
            vec![vec![Does::Answers, Does::Vanishes], vec![Does::Answers]],
        );
        let surface = surface(&name);
        surface.publication().expect("the line is held");
        assert_eq!(act(&surface), Outcome::Uncertain);
        // Its second connection is the follow's, which finds the node again.
        let read = node.read();
        assert_eq!(times(&read, ACT), 1, "{read:?}");
    }

    #[test]
    fn a_secret_whose_answer_was_lost_is_uncertain_and_written_once() {
        let name = named("secret");
        let node = node(&name, vec![vec![Does::Vanishes], vec![Does::Answers]]);
        let surface = surface(&name);
        let set = surface.set_secret(0, &asked(), ("party-x", "password", "drawn"));
        assert_eq!(set.expect("the node was asked").0, Outcome::Uncertain);
        let read = node.read();
        assert_eq!(times(&read, SECRET), 1, "{read:?}");
    }

    #[test]
    fn an_act_on_a_line_the_node_closed_before_it_is_taken_on_a_fresh_one() {
        let name = named("closed");
        let node = node(
            &name,
            vec![vec![Does::Answers, Does::Leaves], vec![Does::Answers]],
        );
        let surface = surface(&name);
        surface.publication().expect("the line is held");
        node.goes_on();
        assert_eq!(act(&surface), Outcome::Taken);
        let read = node.read();
        assert_eq!(times(&read, ACT), 1, "{read:?}");
    }

    #[test]
    fn a_read_whose_answer_was_lost_is_asked_again() {
        let name = named("read");
        let node = node(
            &name,
            vec![vec![Does::Answers, Does::Vanishes], vec![Does::Answers]],
        );
        let surface = surface(&name);
        surface.publication().expect("the line is held");
        surface.publication().expect("asked again");
        assert_eq!(node.read().len(), 3);
    }

    #[test]
    fn an_act_no_node_was_there_to_take_was_not_done() {
        let surface = surface(&named("nobody"));
        surface
            .act(0, &asked(), JOURNEY.actions[0].id, &[("j1", "")])
            .expect_err("nothing was written");
    }
}
