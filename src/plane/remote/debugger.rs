//! The debugger through a node's operate listener, from the surface's side
//! (`crate::debugging::surface` is the node's): read, or waited on; a
//! breakpoint set; and one paused Journey with its content. What acts on
//! it — Activate, Deactivate, Remove, Resume and Debug — is an action of
//! its type ([`Remote::act`]).

use serde_json::Value;

use crate::plane::call::{BREAKPOINT, DEBUGGER, PAUSED_JOURNEY};
use crate::plane::remote::{Outcome, Remote, Unanswered};

/// What is asked of the debugger, each in the JSON `xmip_operate.h` section
/// 32 says.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DebuggerAsk {
    /// The debugger as it stands, or once it changed: an Observer's.
    State,
    /// A breakpoint set: an Operator's.
    SetBreakpoint,
    /// One paused Journey with a page of its content: a Developer's.
    PausedJourney,
}

impl DebuggerAsk {
    const fn method(self) -> &'static str {
        match self {
            Self::State => DEBUGGER,
            Self::SetBreakpoint => BREAKPOINT,
            Self::PausedJourney => PAUSED_JOURNEY,
        }
    }
}

impl Remote {
    /// `ask`, as `message` says it, of the node it names, asked as
    /// [`Remote::set_secret`] asks: [`Outcome::Taken`] and the answer, or
    /// what came of it otherwise and the node's sentence.
    ///
    /// # Errors
    ///
    /// Why the node was not asked: nothing was set.
    pub fn debugger(
        &self,
        caller: u64,
        ask: DebuggerAsk,
        message: &Value,
    ) -> Result<(Outcome, Value), String> {
        let mut answer = match self.relayed(caller, ask.method(), message) {
            Ok(answer) => answer,
            Err(Unanswered::Uncertain(why)) => return Ok((Outcome::Uncertain, why.into())),
            Err(unanswered) => return Err(unanswered.to_string()),
        };
        let outcome = answer["outcome"].as_str().map(Outcome::of);
        Ok(match outcome {
            Some(outcome) => (outcome, answer["said"].take()),
            None => (Outcome::Taken, answer),
        })
    }
}

#[cfg(all(test, feature = "node"))]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use audit_file::FileSink;
    use serde_json::json;
    use xaudit::program_audit::ProgramAudit;
    use xcore::SystemClock;

    use super::{DebuggerAsk, Remote};
    use crate::plane::local::{Admitting, running_as};
    use crate::plane::remote::Outcome;
    use crate::plane::{Board, Grants, Listener};

    #[test]
    fn a_call_reaches_the_debugger_only_with_its_role_and_says_the_refusal() {
        let at = file::temporary::Folder::new("remote-debugger");
        let cluster = configure::fixture::test_cluster();
        let audit = ProgramAudit::new("remote-debugger-test", Some(FileSink::new(&*at)));
        let me = [running_as().expect("process account")];
        let nobody: &[String] = &[];
        let node = format!("{}/node/that-does-not-run", cluster.scope());
        for observes in [true, false] {
            let endpoint = format!("xmip-debugger-{}-{observes}", std::process::id());
            let grants = if observes {
                Grants::listed([&me, nobody, nobody])
            } else {
                Grants::listed([nobody, &me, nobody])
            };
            let listener = Listener::local(
                &endpoint,
                Admitting::default(),
                Arc::new(Board::default()),
                grants,
                &audit,
                Arc::new(SystemClock),
            )
            .expect("listener");
            let clock = Arc::new(SystemClock);
            let remote = Remote::local_retrying(&endpoint, Duration::ZERO, Vec::new(), clock)
                .expect("surface");
            let read = json!({ "node": node });
            let waits = json!({ "node": node, "after": 0, "within_ms": 600_000 });
            let sets = json!({ "node": node, "scope": "x" });
            let one = json!({ "node": node, "journey": "7" });
            let refused = Outcome::Refused;
            let sets_as = if observes { Outcome::Denied } else { refused };
            for (ask, message, came) in [
                (DebuggerAsk::State, &read, refused),
                (DebuggerAsk::State, &waits, refused),
                (DebuggerAsk::SetBreakpoint, &sets, sets_as),
                (DebuggerAsk::PausedJourney, &one, Outcome::Denied),
            ] {
                let answer = remote.debugger(0, ask, message);
                let (outcome, said) = answer.expect("answered");
                assert_eq!(outcome, came, "{ask:?}: {said}");
                let said = said.as_str().expect("a sentence");
                assert!(said.starts_with("REFUSED"), "{said}");
            }
            remote.end();
            drop(listener);
        }
    }
}
