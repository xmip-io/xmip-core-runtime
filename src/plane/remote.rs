//! The surface over a node's operate listener: a node on another machine,
//! reached at its operate address over gRPC inside Xmip's mutual TLS
//! (ADR-0014, amendment 2026-10-12), or a node on this one, reached at its
//! local endpoint (ADR-0014, amendment 2026-10-13) — written once here
//! and exported through `xmip_operate.h` section 17, so the command line,
//! the PowerShell module and the GUIs follow a node the same way.
//!
//! It reads the node's publication — the text its file holds, which every
//! surface reads with the one reader (section 8) — acts on what the node
//! publishes as the identity its certificate proves, and follows the node:
//! told when the publication advances, never asking again and again
//! (ADR-0052, amendment 2026-09-15). The follow holds a connection of its
//! own and is the one place a surface asks rather than is told — when the
//! node cannot be reached, nothing can tell it the node is back — and
//! recovers on its own loop: [`RETRY`], the last repeated, for a connection
//! lost and a first one that failed alike; every follower is told at once
//! when the node is lost, with why, and again when it is back (ADR-0052,
//! note of 2026-10-05). While it is lost, a read says so rather than wait
//! on a second try.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;
use xcore::Clock;
use xcore::lock::Locked;

use observe::ActionId;
use serde_json::json;

use xcore::wake::Wake;

use crate::plane::call::{ACT, PUBLICATION};
use crate::plane::deadline::{self, Deadline};
use crate::plane::follow;
use crate::plane::line::{Reach, host_of};
use crate::plane::local;
use crate::plane::shared::Shared;

mod asking;
mod cluster;
#[cfg(feature = "node")]
pub(crate) mod fresh;
mod named;
pub(crate) mod relayed;
mod secret;
mod wait;

pub(crate) use cluster::Waited;
pub use cluster::{Clustered, Follows};

/// How long a drop waits for the follow to end once its read is
/// cancelled.
const FOLLOW_ENDS: Duration = Duration::from_secs(1);

/// How long a connect, a handshake or an answer waits on a node on another
/// machine.
pub const PATIENCE: Duration = Duration::from_secs(5);

/// How long the same waits on a node on this machine, at its local
/// endpoint, where a configuration's `[tuning] local_timeout` says nothing
/// (`deadline`).
pub const LOCAL_TIMEOUT: Duration = Duration::from_secs(2);

/// How long the follow waits before each try to reach a node it lost or
/// never reached, the last repeated for as long as it follows.
pub const RETRY: [Duration; 4] = [
    Duration::ZERO,
    Duration::from_secs(2),
    Duration::from_secs(10),
    Duration::from_secs(30),
];

/// Whether the node answers, why not where it does not, the revision of
/// the publication followed, how many times a follower has been told, and
/// which publication that is (`remote::cluster`): `Follows::Answered`
/// until the node's answer decides it, where a surface left it to.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct State {
    pub reachable: bool,
    pub reason: String,
    pub revision: u64,
    pub told: u64,
    pub follows: Follows,
}

/// What an act came to on the node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    /// Taken.
    Taken,
    /// Refused by the caller's role (ADR-0009).
    Denied,
    /// Refused by the node: no such node, thing or act now.
    Refused,
    /// No act the noun takes.
    Invalid,
    /// Xmip Storage did not answer the node; nothing changed.
    Failed,
    /// Written to Xmip Storage, asked of the node that owns what it acts
    /// on, and not taken yet within the door's bound: that node takes it as
    /// soon as it runs (ADR-0014, amendment 2026-11-13).
    Asked,
}

impl Outcome {
    /// The outcome the node's word names: `taken`, `denied`, `invalid`,
    /// `failed`, `asked`, and refused for any other.
    #[must_use]
    pub fn of(word: &str) -> Self {
        match word {
            "taken" => Self::Taken,
            "denied" => Self::Denied,
            "invalid" => Self::Invalid,
            "failed" => Self::Failed,
            "asked" => Self::Asked,
            _ => Self::Refused,
        }
    }
}

/// A node reached at its operate listener.
pub struct Remote {
    shared: Arc<Shared>,
    follow: Mutex<Option<JoinHandle<()>>>,
}

impl Remote {
    /// A surface over the node at `address`, `host:port`, presenting
    /// `identity` and trusting the node only where its certificate reaches
    /// the identity's anchors, telling time by `clock` (`Shared::clock`):
    /// a node's own where a node opens it, the operating system's where a
    /// program does (ADR-0068, amendment 2026-11-16). Nothing is connected
    /// yet.
    ///
    /// # Errors
    ///
    /// An address that is no operate address, or an identity that does not
    /// make a client.
    pub fn open(
        address: &str,
        identity: &tls::Identity,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, String> {
        Self::retrying(address, identity, RETRY.to_vec(), clock)
    }

    /// The same, trying a lost node again on `retry`'s schedule: what a
    /// test shortens.
    ///
    /// # Errors
    ///
    /// As [`Remote::open`].
    pub fn retrying(
        address: &str,
        identity: &tls::Identity,
        retry: Vec<Duration>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, String> {
        let host = host_of(address)?;
        Self::retrying_named((host, address), identity, retry, clock)
    }

    /// A surface over the node on this machine whose local endpoint is
    /// called `endpoint` (`plane::local`): no TLS, the operating system
    /// proving to the node who this side runs as; each call waiting at most
    /// `within` — where it is zero, what the node declared from its
    /// `[tuning] local_timeout`, else [`LOCAL_TIMEOUT`]
    /// (`deadline::declared`) — telling time by `clock` as
    /// [`Remote::open`] does. Nothing is connected yet.
    ///
    /// # Errors
    ///
    /// An endpoint that is no name in the endpoints' folder.
    pub fn local(endpoint: &str, within: Duration, clock: Arc<dyn Clock>) -> Result<Self, String> {
        Self::local_retrying(endpoint, within, RETRY.to_vec(), clock)
    }

    /// The same, trying a lost node again on `retry`'s schedule.
    ///
    /// # Errors
    ///
    /// As [`Remote::local`].
    pub fn local_retrying(
        endpoint: &str,
        within: Duration,
        retry: Vec<Duration>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, String> {
        let path = local::place(endpoint)?;
        let address = path.display().to_string();
        let within = if within.is_zero() {
            deadline::declared(&path)
        } else {
            within
        };
        let remote = Self::reaching(address, Reach::Local(path), within, retry, clock);
        deadline::kept(&remote.shared);
        Ok(remote)
    }

    fn reaching(
        address: String,
        reach: Reach,
        patience: Duration,
        retry: Vec<Duration>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let retry = if retry.is_empty() {
            RETRY.to_vec()
        } else {
            retry
        };
        let remote = Self {
            shared: Arc::new(Shared {
                address,
                reach,
                patience,
                deadline: Deadline::default(),
                trying: Deadline::default(),
                retry,
                state: Mutex::new(State {
                    reason: "not connected yet".to_string(),
                    ..State::default()
                }),
                told: Wake::new(),
                ending: Arc::new(AtomicBool::new(false)),
                connecting: AtomicBool::new(false),
                following: Mutex::new(None),
                follows: std::sync::OnceLock::new(),
                asking: Mutex::new(None),
                line: Mutex::new(None),
                clock,
                #[cfg(feature = "node")]
                fresh: Mutex::default(),
            }),
            follow: Mutex::new(None),
        };
        #[cfg(feature = "node")]
        fresh::surfaced(&remote.shared);
        remote
    }

    /// The node's operate address, or its local endpoint's path.
    #[must_use]
    pub fn address(&self) -> &str {
        &self.shared.address
    }

    /// The node's publication and its revision, as its file holds it.
    ///
    /// # Errors
    ///
    /// Why the node did not answer: unreachable, said at once while the
    /// follow is recovering it.
    pub fn publication(&self) -> Result<(u64, String), String> {
        let answer = self.asked(PUBLICATION, &json!({}))?;
        let revision = answer["revision"].as_u64().unwrap_or(0);
        let text = answer["publication"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        Ok((revision, text))
    }

    /// `action` on each of `objects` — each its name and the state its
    /// asker found it in, empty for none — of the node at `node`, in one
    /// call (ADR-0052, amendment 2026-12-09), as the identity this side's
    /// certificate proves — or, for `caller` a handle this process holds a
    /// caller by (`plane::held`), as that caller, the node vouching for it
    /// (`relayed`); 0 for this side itself: what came of each, in their
    /// order, and the node's sentence. A call the node refuses whole, by
    /// role or for no action Xmip declares, says so of every object.
    ///
    /// # Errors
    ///
    /// Why the node did not answer.
    pub fn act(
        &self,
        caller: u64,
        node: &str,
        action: ActionId,
        objects: &[(&str, &str)],
    ) -> Result<Vec<(Outcome, String)>, String> {
        let asked: Vec<serde_json::Value> = objects
            .iter()
            .map(|(target, expected)| json!({ "target": target, "expected": expected }))
            .collect();
        let message = json!({ "node": node, "action": action.wire(), "objects": asked });
        let answer = self.relayed(caller, ACT, &message)?;
        let one = |answer: &serde_json::Value| {
            (
                Outcome::of(answer["outcome"].as_str().unwrap_or_default()),
                answer["said"].as_str().unwrap_or_default().to_string(),
            )
        };
        Ok(match answer["results"].as_array() {
            Some(results) => results.iter().map(one).collect(),
            None => vec![one(&answer); objects.len()],
        })
    }

    /// The state now.
    #[must_use]
    pub fn state(&self) -> State {
        self.shared.state.locked().clone()
    }

    fn followed(&self) {
        let mut follow = self.follow.locked();
        if follow.is_none() {
            let shared = Arc::clone(&self.shared);
            *follow = std::thread::Builder::new()
                .name("xmip-operate-follow".to_string())
                .spawn(move || follow::run(&shared))
                .ok();
        }
    }

    /// One call on the asking connection, made again once on a fresh one
    /// where the connection held was lost meanwhile. A node that does not
    /// answer is told to every follower and from then on recovered by the
    /// follow's loop, which this starts: a read meanwhile says unreachable
    /// at once rather than try again (ADR-0052, note of 2026-10-05).
    fn asked(
        &self,
        method: &str,
        message: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.asked_for(method, message, None)
    }

    /// The same, for the caller the node's handle `caller` names where this
    /// side relays for one (`relayed`).
    fn asked_for(
        &self,
        method: &str,
        message: &serde_json::Value,
        caller: Option<u64>,
    ) -> Result<serde_json::Value, String> {
        let state = self.state();
        if !state.reachable && state.told > 0 {
            return Err(format!(
                "{} unreachable: {}",
                self.shared.address, state.reason
            ));
        }
        self.shared
            .called(method, message, caller)
            .map_err(|(lost, why)| {
                if !lost {
                    return why;
                }
                self.shared.tell(|state| {
                    state.reachable = false;
                    state.reason.clone_from(&why);
                });
                self.followed();
                format!("{} unreachable: {why}", self.shared.address)
            })
    }
}

impl Remote {
    /// End the follow and wake every wait, from any thread, while a call
    /// may still be in flight on another: what a binding asks before it
    /// frees the handle.
    pub fn end(&self) {
        // Every line reads through `net::watched`, which sees this within
        // a WATCH; every wait is woken now.
        self.shared.ending.store(true, Ordering::SeqCst);
        {
            let _state = self.shared.state.locked();
            self.shared.told.notify_all();
        }
        // A line on a pipe has no timeout to look between: its read ends.
        self.shared.cancel();
    }
}

impl Drop for Remote {
    fn drop(&mut self) {
        self.end();
        let follow = self.follow.locked().take();
        // A follow in a connect is not waited for: it ends when the connect
        // does, holding nothing of this side's but what it shares.
        let Some(follow) = follow else {
            return;
        };
        let until = std::time::Instant::now() + FOLLOW_ENDS;
        while !follow.is_finished() && std::time::Instant::now() < until {
            if self.shared.connecting.load(Ordering::SeqCst) {
                return;
            }
            self.shared.cancel();
            std::thread::sleep(Duration::from_micros(200));
        }
        if follow.is_finished() {
            let _ = follow.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use xcore::Clock;
    use xcore::clock::Stepped;

    use super::Remote;

    /// A try runs out once the surface's patience passed on the Clock it
    /// was opened with, or once its deadline fired; not a nanosecond
    /// before.
    #[test]
    fn a_try_runs_out_on_the_clock_the_surface_was_opened_with() {
        let within = Duration::from_millis(200);
        let clock = Arc::new(Stepped::default());
        let handed: Arc<dyn Clock> = Arc::clone(&clock) as Arc<dyn Clock>;
        let name = format!("xmip-remote-clock-{}", std::process::id());
        let surface = Remote::local_retrying(&name, within, Vec::new(), handed).expect("a surface");
        let shared = &surface.shared;
        let began = shared.clock.monotonic_nanos();
        let short = within.checked_sub(Duration::from_nanos(1));
        clock.pass(short.expect("a patience of milliseconds"));
        assert!(!shared.ran_out(began, false), "within its patience");
        assert!(shared.ran_out(began, true), "its deadline fired");
        clock.pass(Duration::from_nanos(1));
        assert!(shared.ran_out(began, false), "its patience passed");
    }
}
