//! Xmip Storage as a node reached it, and what the node publishes of it:
//! which Storage it uses and whether it is reached (`<node>/storage`), and
//! the schema version of each database it keeps (`<node>/storage/<domain>`).

use std::sync::{Arc, Mutex};
use xcore::lock::Locked;

use observe::Health;
use observe::topology::StorageStanding;
use persist::storage::schema::DatabaseVersion;
use persist::storage::standby::{Bootstrap, Follower};
use persist::storage::{AuditKeeper, StorageClient, StorageNode, StorageServer, XmipStorage};

use super::DATABASES;

/// What is behind the Xmip Storage a node reached.
pub(super) enum Behind {
    /// What its program opened.
    Given,
    /// Its own embedded Storage node, the only one: what it said as it
    /// opened, the version each database holds, and its audit keeper.
    Alone(String, [DatabaseVersion; 3], AuditKeeper),
    /// Its own Storage node, one of several.
    Several(Arc<StorageNode>),
    /// The Storage nodes listed, over the wire.
    Reaching(Arc<StorageClient>),
}

/// Xmip Storage as the node reached it, the chunk a Stream is written in,
/// and what serves it to the others where the node does.
pub struct Reached {
    pub(super) storage: Arc<dyn XmipStorage>,
    pub(super) chunk: usize,
    pub(super) behind: Behind,
    pub(super) serving: Mutex<Option<StorageServer>>,
}

impl std::fmt::Debug for Reached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reached")
            .field("chunk", &self.chunk)
            .finish_non_exhaustive()
    }
}

impl Reached {
    /// Xmip Storage.
    #[must_use]
    pub fn storage(&self) -> &Arc<dyn XmipStorage> {
        &self.storage
    }

    /// Give this node's Locations access to its publication decisions.
    pub(crate) fn location_sharing(&self) -> Arc<dyn transport::Sharing> {
        let ledger = Arc::clone(self.storage());
        Arc::new(transport::Shared::checking(move |id| {
            ledger
                .has_publication(id)
                .map_err(|why| transport::TransportError::retryable(why.to_string()))
        }))
    }

    /// The size a Stream is written to the Ledger in.
    #[must_use]
    pub const fn chunk(&self) -> usize {
        self.chunk
    }

    /// The listener pressure of a node serving Storage.
    pub(crate) fn peak_share(&self) -> f64 {
        self.serving
            .locked()
            .as_ref()
            .map_or(0.0, StorageServer::peak_share)
    }

    /// Where it serves Xmip Storage to the others, where it does.
    #[must_use]
    pub fn serving(&self) -> Option<std::net::SocketAddr> {
        let serving = self.serving.locked();
        serving.as_ref().map(StorageServer::address)
    }

    /// What each node that called the Storage node it serves wrote and took
    /// on, by the node its certificate was issued for (`StorageServer::peers`):
    /// none where it serves no Storage node.
    #[must_use]
    pub fn peers(&self) -> Vec<persist::storage::Peer> {
        self.serving
            .locked()
            .as_ref()
            .map_or_else(Vec::new, StorageServer::peers)
    }

    /// Each standby its own Storage node hands its writes to, while it is
    /// the primary of several, by the node the standby's certificate names,
    /// with what it handed each (`StorageNode::followers`): what the node
    /// draws as *copies to*. None where it is no primary of several.
    #[must_use]
    pub fn followers(&self) -> Vec<Follower> {
        match &self.behind {
            Behind::Several(node) => node.followers(),
            Behind::Given | Behind::Alone(..) | Behind::Reaching(_) => Vec::new(),
        }
    }

    /// Where its own Storage node of several stands among them now, as their
    /// election holds it — the primary, a standby, or finding its primary —
    /// and never by its name or its place in a list: what its drawn node
    /// says beneath its label, and what stands it on the map's path or
    /// below it (ADR-0052, amendment 2026-11-25). None where it keeps no
    /// Storage node of several.
    #[must_use]
    pub fn elected(&self) -> Option<StorageStanding> {
        match &self.behind {
            Behind::Several(node) if node.is_primary() => Some(StorageStanding::Primary),
            Behind::Several(node) if node.is_finding() => Some(StorageStanding::Finding),
            Behind::Several(_) => Some(StorageStanding::Standby),
            Behind::Given | Behind::Alone(..) | Behind::Reaching(_) => None,
        }
    }

    /// Its own Storage node's place among the Storage nodes listed, as that
    /// node finds it by the process it answers as, never by a name: what its
    /// membership row says (`crate::membership`). None for a node that is
    /// none of the Storage nodes listed.
    pub fn placing(&self) -> crate::membership::Place {
        match &self.behind {
            Behind::Several(node) => {
                let node = Arc::clone(node);
                Box::new(move || node.place())
            }
            Behind::Given | Behind::Alone(..) | Behind::Reaching(_) => Box::new(|| None),
        }
    }

    /// Whether Xmip Storage is there to be asked: anything but a Storage
    /// node of several that has no primary yet, the others not started.
    pub(crate) fn has_primary(&self) -> bool {
        match &self.behind {
            Behind::Several(node) => node.has_primary(),
            Behind::Given | Behind::Alone(..) | Behind::Reaching(_) => true,
        }
    }

    /// What waits until its own Storage node of several has a primary, or
    /// the waiter handed it is stopped (`StorageNode::await_primary`);
    /// nothing to wait for where it keeps none of several.
    pub(crate) fn awaiting(&self) -> Box<dyn Fn(&persist::storage::Waiter) -> bool + Send + Sync> {
        match &self.behind {
            Behind::Several(node) => {
                let node = Arc::clone(node);
                Box::new(move |waiter| node.await_primary(waiter))
            }
            Behind::Given | Behind::Alone(..) | Behind::Reaching(_) => Box::new(|_| true),
        }
    }

    /// `told` called each time what its own Storage node of several is
    /// changes (`StorageNode::telling`): what its program publishes by at
    /// once, so a deployment waiting for the node to be ready is told
    /// (`running::activation::awaited`; open problem 140). Nothing where it
    /// keeps no Storage node of several: what it says of Xmip Storage then
    /// changes with what its requests come to.
    pub fn telling(&self, told: impl Fn() + Send + Sync + 'static) {
        if let Behind::Several(node) = &self.behind {
            node.telling(told);
        }
    }

    /// Whether the Xmip Storage it reaches answers, by what it already
    /// knows and by the rule `<node>/storage` stands by — never by a try
    /// that could wait out a Storage node's timeout: what a node stopping
    /// writes its membership's stop by (`crate::membership::Joined::stop`).
    ///
    /// # Errors
    ///
    /// Where it does not, in one sentence saying its membership row stays
    /// saying it runs, and why.
    pub fn answers(&self) -> Result<(), &'static str> {
        if self.standing().0 != Health::Done {
            return Ok(());
        }
        Err(match &self.behind {
            Behind::Several(_) => crate::membership::FINDING,
            Behind::Given | Behind::Alone(..) | Behind::Reaching(_) => {
                crate::membership::UNANSWERED
            }
        })
    }

    /// What it reaches and how it stands, in words, and the chunk: what
    /// the node says as it starts and publishes at `<node>/storage` —
    /// where it serves the others, and while its listener closes every
    /// connection past a count, that it does (`StorageServer::refusing`;
    /// ADR-0031, amendment 2026-12-02).
    #[must_use]
    pub fn said(&self) -> String {
        let (_, what) = self.standing();
        let serving = self.serving.locked().as_ref().map_or_default(|server| {
            let refusing = server
                .refusing()
                .map_or_default(|refusing| format!(" ({refusing})"));
            format!(", serving the others at {}{refusing}", server.address())
        });
        format!(
            "{what}{serving}, Streams in chunks of {} KiB",
            self.chunk / 1024
        )
    }

    /// Whether what it reaches answers, and what it is, in words.
    fn standing(&self) -> (Health, String) {
        match &self.behind {
            Behind::Given => (
                Health::Fine,
                "the Xmip Storage its program opened".to_string(),
            ),
            Behind::Alone(said, ..) => (Health::Fine, said.clone()),
            Behind::Several(node) => {
                let handed = node.is_primary() || node.is_following();
                let copied = handed && node.uncopied() == 0;
                let health = stands(node.is_finding(), copied, node.bootstrap());
                (health, format!("its own Storage node, {}", node.said()))
            }
            Behind::Reaching(client) => reached(client),
        }
    }

    /// The schema version each database the node keeps itself holds; none
    /// where it reaches the program's own or other Storage nodes, which say
    /// their own, or is a standby, whose databases its primary's are.
    #[must_use]
    pub fn versions(&self) -> Vec<DatabaseVersion> {
        match &self.behind {
            Behind::Alone(_, versions, _) => versions.to_vec(),
            Behind::Several(node) => node.versions().map_or_default(|v| v.to_vec()),
            Behind::Given | Behind::Reaching(_) => Vec::new(),
        }
    }

    /// What the node beneath `node` publishes of it: at `<node>/storage`,
    /// which Storage it uses and whether it is reached — every surface
    /// shows it — and at `<node>/storage/<domain>`, the schema version each
    /// database it keeps holds and what it is kept on (open problem 41).
    #[must_use]
    pub fn published(&self, node: &str) -> Vec<(String, Health, String)> {
        let (health, _) = self.standing();
        let mut published = vec![(format!("{node}/{DATABASES}"), health, self.said())];
        published.extend(self.versions().iter().map(|held| {
            let scope = format!("{node}/{DATABASES}/{}", held.database.word());
            (scope, Health::Fine, held.evidence())
        }));
        published
    }

    /// Each record [`Reached::published`] says, handed to `record`.
    pub fn publish(&self, node: &str, mut record: impl FnMut(String, Health, String)) {
        for (scope, health, evidence) in self.published(node) {
            record(scope, health, evidence);
        }
    }

    /// Serve no other node any more, and, one Storage node of several, hand
    /// its standbys what it wrote first: after the node's own work has
    /// stopped. Once is enough; again does nothing more.
    pub fn stop(&self) {
        match &self.behind {
            Behind::Several(node) => node.stop(),
            Behind::Alone(_, _, keeper) => keeper.stop(),
            Behind::Given | Behind::Reaching(_) => {}
        }
        let serving = self.serving.locked().take();
        if let Some(serving) = serving {
            serving.stop();
        }
    }
}

impl Drop for Reached {
    /// Stopped as it is let go: an attempt refused after it reached Xmip
    /// Storage leaves the node's own Storage node free for the next attempt
    /// in the same process (ADR-0031, amendment 2026-11-12).
    fn drop(&mut self) {
        self.stop();
    }
}

/// How a Storage node of several stands, as its node publishes it at
/// `<node>/storage`: Done while it finds its primary, Working while it is a
/// standby copied whole and not ready yet — copying, or catching up, never
/// promoted meanwhile (ADR-0056, amendments 2026-11-12 and 2026-11-13) —
/// or one its primary has handed nothing yet on its connection, or the
/// primary while another Storage node listed is no ready copy of its writes
/// (`StorageNode::uncopied`): not `copied` as the cluster was built to be.
/// Fine otherwise: the primary with every standby ready, or a standby ready
/// and following, which its
/// primary's stop in order hands over to (amendment 2026-11-23), what a
/// deployment waits for before it restarts the next
/// (`running::activation::readiness`). A standby not ready is drawn so by
/// its own record, not by its primary's link to it: only the standby knows
/// how far its bootstrap is, kept durable across its restarts, while its
/// primary knows only what it handed it.
fn stands(finding: bool, copied: bool, bootstrap: Bootstrap) -> Health {
    if finding {
        Health::Done
    } else if bootstrap.is_ready() && copied {
        Health::Fine
    } else {
        Health::Working
    }
}

/// What the client last came to with each Storage node it lists, and of
/// each standby what its primary's list says ([`standing`]): Fine where one
/// answered as the primary on its last ask, Done where every one asked
/// failed — *Storage is not here is a flat-out error* (the owner,
/// 2026-10-06).
fn reached(client: &StorageClient) -> (Health, String) {
    let each = client.reached();
    let following = client.following();
    let answered = each
        .iter()
        .any(|(_, last)| last.as_ref().is_some_and(|last| last.answered));
    let asked = each.iter().any(|(_, last)| last.is_some());
    let said: Vec<String> = each
        .iter()
        .enumerate()
        .map(|(place, (address, last))| {
            let follows = following.as_ref().and_then(|each| each.get(place));
            format!("{address} {}", standing(last.as_ref(), follows))
        })
        .collect();
    let health = if answered || !asked {
        Health::Fine
    } else {
        Health::Done
    };
    let what = format!(
        "the Storage nodes {} over Xmip's mutual TLS: {}",
        each.iter()
            .map(|(address, _)| address.as_str())
            .collect::<Vec<_>>()
            .join(", "),
        said.join("; ")
    );
    (health, what)
}

/// What a node says of one Storage node it lists, `last` what its last ask
/// of it came to and `follows` what its primary's list says of it, how far
/// its copy is where the list holds it: answered
/// where it answered as the primary; otherwise, where a primary said who
/// follows it, a standby following the primary, one still being copied, or
/// not following it with
/// why its last ask failed where that was no standby's word; and where none
/// said, what its last ask came to. What a standby said of itself is never
/// shown once a primary's list says it: a standby is not asked again once
/// known, so its words stay as they were when it went (open problem 95;
/// ADR-0056, amendment 2026-11-22).
fn standing(
    last: Option<&persist::storage::Reached>,
    follows: Option<&Option<Bootstrap>>,
) -> String {
    match (last, follows) {
        (Some(last), _) if last.answered => "answered".to_string(),
        (_, Some(Some(Bootstrap::Ready))) => "a standby following the primary".to_string(),
        (_, Some(Some(copy))) => {
            format!("a standby {}, no copy of the primary yet", copy.word())
        }
        (Some(last), Some(None)) if !last.standby => {
            format!("not following the primary; {}", last.said)
        }
        (_, Some(None)) => "not following the primary".to_string(),
        (None, None) => "not asked yet".to_string(),
        (Some(last), None) => last.said.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A standby copied whole is drawn as it stands by its own record, which
    /// its node's drawing takes as its mood (`observe::topology::draw`):
    /// Working while copying or catching up, or handed nothing yet, Fine
    /// once ready and handed writes (ADR-0056, amendment 2026-11-23).
    #[test]
    fn a_standby_copying_catching_up_or_handed_nothing_stands_working_and_one_ready_fine() {
        let catching_up = Bootstrap::CatchingUp {
            epoch: 2,
            through: [9, 1, 1],
        };
        for (bootstrap, health) in [
            (Bootstrap::Copying, Health::Working),
            (catching_up, Health::Working),
            (Bootstrap::Ready, Health::Fine),
        ] {
            assert_eq!(stands(false, true, bootstrap), health, "{bootstrap:?}");
            assert_eq!(
                stands(true, true, bootstrap),
                Health::Done,
                "finding its primary"
            );
            assert_eq!(
                stands(false, false, bootstrap),
                Health::Working,
                "handed nothing yet, or a primary one copy short: {bootstrap:?}"
            );
        }
    }

    /// A standby is said as its primary's list says it, never by its own
    /// words from when it was last asked (open problem 95).
    #[test]
    fn a_storage_node_listed_is_said_from_its_primary_s_list_where_one_said_it() {
        let last = |answered, standby, said: &str| persist::storage::Reached {
            address: "127.0.0.1:7443".to_string(),
            answered,
            standby,
            said: said.to_string(),
            at: 0,
        };
        let primary = last(true, false, "answered");
        let standby = last(false, true, "a standby Storage node, epoch 6, ready");
        let refused = last(false, false, "connection refused");
        let ready = Some(Some(Bootstrap::Ready));
        let copying = Some(Some(Bootstrap::Copying));
        let catching_up = Some(Some(Bootstrap::CatchingUp {
            epoch: 6,
            through: [9, 1, 1],
        }));
        for (last, follows, said) in [
            (Some(&primary), Some(None), "answered"),
            (Some(&standby), ready, "a standby following the primary"),
            (
                Some(&standby),
                copying,
                "a standby copying, no copy of the primary yet",
            ),
            (
                None,
                catching_up,
                "a standby catching up, no copy of the primary yet",
            ),
            (Some(&standby), Some(None), "not following the primary"),
            (
                Some(&refused),
                Some(None),
                "not following the primary; connection refused",
            ),
            (None, ready, "a standby following the primary"),
            (None, None, "not asked yet"),
            (
                Some(&standby),
                None,
                "a standby Storage node, epoch 6, ready",
            ),
        ] {
            assert_eq!(
                standing(last, follows.as_ref()),
                said,
                "{last:?}, {follows:?}"
            );
        }
    }
}
