//! A running node's gathering of its cluster, where its roles include
//! monitoring (`node::Capability::gathers`; ADR-0027 decision 8, ADR-0056
//! and ADR-0067, amendments 2026-11-13): the cluster's publication handed
//! to each operate listener as it starts, so `Cluster` answers from it at
//! once — revision 0 until the first view — and the gathering begun once
//! the node is activated and follows its membership through Xmip Storage
//! (`crate::membership`).
//!
//! **How it reaches each member.** Itself in process, through its own
//! publication, never over its own listener, where its service account
//! holds no role; every other member at the operate address its membership
//! row says, presenting the node's own `[operate]` certificate, as an
//! Observer there: every node lists each node declaring monitoring in its
//! `[operate] observers` (`configure::observers`, ADR-0009, amendment
//! 2026-11-13). A node that presents no `[operate]` certificate reaches no
//! other, and says why at each member's `<node>/reached`. Successive gatherers
//! share a surface while its address is still followed. Only the gatherers
//! own it, so a removed address cannot keep a remote follow alive.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

use xcluster::Member;
use xcore::lock::Locked;
use xcore::wake::Revision;

use super::Running;
use super::publication::cluster_location;
use crate::membership::Followed;
use crate::plane::gather::{self, Follow, Reach};
use crate::plane::monitoring::{Members, Monitoring, Reaching};
use crate::plane::{Listener, Published, Remote};

impl Members for Followed {
    fn moved(&self) -> &Revision {
        self.revision()
    }
}

impl Running {
    /// Where its roles include monitoring, the cluster's publication handed
    /// to each of its operate `listeners`, and its own publication,
    /// `published`, kept to follow itself in process by.
    pub(super) fn monitored(&self, listeners: &[Listener], published: &Arc<dyn Published>) {
        if !node::Capability::of(&self.roles).gathers() {
            return;
        }
        let monitoring = self.monitoring.get_or_init(|| Gathering {
            monitoring: Monitoring::default(),
            own: Arc::clone(published),
        });
        for listener in listeners {
            listener.gathers(monitoring.monitoring.published());
        }
    }

    /// Its gathering begun, over the members as it follows them, where its
    /// roles include monitoring and it is a member: once activated. A
    /// gathering that does not start is said as the node's failure.
    pub(super) fn gather(&self) {
        let (Some(gathering), Some(members)) = (self.monitoring.get(), self.membership()) else {
            return;
        };
        let itself = self.location();
        let reach = self.reaching(&itself, &gathering.own);
        let cluster = (cluster_location(&self.cluster), itself);
        if let Err(problem) = gathering.monitoring.begin(cluster, members, reach) {
            self.tally.fail(&self.node, problem);
        }
    }

    /// Its gathering stopped, where it gathers.
    pub(super) fn stop_gathering(&self) {
        if let Some(gathering) = self.monitoring.get() {
            gathering.monitoring.stop();
        }
    }

    /// How it reaches each member: `itself`, the node of that scope, through
    /// `own`, its publication; every other over its operate address,
    /// presenting its own `[operate]` identity, the surface telling time by
    /// the node's Clock.
    fn reaching(&self, itself: &str, own: &Arc<dyn Published>) -> Reaching {
        let identity = self.operate.as_ref().map_or_else(
            || Err(NO_IDENTITY.to_string()),
            |operate| match operate.network() {
                Ok(Some(network)) => {
                    let files = [network.certificate, network.key, network.anchors];
                    crate::presented::identity(&self.configuration, "operate", files)
                }
                Ok(None) => Err(NO_IDENTITY.to_string()),
                Err(problem) => Err(problem),
            },
        );
        let (itself, own) = (itself.to_string(), gather::own(Arc::clone(own)));
        let clock = Arc::clone(&self.clock);
        let kept = Surfaces::default();
        Box::new(move |member: &Member| {
            if member.node == itself {
                return Reach {
                    at: "in process".to_string(),
                    through: Ok(Arc::clone(&own)),
                };
            }
            let Some(address) = member.operate.as_deref() else {
                return Reach {
                    at: "no operate address".to_string(),
                    through: Err(NO_ADDRESS.to_string()),
                };
            };
            let through = identity
                .as_ref()
                .map_err(Clone::clone)
                .and_then(|identity| {
                    kept.surface(address, || {
                        Ok(Arc::new(Remote::open(
                            address,
                            identity,
                            Arc::clone(&clock),
                        )?))
                    })
                });
            Reach {
                at: format!("at {address}"),
                through,
            }
        })
    }
}

/// An index private to this monitoring node and its operate identity.
/// A new gatherer starts before its predecessor retires, so the existing
/// surface can be borrowed even when the member list changes.
#[derive(Default)]
struct Surfaces {
    addresses: Mutex<BTreeMap<String, Weak<dyn Follow>>>,
}

impl Surfaces {
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the surfaces kept are held across an open, so an address is opened once \
                  however many ask"
    )]
    fn surface(
        &self,
        address: &str,
        open: impl FnOnce() -> Result<Arc<dyn Follow>, String>,
    ) -> Result<Arc<dyn Follow>, String> {
        let mut kept = self.addresses.locked();
        if let Some(surface) = kept.get(address).and_then(Weak::upgrade) {
            return Ok(surface);
        }
        kept.retain(|_, surface| surface.strong_count() > 0);
        let surface = open()?;
        kept.insert(address.to_string(), Arc::downgrade(&surface));
        Ok(surface)
    }
}

/// A monitoring node's gathering, and its own publication it follows
/// itself through.
pub(super) struct Gathering {
    monitoring: Monitoring,
    own: Arc<dyn Published>,
}

/// Why a node reaches no other member.
const NO_IDENTITY: &str = "this node presents no [operate] certificate, so it reaches no other \
                           member over its operate listener";

/// Why a member is not reached where its row names no operate address.
const NO_ADDRESS: &str = "its membership names no operate address: it listens on no network";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plane::Board;

    #[test]
    fn only_a_followed_address_keeps_its_surface_alive() {
        let kept = Surfaces::default();
        let open = || Ok(gather::own(Arc::new(Board::default())));
        let one = kept.surface("first", open).expect("first gatherer");
        let before = Arc::downgrade(&one);
        let same = kept
            .surface("first", || Err("reopened".into()))
            .expect("shared");
        assert!(Arc::ptr_eq(&one, &same));
        drop(one);
        assert!(before.upgrade().is_some());
        drop(same);
        assert!(before.upgrade().is_none());

        for index in 0..100 {
            let at = index.to_string();
            let current = kept.surface(&at, open).expect("moved");
            assert_eq!(kept.addresses.locked().len(), 1);
            drop(current);
        }
        assert!(kept.surface("first", || Err("offline".into())).is_err());
        assert!(kept.addresses.locked().is_empty());
        let again = kept.surface("first", open).expect("rejoined");
        assert!(!before.ptr_eq(&Arc::downgrade(&again)));
    }
}
