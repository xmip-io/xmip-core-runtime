//! What each member last published, kept while it answers nothing, so the
//! cluster is drawn with what a stopped node is made of and the map stands
//! still (ADR-0052, amendment 2026-12-26). Kept across the gatherers that
//! follow one another as the membership changes, which it does each time a
//! node stops: a fresh gatherer hears a stopped member say nothing, and
//! draws it as the one before heard it.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use observe::Topology;
use xcore::lock::Locked;

use super::reached::reached;
use super::{Heard, Said};

/// The last publication heard of each member, by its name; one gatherer's
/// own, or handed from each to the next.
#[derive(Clone, Debug, Default)]
pub struct Remembered(Arc<Mutex<BTreeMap<String, Arc<Heard>>>>);

impl Remembered {
    /// `heard` of a member of the cluster at `root`: kept where it
    /// published; where it said nothing, given what it last drew of itself,
    /// as [`Topology::silent`] stills it in the mood it is reached in.
    pub(super) fn heard(&self, root: &str, mut heard: Heard) -> Arc<Heard> {
        let last = {
            let mut kept = self.0.locked();
            if matches!(heard.said, Said::Published { .. }) {
                let heard = Arc::new(heard);
                kept.insert(heard.node.clone(), Arc::clone(&heard));
                return heard;
            }
            kept.get(&heard.node).cloned()
        };
        if let Some(Said::Published {
            drawing: Some(drawing),
            ..
        }) = last.as_ref().map(|one| &one.said)
        {
            let found = reached(root, &heard, 0);
            heard.last = Some(drawing.silent(&heard.node, (found.health, &found.evidence)));
        }
        Arc::new(heard)
    }

    /// Forget every member `listed` does not name: a node the cluster no
    /// longer has is not drawn.
    pub(super) fn only<'m>(&self, listed: impl Iterator<Item = &'m str>) {
        let listed: Vec<&str> = listed.collect();
        self.0
            .locked()
            .retain(|name, _| listed.contains(&name.as_str()));
    }
}

/// What `heard` is drawn by: its own drawing, or its last, stilled.
pub(super) fn drawing(heard: &Heard) -> Option<&Topology> {
    match &heard.said {
        Said::Published { drawing, .. } => drawing.as_ref(),
        Said::Nothing(_) | Said::Stopped(_) => heard.last.as_ref(),
    }
}
