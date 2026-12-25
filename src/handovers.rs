//! One running counter per publishing peer, shared by Send and Work Process.
//! Count only a Storage-accepted step. The same write removes the source
//! marker, so retries and later turns cannot count the same Journey again.

use observe::topology::Handovers as Counts;
use std::sync::Mutex;
use xcore::lock::Locked;

#[derive(Debug)]
pub(crate) struct Handovers {
    prefix: String,
    local: String,
    counts: Mutex<Counts>,
}

impl Handovers {
    pub(crate) fn new(cluster: &str, node: &str) -> Self {
        Self {
            prefix: format!("{cluster}/node/"),
            local: node.to_string(),
            counts: Mutex::default(),
        }
    }

    pub(crate) fn accept(&self, publisher: Option<String>, bytes: u64) {
        let Some(scope) = publisher else { return };
        let Some(name) = scope.strip_prefix(&self.prefix) else {
            return;
        };
        if scope == self.local || name.is_empty() || name.contains('/') {
            return;
        }
        let mut counts = self.counts.locked();
        if let Some((journeys, payload)) = counts.get_mut(name) {
            *journeys = journeys.saturating_add(1);
            *payload = payload.saturating_add(bytes);
        } else {
            counts.insert(name.to_string(), (1, bytes));
        }
    }

    pub(crate) fn snapshot(&self) -> Counts {
        self.counts.locked().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_first_remote_consumption_in_this_cluster_counts() {
        let tally = Handovers::new("xmip:///shop", "xmip:///shop/node/out");
        tally.accept(Some("xmip:///other/node/in".into()), 17);
        tally.accept(Some("xmip:///shop/node/out".into()), 23);
        tally.accept(None, 29);
        tally.accept(Some("xmip:///shop/node/in".into()), 3);
        tally.accept(Some("xmip:///shop/node/in".into()), 8);
        assert_eq!(tally.snapshot(), Counts::from([("in".into(), (2, 11))]));
    }
}
