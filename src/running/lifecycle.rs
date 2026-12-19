//! Configuration-wide lifecycle projections, independent of execution-host liveness.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use observe::process_lifecycle::ProcessPopulation;
use persist::storage::XmipStorage;
use route::Subscriber;
use xcore::Clock;
use xcore::lock::Locked;

pub(super) struct Populations {
    definitions: Vec<(String, u128)>,
    node: String,
    cluster: String,
    storage: Arc<dyn XmipStorage>,
    clock: Arc<dyn Clock>,
    scan: Duration,
    kept: Mutex<Option<(i128, Vec<ProcessPopulation>)>>,
}

impl Populations {
    pub(super) fn new(
        names: Vec<String>,
        node: &str,
        storage: Arc<dyn XmipStorage>,
        clock: Arc<dyn Clock>,
        scan: Duration,
    ) -> Self {
        let cluster = node.split("/node/").next().unwrap_or(node).to_string();
        let definitions = names
            .into_iter()
            .map(|name| {
                let queue = crate::sending::queue(&cluster, &Subscriber::WorkProcess(name.clone()));
                (name, queue)
            })
            .collect();
        Self {
            definitions,
            node: node.to_string(),
            cluster,
            storage,
            clock,
            scan,
            kept: Mutex::default(),
        }
    }

    pub(super) fn published(&self) -> Vec<ProcessPopulation> {
        if self.definitions.is_empty() {
            return Vec::new();
        }
        let now = self.clock.monotonic_nanos();
        let mut kept = self.kept.locked();
        if let Some((at, populations)) = kept.as_ref()
            && now.saturating_sub(*at) < xcore::clock::nanos(self.scan)
        {
            return populations.clone();
        }
        let wall = self.clock.unix_timestamp_nanos();
        let populations: Vec<_> = self
            .definitions
            .iter()
            .map(|(name, queue)| ProcessPopulation {
                node: self.node.clone(),
                cluster: self.cluster.clone(),
                work_process: name.clone(),
                lifecycle: crate::work_step::lifecycle::read(
                    self.storage.as_ref(),
                    *queue,
                    name,
                    wall,
                ),
            })
            .collect();
        *kept = Some((now, populations.clone()));
        populations
    }
}

#[cfg(test)]
mod tests;
