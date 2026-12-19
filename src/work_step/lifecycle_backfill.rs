//! Recover lifecycle facts once from retained Instances, outside the Work pool
//! and the publication thread. Business state and turn numbers never change.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use persist::storage::{Ask, LifeIndex, Query, XmipStorage};
use xcore::lock::Locked;

use super::{Running, WorkStep};

pub(super) struct Migration {
    stop: Arc<AtomicBool>,
    retry: Arc<AtomicBool>,
    worker: JoinHandle<()>,
}

impl Drop for Migration {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.worker.thread().unpark();
    }
}

impl WorkStep {
    pub(super) fn backfill_lifecycle(&self, at: usize, running: &Running) {
        let mut windows = self.windows.locked();
        let kept = &mut windows[at].migration;
        if kept.as_ref().is_some_and(|migration| {
            !migration.worker.is_finished() || !migration.retry.load(Ordering::Acquire)
        }) {
            return;
        }
        let storage = Arc::clone(&self.storage);
        let name = running.name.clone();
        let definition = running.queue;
        let cluster = running.cluster.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let retry = Arc::new(AtomicBool::new(false));
        let retrying = Arc::clone(&retry);
        if let Ok(worker) = thread::Builder::new()
            .name("xmip-lifecycle-backfill".to_string())
            .spawn(move || {
                // A failed migration leaves coverage incomplete and is retried at
                // a later scan. It cannot turn a storage failure into known zero.
                let answered = recover(storage.as_ref(), &cluster, &name, definition, &stopping);
                retrying.store(answered.is_err(), Ordering::Release);
            })
        {
            *kept = Some(Migration {
                stop,
                retry,
                worker,
            });
        }
        drop(windows);
    }
}

fn recover(
    storage: &dyn XmipStorage,
    cluster: &str,
    name: &str,
    definition: u128,
    stop: &AtomicBool,
) -> Result<(), String> {
    let ids = storage
        .query(&Query {
            ask: Ask::InstancesOf {
                work_process: name.to_string(),
            },
            most: u32::MAX,
            newest_first: false,
        })
        .map_err(|why| why.to_string())?;
    let mut complete = true;
    for id in ids {
        loop {
            if stop.load(Ordering::Acquire) {
                return Ok(());
            }
            let Some(record) = storage.read_instance(id).map_err(|why| why.to_string())? else {
                break;
            };
            let instance = process::form::read(&record.body).map_err(|why| why.to_string())?;
            match belongs(storage, &instance, cluster, name)? {
                Some(true) => {}
                Some(false) => break,
                None => {
                    complete = false;
                    break;
                }
            }
            let dismissed =
                record.ended && matches!(instance.state(), process::State::Failed { .. });
            let indexed = LifeIndex {
                instance: id,
                over: record.turns,
                life: super::lifecycle::facts(definition, &instance, dismissed),
            };
            if storage
                .index_process_life(&[indexed], None)
                .map_err(|why| why.to_string())?
            {
                break;
            }
            thread::park_timeout(Duration::from_millis(1));
        }
        // Backfill yields to live execution and can be stopped between records.
        thread::park_timeout(Duration::from_millis(1));
    }
    if complete && !stop.load(Ordering::Acquire) {
        storage
            .index_process_life(&[], Some(definition))
            .map_err(|why| why.to_string())?;
    }
    Ok(())
}

/// A legacy record's unqualified name does not prove which configuration owns
/// it. A committed Work Process hop does: the exact turn and configured cluster.
fn belongs(
    storage: &dyn XmipStorage,
    instance: &process::Instance,
    cluster: &str,
    name: &str,
) -> Result<Option<bool>, String> {
    use persist::storage::{Step, hop_id};
    for entry in instance.history.iter().rev() {
        if let Some(hop) = storage
            .read_hop(hop_id(entry.journey, Step::WorkProcessed))
            .map_err(|why| why.to_string())?
            && let Some(owned) = ownership(&hop, entry.journey, cluster, name)
        {
            return Ok(Some(owned));
        }
    }
    Ok(None)
}

fn ownership(
    hop: &persist::storage::HopRecord,
    journey: u128,
    cluster: &str,
    name: &str,
) -> Option<bool> {
    if hop.definition != name
        || hop.journey != Some(journey)
        || hop.step != persist::storage::Step::WorkProcessed
    {
        return None;
    }
    let (root, node) = hop.node.split_once("/node/")?;
    (!node.is_empty()).then_some(root == cluster.trim_end_matches('/'))
}

#[cfg(test)]
mod tests;
