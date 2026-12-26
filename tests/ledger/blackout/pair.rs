//! Two Storage nodes in processes of their own, and what a test does with
//! them: started from two disks, settled, restarted and killed together.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use persist::storage::XmipStorage;
use xmip_core_runtime::fixture::Authority;

use super::{STARTED, client, timings};
use crate::child_process::ChildProcess;

pub(super) fn configure(
    child: &mut ChildProcess,
    listed: &[String],
    authority: &Authority,
    name: &str,
) {
    child.send(&listed.join(" "));
    let (cert, key, ca) = authority.pem(name);
    for pem in [cert, key, ca] {
        child.send(&pem.replace('\n', "|"));
    }
}

pub(super) struct Pair<'a> {
    pub(super) root: &'a Path,
    pub(super) authority: Authority,
    pub(super) listed: [String; 2],
    pub(super) stores: [ChildProcess; 2],
}

impl<'a> Pair<'a> {
    pub(super) fn open(root: &'a Path) -> Self {
        Self::from_disks(root, [0, 1])
    }

    pub(super) fn from_disks(root: &'a Path, disks: [usize; 2]) -> Self {
        Self::configured(root, disks, Authority::new(), None)
    }

    pub(super) fn configured(
        root: &'a Path,
        disks: [usize; 2],
        authority: Authority,
        witness: Option<String>,
    ) -> Self {
        Self::start_stores(root, disks, authority, witness, "blackout-store")
    }

    pub(super) fn start_stores(
        root: &'a Path,
        disks: [usize; 2],
        authority: Authority,
        witness: Option<String>,
        task: &str,
    ) -> Self {
        let mut stores = disks.map(|i| ChildProcess::start(task, &root.join(i.to_string())));
        let listed = stores.each_mut().map(|child| {
            child.send("127.0.0.1:0");
            child.heard("bound ", STARTED)
        });
        let mut endpoints = listed.to_vec();
        endpoints.extend(witness);
        for child in &mut stores {
            configure(child, &endpoints, &authority, "storage");
        }
        Self {
            root,
            authority,
            listed,
            stores,
        }
    }

    pub(super) fn settled(&mut self) -> usize {
        let deadline = Instant::now() + STARTED;
        loop {
            let (primary, synced) = self.observe();
            if let Some(index) = primary
                && synced
            {
                return index;
            }
            assert!(Instant::now() < deadline, "no common confirmed position");
            std::thread::sleep(timings().beat);
        }
    }

    pub(super) fn restart(&mut self, index: usize) {
        let mut next = ChildProcess::start("blackout-store", &self.root.join(index.to_string()));
        std::mem::swap(&mut self.stores[index], &mut next);
        next.killed();
        let child = &mut self.stores[index];
        child.send(&self.listed[index]);
        assert_eq!(child.heard("bound ", STARTED), self.listed[index]);
        configure(child, &self.listed, &self.authority, "storage");
    }

    pub(super) fn spawn(&self, task: &str) -> ChildProcess {
        let mut worker = ChildProcess::start(task, self.root);
        configure(&mut worker, &self.listed, &self.authority, "node");
        worker
    }

    pub(super) fn connect(&self) -> Arc<dyn XmipStorage> {
        client(&self.listed, &self.authority.identity("node"))
    }

    pub(super) fn blackout(self) {
        for child in self.stores {
            child.killed();
        }
    }
}
