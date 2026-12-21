//! Select which eligible executors may ask Storage for new claims.
//! A membership observation is never authority to complete work. Only
//! Storage can grant, renew or fence the individual Journey claim.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use configure::{ServiceConfiguration, binding::ApplicationBinding};
use persist::storage::MemberRecord;
use xcore::lock::Locked;

use crate::running::publication::location;

#[derive(Debug, Default)]
struct Gate {
    preferred: Vec<String>,
    enabled: AtomicBool,
}

type Gates = BTreeMap<String, Gate>;

#[derive(Debug)]
pub(crate) struct Preference {
    pub(super) interval: Duration,
    sends: Gates,
    work: Gates,
    // Receipt time is local and monotonic. Never compare server wall clocks.
    seen: Mutex<BTreeMap<String, (u128, u64, Instant)>>,
}

impl Preference {
    pub(crate) fn for_node(
        service: &ServiceConfiguration,
        bindings: &[ApplicationBinding],
        priorities: &BTreeMap<String, u32>,
        scan: Duration,
    ) -> Option<Arc<Self>> {
        if priorities.is_empty() {
            return None;
        }
        let mut policy = Self {
            interval: scan.max(Duration::from_secs(1)),
            sends: Gates::new(),
            work: Gates::new(),
            seen: Mutex::default(),
        };
        let priority = |node: &str| priorities.get(node).copied().unwrap_or_default();
        let own = &service.node_name;
        let mut competing = false;
        for binding in bindings {
            let mut add = |gates: &mut Gates, name: &str, nodes: Vec<&str>| {
                if !nodes.contains(&own.as_str())
                    || !nodes.iter().any(|n| priority(n) != priority(own))
                {
                    return;
                }
                competing = true;
                let gate = gates.entry(name.to_owned()).or_default();
                for node in nodes {
                    if priority(node) > priority(own) {
                        gate.preferred.push(location(&service.cluster_name, node));
                    }
                }
            };
            for port in &binding.send_ports {
                if port.node == *own {
                    add(
                        &mut policy.sends,
                        &port.location.name,
                        binding
                            .send_ports
                            .iter()
                            .filter(|p| p.location.name == port.location.name && p.location.start)
                            .map(|p| p.node.as_str())
                            .collect(),
                    );
                }
            }
            for work in &binding.work_processes {
                if work.node == *own {
                    add(
                        &mut policy.work,
                        &work.name,
                        binding
                            .work_processes
                            .iter()
                            .filter(|p| p.name == work.name)
                            .map(|p| p.node.as_str())
                            .collect(),
                    );
                }
            }
        }
        competing.then(|| Arc::new(policy))
    }

    fn gates(&self) -> impl Iterator<Item = &Gate> {
        self.sends.values().chain(self.work.values())
    }

    pub(super) fn unavailable(&self) {
        for gate in self.gates() {
            gate.enabled.store(false, Ordering::Release);
        }
    }

    pub(super) fn observe(&self, own: &MemberRecord, members: &[MemberRecord], now: Instant) {
        let current = |row: &MemberRecord| {
            row.latest && row.runs() && row.save == own.save && row.serial == own.serial
        };
        if !members
            .iter()
            .any(|row| row.node == own.node && row.process == own.process && current(row))
        {
            self.unavailable();
            return;
        }
        let mut seen = self.seen.locked();
        let mut latest = BTreeMap::new();
        for row in members.iter().filter(|row| current(row)) {
            let entry = seen
                .get(&row.node)
                .copied()
                .filter(|entry| entry.0 == row.process && entry.1 >= row.written)
                .unwrap_or((row.process, row.written, now));
            latest.insert(row.node.clone(), entry);
        }
        *seen = latest;
        for gate in self.gates() {
            let higher = gate.preferred.iter().any(|name| {
                seen.get(name).is_some_and(|entry| {
                    now.saturating_duration_since(entry.2) < self.interval.saturating_mul(3)
                })
            });
            gate.enabled.store(!higher, Ordering::Release);
        }
        drop(seen);
    }

    pub(crate) fn sends(&self, name: &str) -> bool {
        self.sends
            .get(name)
            .is_none_or(|gate| gate.enabled.load(Ordering::Acquire))
    }

    pub(crate) fn processes(&self, name: &str) -> bool {
        self.work
            .get(name)
            .is_none_or(|gate| gate.enabled.load(Ordering::Acquire))
    }
}
