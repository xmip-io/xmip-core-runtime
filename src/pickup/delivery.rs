//! One ordered delivery queue per declared node. The keeper serializes
//! callbacks. Wakes coalesce while a previous callback is queued.
use persist::storage::XmipStorage;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use xaudit::program_audit::ProgramAudit;

pub(super) struct Delivery {
    audit: ProgramAudit,
    storage: Arc<dyn XmipStorage>,
    location: String,
    queued: AtomicBool,
    uncertain: AtomicBool,
}

impl Delivery {
    pub(super) fn open(
        storage: &Arc<dyn XmipStorage>,
        audit: Option<&ProgramAudit>,
    ) -> Option<Arc<Self>> {
        let audit = audit?;
        let delivery = Arc::new(Self {
            location: audit.location()?.to_owned(),
            audit: audit.clone(),
            storage: Arc::clone(storage),
            queued: AtomicBool::new(false),
            uncertain: AtomicBool::new(true),
        });
        delivery.wake();
        Some(delivery)
    }

    pub(super) fn wake(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            let delivery = Arc::clone(self);
            xaudit::keeper::later(move || delivery.run());
        }
    }

    fn run(self: &Arc<Self>) {
        self.queued.store(false, Ordering::Release);
        if let Err(why) = self.drain() {
            self.uncertain.store(true, Ordering::Release);
            xcore::told::told(Err::<(), _>(why), "Work Process Audit delivery pending");
            if !self.queued.swap(true, Ordering::AcqRel) {
                let weak = Arc::downgrade(self);
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_secs(5));
                    if let Some(delivery) = weak.upgrade() {
                        delivery.queued.store(false, Ordering::Release);
                        delivery.wake();
                    }
                });
            }
        }
    }

    fn drain(self: &Arc<Self>) -> Result<(), String> {
        let mut delivered = None;
        // Yield regularly so a recovery backlog cannot monopolise Audit.
        for _ in 0..32 {
            let row = self
                .storage
                .turn_summary(&self.location, delivered)
                .map_err(|why| why.to_string())?;
            let uncertain = self.uncertain.swap(false, Ordering::AcqRel);
            let Some(row) = row else { return Ok(()) };
            let (id, body) = row
                .split_first_chunk::<16>()
                .ok_or("short Audit delivery")?;
            let id = u128::from_be_bytes(*id);
            self.audit
                .deliver_summary(id, body, uncertain)
                .map_err(|why| why.to_string())?;
            delivered = Some(id);
        }
        if self
            .storage
            .turn_summary(&self.location, delivered)
            .map_err(|why| why.to_string())?
            .is_some()
        {
            self.wake();
        }
        Ok(())
    }
}
