//! One ordered delivery queue per declared node. The keeper serializes
//! callbacks. Wakes coalesce while a previous callback is queued.
//!
//! What could not be delivered stays in Xmip Storage and waits for what
//! refused it to tell: the program's sink, that it kept a record
//! ([`ProgramAudit::once_kept`]); a Storage that did not answer, that it
//! answers a watch again ([`Delivery::answers`]); a Storage that answered
//! with a failure, that it took another turn, which wakes the delivery as
//! every turn does. Nothing asks again on a timer.
use persist::PersistError;
use persist::storage::XmipStorage;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use xaudit::program_audit::ProgramAudit;

pub(super) struct Delivery {
    audit: ProgramAudit,
    storage: Arc<dyn XmipStorage>,
    location: String,
    queued: AtomicBool,
    uncertain: AtomicBool,
    /// Whether it waits for a Storage that did not answer.
    unanswered: AtomicBool,
    /// Whether it waits for the sink to keep a record.
    unkept: AtomicBool,
}

/// What a delivery stopped at.
enum Stopped {
    Storage(PersistError),
    /// The sink, which had kept so many records before it was asked.
    Sink(u64, String),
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
            unanswered: AtomicBool::new(false),
            unkept: AtomicBool::new(false),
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

    /// Xmip Storage answered a watch of the node's: what waits for that is
    /// delivered now.
    pub(super) fn answers(self: &Arc<Self>) {
        if self.unanswered.load(Ordering::Acquire) && self.unanswered.swap(false, Ordering::AcqRel)
        {
            self.wake();
        }
    }

    fn run(self: &Arc<Self>) {
        self.queued.store(false, Ordering::Release);
        let Err(stopped) = self.drain() else { return };
        self.uncertain.store(true, Ordering::Release);
        let why = match stopped {
            Stopped::Storage(why) => {
                if why.is_unanswered() {
                    self.unanswered.store(true, Ordering::Release);
                }
                why.to_string()
            }
            Stopped::Sink(kept, why) => {
                self.once_kept(kept);
                why
            }
        };
        xcore::told::told(Err::<(), _>(why), "Work Process Audit delivery pending");
    }

    /// Woken once the sink keeps a record beyond the `kept` it had.
    fn once_kept(self: &Arc<Self>, kept: u64) {
        if self.unkept.swap(true, Ordering::AcqRel) {
            return;
        }
        let waiting = Arc::downgrade(self);
        self.audit.once_kept(kept, move || {
            if let Some(delivery) = waiting.upgrade() {
                delivery.unkept.store(false, Ordering::Release);
                delivery.wake();
            }
        });
    }

    fn drain(self: &Arc<Self>) -> Result<(), Stopped> {
        let next = |delivered| {
            self.storage
                .turn_summary(&self.location, delivered)
                .map_err(Stopped::Storage)
        };
        let mut delivered = None;
        // Yield regularly so a recovery backlog cannot monopolise Audit.
        for _ in 0..32 {
            let row = next(delivered)?;
            let uncertain = self.uncertain.swap(false, Ordering::AcqRel);
            let Some(row) = row else { return Ok(()) };
            let kept = self.audit.kept();
            let refused = |why: String| Stopped::Sink(kept, why);
            let (id, body) = row
                .split_first_chunk::<16>()
                .ok_or_else(|| refused("short Audit delivery".to_string()))?;
            let id = u128::from_be_bytes(*id);
            self.audit
                .deliver_summary(id, body, uncertain)
                .map_err(|why| refused(why.to_string()))?;
            delivered = Some(id);
        }
        if next(delivered)?.is_some() {
            self.wake();
        }
        Ok(())
    }
}
