//! A step unit of a loaded module: a Preparation Step's, a Promotion's, a
//! Demotion's, a Transformation's or a Debatch's, opened for a step entry
//! through the table its descriptor names (`include/xmip_module.h` sections
//! 14 and 15; ADR-0066, amendment 2026-10-22; ADR-0075).
//!
//! It ships apart from Xmip as a library a node loads by its path, written
//! in any language that exports the table — Rust through
//! `abi::export_unit!`, C, or .NET published with NativeAOT over
//! `Xmip.Module`. Its module is configured and started once as the node
//! takes it and stopped once the last step opened from it is let go
//! ([`StepModule`]). A step is opened once, as the node starts, with the
//! entry's settings in their transfer form, and called by any thread.
//!
//! What a call is lent is here for both tables: the content, read from
//! wherever the node keeps it a piece at a time ([`Source`]). What a
//! Promote unit hands back is `super::loaded_promotion`'s; what the others
//! write is `super::loaded_content`'s.
#![expect(
    unsafe_code,
    reason = "the step traits are opened through a module's table (header \
              sections 14 and 15), in the runtime's one C boundary folder \
              (ADR-0050)"
)]

use std::ffi::c_void;
use std::io::{self, Read};
use std::sync::Arc;

use abi::Expectation;
use abi::UnitCapability;
use abi::ffi::{ContentVtable, PromoteVtable, Reader, Str, status};
use node::Stage;
use xcore::settings::Given;

use crate::ffi::lifecycle::{self, Started, Undriven};
use crate::ffi::loaded_module::LoadedModule;

/// What a step entry calls a unit as, each crossing as a table of its own
/// kind; a Validate unit crosses as a contract does, and a Work Process's
/// as a flow.
pub const STEPS: [UnitCapability; 5] = [
    UnitCapability::Prepare,
    UnitCapability::Promote,
    UnitCapability::Demote,
    UnitCapability::Transform,
    UnitCapability::Debatch,
];

/// What this host requires of a module offering the step trait
/// `capability` names.
#[must_use]
pub fn expectation(capability: UnitCapability) -> Expectation {
    Expectation::new(capability.word(), 1, 0)
}

type Open = unsafe extern "C" fn(*mut c_void, Str<'_>, Str<'_>, *mut *mut c_void) -> i32;
type Release = unsafe extern "C" fn(*mut c_void, *mut c_void);

/// A loaded step unit's module, started once and shared by every step
/// opened from it: stopped, then destroyed, when the last lets it go.
#[derive(Debug)]
pub struct StepModule(Started);

#[expect(
    clippy::non_send_fields_in_send_ty,
    reason = "a loaded module is not Send of itself; a step module is, by header \
              sections 14 and 15, and this claims that and no more"
)]
// SAFETY: header sections 14 and 15 - a step is called from any thread, many
// at once, between its module's start and its stop: it is started before it
// is shared, and stopped only as the last holder lets it go, with no call in
// flight. The table and the state live until `destroy`, right after it.
unsafe impl Send for StepModule {}
// SAFETY: as above; nothing of it is changed after it starts.
unsafe impl Sync for StepModule {}

impl StepModule {
    /// `module` configured and started (header section 8), to be shared.
    ///
    /// # Errors
    /// As [`Started::start`], which leaves nothing started.
    pub fn started(module: LoadedModule) -> Result<Arc<Self>, String> {
        Started::start(module, "").map(|started| Arc::new(Self(started)))
    }

    /// The module it is.
    #[must_use]
    pub const fn module(&self) -> &LoadedModule {
        self.0.module()
    }

    /// The table of a module answering `capability`, which the caller casts
    /// to that capability's.
    ///
    /// # Errors
    /// A module of another trait, one with no table, or one whose table
    /// disagrees with its descriptor (`lifecycle::head`).
    fn table<T>(&self, answers: impl Fn(&str) -> bool) -> Result<*const T, String> {
        let module = self.module();
        let descriptor = module.descriptor();
        if !answers(&descriptor.module) {
            return Err(format!(
                "{descriptor} answers the '{}' trait, which no step is called as here",
                descriptor.module
            ));
        }
        lifecycle::head(module)?;
        Ok(module.vtable().cast::<T>())
    }

    /// The Promote table (header section 14).
    ///
    /// # Errors
    /// As [`StepModule::table`].
    pub(crate) fn promotes(&self) -> Result<&PromoteVtable, String> {
        let table = self.table(|word| word == UnitCapability::Promote.word())?;
        // SAFETY: the table is the one `descriptor.module` names, checked
        // above, which `head` found and judged, and lives in the library
        // this module holds, which the borrow cannot outlive.
        Ok(unsafe { &*table })
    }

    /// The content table (header section 15).
    ///
    /// # Errors
    /// As [`StepModule::table`].
    pub(crate) fn writes(&self) -> Result<&ContentVtable, String> {
        let table = self.table(|word| {
            word != UnitCapability::Promote.word() && STEPS.iter().any(|step| step.word() == word)
        })?;
        // SAFETY: as `promotes`.
        Ok(unsafe { &*table })
    }
}

/// One step opened of a loaded unit. Released through the unit that opened
/// it — no allocator is shared across the boundary (specification section
/// 4) — before its module may stop.
#[derive(Debug)]
pub(crate) struct Opened {
    module: Arc<StepModule>,
    step: *mut c_void,
    release: Option<Release>,
}

// SAFETY: as `StepModule`: header sections 14 and 15 let any thread call a
// step, and its module is started for as long as this holds it.
unsafe impl Send for Opened {}
// SAFETY: as above; the host changes nothing of an opened step.
unsafe impl Sync for Opened {}

impl Opened {
    /// The unit of `module` opened for one step entry at `stage`, with its
    /// settings `given` as read through the unit's declaration, every
    /// default filled in, by its table's `open`, to be let go by `release`.
    ///
    /// # Errors
    /// A table with no `open`, or the unit's refusal, with why.
    pub(crate) fn of(
        module: Arc<StepModule>,
        (open, release): (Option<Open>, Option<Release>),
        stage: Stage,
        given: &[(String, Given)],
    ) -> Result<Self, String> {
        let loaded = module.module();
        let open = open.ok_or_else(|| Undriven::Missing(loaded.descriptor(), "open"))?;
        let settings = transferred(given).to_string();
        let mut step: *mut c_void = std::ptr::null_mut();
        // SAFETY: the stage's word and `settings` outlive the call and the
        // unit copies what it keeps; `step` is a live local it writes at
        // most once.
        let answer = unsafe {
            open(
                loaded.state(),
                Str::new(stage.name()),
                Str::new(&settings),
                &raw mut step,
            )
        };
        if answer != status::OK || step.is_null() {
            return Err(format!(
                "{} refused the step: status {answer}: {}",
                loaded.descriptor(),
                loaded.last_error()
            ));
        }
        Ok(Self {
            module,
            step,
            release,
        })
    }

    pub(crate) fn module(&self) -> &LoadedModule {
        self.module.module()
    }

    /// The step, as its unit's table is handed it.
    pub(crate) const fn step(&self) -> *mut c_void {
        self.step
    }

    /// What the unit answered `call` with, in words where it refused.
    pub(crate) fn judged(&self, call: &'static str, answer: i32) -> Result<(), String> {
        if answer == status::OK {
            return Ok(());
        }
        Err(Undriven::Answered {
            module: self.module().descriptor(),
            call,
            answer,
            said: self.module().last_error(),
        }
        .into())
    }
}

impl Drop for Opened {
    fn drop(&mut self) {
        if let Some(release) = self.release {
            // SAFETY: `step` came from this module's own `open` and is
            // released exactly once, here, through the unit that opened it.
            unsafe { release(self.module().state(), self.step) };
        }
    }
}

/// A step entry's settings in their transfer form, one JSON object: text
/// as a string, an integer as a number, a boolean as itself, a table as an
/// object of its values (header section 14).
pub(crate) fn transferred(given: &[(String, Given)]) -> serde_json::Value {
    serde_json::Value::Object(
        given
            .iter()
            .map(|(name, value)| (name.clone(), transferred_value(value)))
            .collect(),
    )
}

fn transferred_value(value: &Given) -> serde_json::Value {
    match value {
        Given::Text(text) => serde_json::Value::from(text.as_str()),
        Given::Integer(integer) => serde_json::Value::from(*integer),
        Given::Boolean(boolean) => serde_json::Value::from(*boolean),
        Given::Table(table) => transferred(table),
        // Refused by the unit's declaration before any step opens.
        Given::Other(_) => serde_json::Value::Null,
    }
}

/// The content one call is lent, and why reading it failed, where it did:
/// the node's failure, never the unit's.
pub(crate) struct Source<'a> {
    input: &'a mut dyn Read,
    failed: Option<io::Error>,
}

impl<'a> Source<'a> {
    pub(crate) fn of(input: &'a mut dyn Read) -> Self {
        Self {
            input,
            failed: None,
        }
    }

    /// The reader a unit is lent, for as long as this is borrowed by the
    /// one call it is passed to.
    pub(crate) fn lent(&mut self) -> Reader {
        Reader {
            ctx: std::ptr::from_mut(self).cast(),
            read: Some(read_input),
        }
    }

    pub(crate) fn failure(&mut self) -> Option<io::Error> {
        self.failed.take()
    }
}

/// The host's side of header section 5 over a [`Source`]: bytes written, 0
/// at end of stream, or a negative status.
unsafe extern "C" fn read_input(ctx: *mut c_void, buf: *mut u8, len: usize) -> i64 {
    abi::guarded(i64::from(status::PANIC), || {
        if ctx.is_null() || (buf.is_null() && len > 0) {
            return i64::from(status::INVALID);
        }
        if len == 0 {
            return 0;
        }
        // SAFETY: `ctx` is the `Source` that the call this reader was lent
        // to keeps on its own stack; no other reference to it is live while
        // the unit runs, and the unit keeps the reader past nothing.
        let source = unsafe { &mut *ctx.cast::<Source<'_>>() };
        // SAFETY: `buf` is the module's, writable for `len` bytes for this
        // call; it is given initialized, since a unit may hand memory it
        // never wrote.
        unsafe { std::ptr::write_bytes(buf, 0, len) };
        // SAFETY: as above; the memory is initialized now.
        let room = unsafe { std::slice::from_raw_parts_mut(buf, len) };
        loop {
            match source.input.read(room) {
                Ok(taken) => return i64::try_from(taken).unwrap_or(i64::MAX),
                Err(why) if why.kind() == io::ErrorKind::Interrupted => {}
                Err(why) => {
                    source.failed = Some(why);
                    return i64::from(status::IO);
                }
            }
        }
    })
}
