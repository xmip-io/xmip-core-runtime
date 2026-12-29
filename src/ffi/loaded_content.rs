//! The content traits of a loaded module, driven through their one table
//! (`include/xmip_module.h` section 15; ADR-0066, amendment 2026-10-22):
//! a Preparation Step's, a Demotion's, a Transformation's and a Debatch's
//! unit.
//!
//! The host side of the call: the content and the Message's context lent
//! to the unit, and what it writes taken as it writes it — into the
//! content the node keeps next, or, of a Debatch, into a record for each
//! Message it splits off. A step called this way is the same `Prepare`,
//! `Transform` or `Split` to the node as a linked one, so nothing past here
//! knows which it is.
#![expect(
    unsafe_code,
    reason = "the content traits are called through a module's table (header \
              section 15), in the runtime's one C boundary folder (ADR-0050)"
)]

use std::ffi::c_void;
use std::io::{self, Read, Write};
use std::sync::Arc;

use abi::ffi::{ContentContext, ContentSink, Reader, Slice, Str, status};
use context::MessageContext;
use message::Message;
use node::Stage;
use prepare::{Prepare, PrepareError};
use transform::{Transform, TransformError};
use xcore::settings::Given;

use crate::budget::Ceiling;
use crate::ffi::lent::{lent, lent_text};
use crate::ffi::lifecycle::Undriven;
use crate::ffi::loaded_step::{Opened, Source, StepModule};
use crate::split::{Record, Split};

type Apply = unsafe extern "C" fn(
    *mut c_void,
    *mut c_void,
    *const ContentContext,
    *const Reader,
    *const ContentSink,
) -> i32;

/// One step opened of a loaded unit that writes content.
#[derive(Debug)]
pub struct ContentStep {
    opened: Opened,
    apply: Apply,
}

/// Where what a unit writes goes.
trait Made {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()>;
    /// A Message split off ended: a Debatch's alone.
    fn part(&mut self) -> io::Result<()>;
}

impl ContentStep {
    /// The unit of `module` opened for one step entry at `stage`, with its
    /// settings `given` as read through the unit's declaration, every
    /// default filled in.
    ///
    /// # Errors
    /// A module of another trait, a table that carries no `open` or no
    /// `apply`, or the unit's refusal, with why.
    pub fn open(
        module: Arc<StepModule>,
        stage: Stage,
        given: &[(String, Given)],
    ) -> Result<Self, String> {
        let table = module.writes()?;
        let apply = table
            .apply
            .ok_or_else(|| Undriven::Missing(module.module().descriptor(), "apply"))?;
        let calls = (table.open, table.release);
        Ok(Self {
            opened: Opened::of(module, calls, stage, given)?,
            apply,
        })
    }

    /// One call: `input` read, `context` asked, what the unit makes into
    /// `made`.
    fn apply(
        &self,
        context: Option<&MessageContext>,
        input: &mut dyn Read,
        made: &mut dyn Made,
    ) -> Result<(), String> {
        let mut source = Source::of(input);
        let reader = source.lent();
        let mut asked = Asked {
            context,
            answered: Vec::new(),
        };
        let context = ContentContext {
            ctx: (&raw mut asked).cast(),
            value: Some(answer_value),
        };
        let mut taking = Taking { made, failed: None };
        let sink = ContentSink {
            ctx: (&raw mut taking).cast(),
            write: Some(take_bytes),
            part: Some(take_part),
        };
        // SAFETY: everything lent lives across the call and the unit may
        // keep none of it; the step came from this table's own `open` and is
        // not yet released.
        let answer = unsafe {
            (self.apply)(
                self.opened.module().state(),
                self.opened.step(),
                &raw const context,
                &raw const reader,
                &raw const sink,
            )
        };
        if let Some(why) = source.failure().or(taking.failed) {
            return Err(why.to_string());
        }
        self.opened.judged("apply", answer)
    }
}

/// What a unit asked of the context, each answer kept until its call
/// returns, since the unit borrows it until then.
struct Asked<'a> {
    context: Option<&'a MessageContext>,
    answered: Vec<Box<str>>,
}

unsafe extern "C" fn answer_value(ctx: *mut c_void, property: Str<'_>, out: *mut Str<'_>) -> i32 {
    abi::guarded(status::PANIC, || {
        if ctx.is_null() || out.is_null() {
            return status::INVALID;
        }
        // SAFETY: `ctx` is the `Asked` the one call in flight keeps on its
        // stack.
        let asked = unsafe { &mut *ctx.cast::<Asked<'_>>() };
        // SAFETY: lent for this call, and read within it.
        let property = unsafe { lent_text(property) };
        let held = asked.context.and_then(|context| context.get(&property));
        let Some(value) = held.and_then(xcore::ScalarValue::text) else {
            return status::NOT_FOUND;
        };
        asked.answered.push(value.into());
        let kept = asked.answered.last().map_or("", |kept| &**kept);
        // SAFETY: `out` is the unit's, live for this call; what it is given
        // stays where it is on the heap until `apply` returns.
        unsafe { *out = Str::new(kept) };
        status::OK
    })
}

/// What a unit writes, handed on, and why it was not taken, where it was
/// not.
struct Taking<'a> {
    made: &'a mut dyn Made,
    failed: Option<io::Error>,
}

/// `taken` told to the unit as a status, its failure kept.
fn told(failed: &mut Option<io::Error>, taken: io::Result<()>) -> i32 {
    match taken {
        Ok(()) => status::OK,
        Err(why) => {
            failed.get_or_insert(why);
            status::IO
        }
    }
}

unsafe extern "C" fn take_bytes(ctx: *mut c_void, bytes: Slice<'_>) -> i32 {
    abi::guarded(status::PANIC, || {
        if ctx.is_null() || (bytes.ptr.is_null() && bytes.len > 0) {
            return status::INVALID;
        }
        // SAFETY: `ctx` is the `Taking` the one call in flight keeps on its
        // stack.
        let taking = unsafe { &mut *ctx.cast::<Taking<'_>>() };
        // SAFETY: lent for this call, and handed on within it.
        let bytes = unsafe { lent(bytes) };
        let taken = taking.made.write(bytes);
        told(&mut taking.failed, taken)
    })
}

unsafe extern "C" fn take_part(ctx: *mut c_void) -> i32 {
    abi::guarded(status::PANIC, || {
        if ctx.is_null() {
            return status::INVALID;
        }
        // SAFETY: as `take_bytes`.
        let taking = unsafe { &mut *ctx.cast::<Taking<'_>>() };
        let taken = taking.made.part();
        told(&mut taking.failed, taken)
    })
}

/// Content written on as the unit writes it.
struct Whole<'a>(&'a mut dyn Write);

impl Made for Whole<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all(bytes)
    }

    fn part(&mut self) -> io::Result<()> {
        Err(io::Error::other("only a Debatch splits a Message"))
    }
}

impl Prepare for ContentStep {
    fn prepare(
        &self,
        input: &mut (dyn Read + Send),
        output: &mut dyn Write,
    ) -> Result<(), PrepareError> {
        self.apply(None, input, &mut Whole(output))
            .map_err(PrepareError::new)
    }
}

impl Transform for ContentStep {
    fn transform(
        &self,
        message: &Message,
        input: &mut dyn Read,
        output: &mut dyn Write,
    ) -> Result<(), TransformError> {
        self.apply(Some(message.context()), input, &mut Whole(output))
            .map_err(TransformError::new)
    }
}

/// The Messages a Debatch splits off, held up to a ceiling together.
struct Parts {
    done: Vec<Vec<u8>>,
    open: Vec<u8>,
    left: u64,
}

impl Made for Parts {
    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.left = self
            .left
            .checked_sub(bytes.len() as u64)
            .ok_or_else(|| io::Error::other("the records exceed the Location ceiling"))?;
        self.open.extend_from_slice(bytes);
        Ok(())
    }

    fn part(&mut self) -> io::Result<()> {
        self.done.push(std::mem::take(&mut self.open));
        Ok(())
    }
}

/// One Message split by a loaded Debatch unit. A unit reads the content it
/// is lent, where the node feeds a splitting its bytes; so they are held,
/// up to `ceiling`, and split as they end.
pub struct ContentSplit {
    step: Arc<ContentStep>,
    held: Vec<u8>,
    ceiling: Ceiling,
    over: bool,
}

impl std::fmt::Debug for ContentSplit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ContentSplit")
            .field("step", &self.step)
            .field("held", &self.held.len())
            .finish_non_exhaustive()
    }
}

impl ContentSplit {
    /// A splitting by `step` of a Message of at most `ceiling`.
    #[must_use]
    pub const fn of(step: Arc<ContentStep>, ceiling: Ceiling) -> Self {
        Self {
            step,
            held: Vec::new(),
            ceiling,
            over: false,
        }
    }

    fn split(&self) -> Result<Vec<Vec<u8>>, String> {
        let mut parts = Parts {
            done: Vec::new(),
            open: Vec::new(),
            left: self.ceiling.bytes(),
        };
        self.step
            .apply(None, &mut self.held.as_slice(), &mut parts)?;
        if !parts.open.is_empty() {
            return Err("the Debatch unit left its last record unended".to_string());
        }
        Ok(parts.done)
    }
}

impl Split for ContentSplit {
    fn feed(&mut self, chunk: &[u8], _: &mut Vec<Record>) {
        let whole = self.held.len().saturating_add(chunk.len());
        if self.over || whole as u64 > self.ceiling.bytes() {
            self.over = true;
            self.held = Vec::new();
        } else {
            self.held.extend_from_slice(chunk);
        }
    }

    fn end(&mut self, records: &mut Vec<Record>) {
        let split = if self.over {
            Err("the Message exceeds what a loaded Debatch unit is given whole".to_string())
        } else {
            self.split()
        };
        match split {
            Ok(parts) => records.extend(parts.into_iter().map(|bytes| {
                if bytes.is_empty() {
                    Record::Refused("empty record".into())
                } else {
                    Record::Part(bytes)
                }
            })),
            Err(why) => records.push(Record::Refused(why)),
        }
        self.held = Vec::new();
    }
}

#[cfg(test)]
mod tests;
