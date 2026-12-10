//! The host table a module is created with, `XmipHost`: header section 6.
//! A module gets no allocator, no thread pool, no clock and no
//! configuration store, and may call the three callbacks here at any time
//! between create and destroy. The table is boxed and kept by the
//! [`LoadedModule`](crate::ffi::loaded_module::LoadedModule) it was handed
//! to, so it outlives the module, as header section 7 requires.
//!
//! Every callback runs its body through `abi::guarded`, the boundary's one
//! guard: unwinding crosses in neither direction (ADR-0012 clause 8;
//! specification section 6).
#![expect(
    unsafe_code,
    reason = "the callbacks a module calls back into the host through \
              (header section 6), in the runtime's one C boundary folder \
              (ADR-0050)"
)]

use std::borrow::Cow;
use std::ffi::c_void;
use std::sync::{Arc, Mutex};

use abi::XMIP_ABI_VERSION;
use abi::ffi::{Host, Str};
use xcore::lock::Locked;

use crate::ffi::lent::lent_text;

/// The lines a module logs while a probe holds it, each as
/// `[<level>] <target>: <message>`, which the probe shows. A node hands its
/// modules none: their lines are discarded, honestly, until routing them
/// into `xmip-core-observe` is built. Each line is pushed whole, so a lock
/// a pushing thread panicked under still holds whole lines.
pub(crate) type Heard = Arc<Mutex<Vec<String>>>;

/// The table, its `ctx` lending `heard` where one is given; what it answers
/// is `'static`. Its holder boxes it, so its address stays put for as long
/// as the module may call it.
pub(crate) fn host_table(heard: Option<&Heard>) -> Host<'static> {
    Host {
        abi_version: XMIP_ABI_VERSION,
        ctx: heard.map_or(std::ptr::null_mut(), |heard| {
            Arc::as_ptr(heard).cast_mut().cast()
        }),
        log: Some(log),
        cancelled: Some(never_cancelled),
        journey_id: Some(no_journey),
    }
}

/// The one log callback: the line into the [`Heard`] `ctx` points at, or
/// nowhere where `ctx` is null — a null function pointer is not the way to
/// say so, since a module is entitled to call what the table carries.
unsafe extern "C" fn log(ctx: *mut c_void, level: i32, target: Str<'_>, message: Str<'_>) {
    abi::guarded((), || {
        if ctx.is_null() {
            return;
        }

        // SAFETY: a non-null `ctx` is the `Mutex` inside the `Heard` whose
        // clone the `LoadedModule` holding this table keeps, so it lives
        // until after `destroy`; a module calls this only between create
        // and destroy (header section 6).
        let heard = unsafe { &*ctx.cast_const().cast::<Mutex<Vec<String>>>() };
        // SAFETY: the module lends it for this call (header section 2), and
        // the line is written before it returns.
        let target = unsafe { lent_text(target) };
        // SAFETY: as `target`.
        let message = unsafe { lent_text(message) };
        let line = format!("[{}] {target}: {message}", level_word(level));
        heard.locked().push(line);
    });
}

/// Header section 6's level, as the line says it: its name, or its number
/// where the header names none.
fn level_word(level: i32) -> Cow<'static, str> {
    match level {
        1 => "Error".into(),
        2 => "Warn".into(),
        3 => "Info".into(),
        4 => "Debug".into(),
        5 => "Trace".into(),
        other => other.to_string().into(),
    }
}

/// Nothing this host asks a module to do today is cancellable, so the answer
/// is always no.
unsafe extern "C" fn never_cancelled(_ctx: *mut c_void) -> i32 {
    abi::guarded(0, || 0)
}

/// Empty, which header section 6 makes the right answer for a module running
/// outside a journey — and a module loaded to be verified is.
unsafe extern "C" fn no_journey(_ctx: *mut c_void) -> Str<'static> {
    abi::guarded(Str::empty(), Str::empty)
}
