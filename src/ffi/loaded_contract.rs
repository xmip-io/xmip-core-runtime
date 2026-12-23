//! The contract trait of a loaded module, driven through its table.
//!
//! ADR-0042: a contract holds well-formedness always, and conformance when a
//! descriptor names one. Header section 12 is that trait as four functions
//! over an opaque contract handle, and this is the host side of them —
//! selecting the table by `descriptor.module`, binding a descriptor,
//! streaming bytes in through a `XmipReader` the host supplies, and copying
//! out diagnostics the module lends only until its next call.
//!
//! The second of the two files in this crate that cross the boundary inward;
//! `loaded_module.rs` opens and holds, this one asks. Every `unsafe` block
//! below names the invariant that makes it sound, for the same reasons that
//! file gives.
#![expect(
    unsafe_code,
    reason = "the contract trait is called through a module's table (header \
              section 12), in the runtime's one C boundary folder (ADR-0050)"
)]

use std::ffi::c_void;

use abi::ffi::{ContractVtable, Diagnostic, Reader, Str, status};
use abi::{Expectation, ModuleDescriptor};
use codec::cursor::Cursor;

use crate::ffi::lent::{lent_text, read_str};
use crate::ffi::lifecycle::{self, Lifecycle};
use crate::ffi::loaded_module::LoadedModule;

/// The trait this file drives, as `descriptor.module` spells it (ADR-0011).
pub const CONTRACT: &str = "contract";

/// What this host requires of a module offering the contract trait: the
/// trait version the table below was written against (ADR-0012 clause 6).
#[must_use]
pub fn expectation() -> Expectation {
    Expectation::new(CONTRACT, 1, 0)
}

/// What a contract said about one stream, copied out of the module.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verdict {
    pub status: i32,
    pub diagnostics: Vec<String>,
}

impl Verdict {
    /// `XMIP_OK` with nothing to report is the only answer that means the
    /// stream held. Header section 12: a valid stream returns `XMIP_OK` with
    /// `out_len` 0.
    #[must_use]
    pub fn held(&self) -> bool {
        self.status == status::OK && self.diagnostics.is_empty()
    }
}

/// The contract table of one loaded module, borrowed for as long as the
/// module is held.
#[derive(Debug)]
pub struct LoadedContract<'a> {
    module: &'a LoadedModule,
    table: &'a ContractVtable,
}

impl<'a> LoadedContract<'a> {
    /// Select this module's contract table, by the name in its descriptor.
    ///
    /// # Errors
    ///
    /// A module that answers another trait, or one with no table or whose
    /// table disagrees with its descriptor (`lifecycle::head`).
    pub fn of(module: &'a LoadedModule) -> Result<Self, String> {
        let descriptor = module.descriptor();

        if descriptor.module != CONTRACT {
            return Err(format!(
                "{descriptor} answers the '{}' trait, and only '{CONTRACT}' \
                 can be driven from here",
                descriptor.module
            ));
        }

        lifecycle::head(module)?;

        // SAFETY: header section 7 — the table is the one named by
        // `descriptor.module`, and that name has just been checked; `head`
        // found it there and judged its head. The table lives inside the
        // library until `destroy`, which this borrow cannot outlive because
        // `module` owns both.
        let table = unsafe { &*module.vtable().cast::<ContractVtable>() };

        Ok(Self { module, table })
    }

    fn descriptor(&self) -> &ModuleDescriptor {
        self.module.descriptor()
    }

    /// Header section 8: `configure` once, before `start`, then `start`
    /// and `stop`.
    #[must_use]
    pub const fn lifecycle(&self) -> Lifecycle<'a> {
        Lifecycle::of(self.module, &self.table.header)
    }

    /// Bind a contract descriptor — a schema document, a profile URL, a
    /// message type — in the standard's own terms. The module interprets it.
    ///
    /// # Errors
    ///
    /// A table with no `load`, or the module's own status.
    pub fn bind(&self, descriptor: &str) -> Result<BoundContract<'_>, String> {
        let load = self
            .table
            .load
            .ok_or_else(|| format!("{} carries no load", self.descriptor()))?;
        let named = Str::new(descriptor);
        let mut contract: *mut c_void = std::ptr::null_mut();

        // SAFETY: `descriptor` outlives the call and the module copies what
        // it keeps. `contract` is a live local the module writes at most once.
        let answer = unsafe { load(self.module.state(), named, &raw mut contract) };

        if answer != status::OK || contract.is_null() {
            return Err(format!(
                "{} would not bind '{descriptor}': status {answer}",
                self.descriptor()
            ));
        }

        Ok(BoundContract {
            of: self,
            handle: contract,
        })
    }
}

/// The host's side of header section 5, reading the content through the
/// estate's one byte cursor (`codec::cursor`). Returns bytes written, 0 at
/// end of stream, or a negative status; a short read is not end of stream.
/// Every table the host hands content to reads it through here.
pub(crate) unsafe extern "C" fn read_source(ctx: *mut c_void, buf: *mut u8, len: usize) -> i64 {
    // SAFETY: the module's contract is this callback's, passed on whole.
    abi::guarded(i64::from(status::PANIC), || unsafe {
        source_read(ctx, buf, len)
    })
}

/// [`read_source`] within its guard.
unsafe fn source_read(ctx: *mut c_void, buf: *mut u8, len: usize) -> i64 {
    if ctx.is_null() || (buf.is_null() && len > 0) {
        return i64::from(status::INVALID);
    }

    // SAFETY: `ctx` is the `Cursor` that its caller — `validate` below, or a
    // Promote step's `promote` — keeps on its own stack across the one call
    // it passes this reader to; the module may not
    // keep the reader past that call, so nothing else can be behind this
    // pointer. `buf` is the module's, writable for `len` bytes for this call.
    let source = unsafe { &mut *ctx.cast::<Cursor<'_>>() };
    let Ok(taken) = source.take(source.remaining().len().min(len)) else {
        return i64::from(status::INVALID);
    };

    // SAFETY: `taken.len()` bytes exist in both, and the two cannot overlap
    // — one is the host's slice, the other the module's buffer.
    unsafe { std::ptr::copy_nonoverlapping(taken.as_ptr(), buf, taken.len()) };

    i64::try_from(taken.len()).unwrap_or(i64::MAX)
}

/// One bound contract. Released through the module that produced it — an
/// opaque handle is meaningless to anyone else, and no allocator is shared
/// across the boundary (specification section 4).
#[derive(Debug)]
pub struct BoundContract<'a> {
    of: &'a LoadedContract<'a>,
    handle: *mut c_void,
}

impl BoundContract<'_> {
    /// Judge `content` against this contract. Diagnostics come back copied,
    /// because the module lends them only until its next call.
    ///
    /// # Errors
    ///
    /// A table with no `validate`.
    pub fn validate(&self, content: &[u8]) -> Result<Verdict, String> {
        let validate = self
            .of
            .table
            .validate
            .ok_or_else(|| format!("{} carries no validate", self.of.descriptor()))?;
        let mut source = Cursor::new(content);
        let reader = Reader {
            ctx: (&raw mut source).cast(),
            read: Some(read_source),
        };
        let mut out: *const Diagnostic<'_> = std::ptr::null();
        let mut count: usize = 0;

        // SAFETY: `source` and `reader` live across the call and the module
        // may keep neither. `out` and `count` are live locals it writes. What
        // `out` points at is the module's, lent until its next call on this
        // instance, which is why it is copied before anything else is asked.
        let answer = unsafe {
            validate(
                self.of.module.state(),
                self.handle,
                &raw const reader,
                &raw mut out,
                &raw mut count,
            )
        };

        Ok(Verdict {
            status: answer,
            diagnostics: read_diagnostics(out, count),
        })
    }

    /// What the contract already determines about `key`, so an artifact does
    /// not have to restate it — or `None` where the standard implies nothing.
    #[must_use]
    pub fn implies(&self, key: &str) -> Option<String> {
        let implies = self.of.table.implies?;
        let asked = Str::new(key);
        let mut answer = Str::empty();

        // SAFETY: `key` outlives the call; `answer` is a live local. What
        // comes back is lent until the module's next call and copied here.
        let told = unsafe { implies(self.of.module.state(), self.handle, asked, &raw mut answer) };

        // SAFETY: what the module wrote into `answer`, lent until its next
        // call on this instance, and copied before any.
        (told == status::OK).then(|| unsafe { read_str(answer) })
    }
}

impl Drop for BoundContract<'_> {
    fn drop(&mut self) {
        if let Some(release) = self.of.table.release {
            // SAFETY: `handle` came from this table's own `load` and is
            // released exactly once, here, through the module that produced
            // it — never freed by the host, which shares no allocator with it.
            unsafe { release(self.of.module.state(), self.handle) };
        }
    }
}

/// Copy a borrowed diagnostic run out of the module before its next call.
fn read_diagnostics(first: *const Diagnostic<'_>, count: usize) -> Vec<String> {
    if first.is_null() || count == 0 {
        return Vec::new();
    }

    // SAFETY: the module wrote `first` and `count` in the call that has just
    // returned, and lends the run until its next call on this instance. It is
    // read and copied here, before any other call is made.
    let run = unsafe { std::slice::from_raw_parts(first, count) };

    run.iter()
        .map(|found| {
            // SAFETY: each is lent with the run, until the next call.
            let location = unsafe { lent_text(found.location) };
            // SAFETY: as `location`.
            let message = unsafe { lent_text(found.message) };

            if location.is_empty() {
                format!("[{}] {message}", found.code)
            } else {
                format!("[{}] {location}: {message}", found.code)
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;
    use std::path::PathBuf;

    /// Where the real module is. `XMIP_MODULE_LIBRARY` first; else where
    /// cargo built `test/core/module` in this build directory, found above
    /// the test program (`file::built`, the estate's one rule).
    ///
    /// Not skipped when neither is there. A proof that quietly passes because
    /// nothing was built is the failure ADR-0057 exists to stop, so the
    /// refusal names what to build and which variable to set.
    fn contract_library() -> PathBuf {
        if let Ok(told) = std::env::var("XMIP_MODULE_LIBRARY")
            && !told.trim().is_empty()
        {
            return PathBuf::from(told);
        }

        let name = if cfg!(target_os = "windows") {
            "xmip_core_test_module.dll"
        } else if cfg!(target_os = "macos") {
            "libxmip_core_test_module.dylib"
        } else {
            "libxmip_core_test_module.so"
        };

        file::built::found(name).unwrap_or_else(|| PathBuf::from(name))
    }

    fn open() -> LoadedModule {
        let library = contract_library();

        assert_matches!(
            library.try_exists(),
            Ok(true),
            "no module library at {}. Build one — cargo build in \
             test/core/module — or set XMIP_MODULE_LIBRARY to \
             a conforming contract module.",
            library.display()
        );

        LoadedModule::open(&library, &Expectation::new(CONTRACT, 1, 0))
            .expect("the host takes a core contract module at trait 1.0")
    }

    #[test]
    fn a_real_module_opens_and_says_what_it_is() {
        let module = open();
        let descriptor = module.descriptor();

        assert_eq!(descriptor.abi_version, 1);
        assert_eq!(descriptor.provider, "core");
        assert_eq!(descriptor.module, CONTRACT);
        assert_eq!((descriptor.trait_major, descriptor.trait_minor), (1, 0));
        assert!(!descriptor.standard.is_empty(), "a technology names one");
        assert_eq!(module.last_error(), "");
    }

    #[test]
    fn the_capability_that_did_not_ask_for_it_refuses_it_naming_the_field() {
        let library = contract_library();

        assert_matches!(
            library.try_exists(),
            Ok(true),
            "build the module first: {}",
            library.display()
        );

        let refusal = LoadedModule::open(&library, &Expectation::new("transport", 1, 0))
            .expect_err("a contract module is not a transport");

        assert!(refusal.contains("descriptor.module"), "got: {refusal}");
        assert!(refusal.contains("'contract' trait"), "got: {refusal}");
        assert!(
            refusal.contains("'transport' is loading it"),
            "got: {refusal}"
        );
    }

    #[test]
    fn a_trait_generation_apart_is_refused_naming_trait_major() {
        let library = contract_library();

        assert_matches!(
            library.try_exists(),
            Ok(true),
            "build the module first: {}",
            library.display()
        );

        let refusal = LoadedModule::open(&library, &Expectation::new(CONTRACT, 2, 0))
            .expect_err("trait_major must be equal");

        assert!(refusal.contains("trait_major 1"), "got: {refusal}");
        assert!(refusal.contains("speaks 2"), "got: {refusal}");
    }

    #[test]
    fn content_is_validated_through_the_loaded_table() {
        let module = open();
        let contract = LoadedContract::of(&module).expect("the contract table");

        let lifecycle = contract.lifecycle();
        lifecycle
            .configure("unrecognized-key = true")
            .expect("configure");
        lifecycle.start().expect("start");

        let bound = contract.bind("any").expect("a descriptor binds");
        let verdict = bound.validate(b"xmip round-trip").expect("validate");

        assert!(verdict.held(), "got: {verdict:?}");
        assert_eq!(verdict.status, status::OK);
        assert_eq!(verdict.diagnostics, [] as [String; 0]);

        // Two full reads and a short final chunk in the C example.
        let content = vec![b'x'; 2 * 8192 + 1];
        assert!(bound.validate(&content).expect("multi-read input").held());

        assert_eq!(bound.implies("descriptor").as_deref(), Some("any"));
        assert_eq!(bound.implies("nothing-it-determines"), None);

        drop(bound);
        lifecycle.stop().expect("stop");
        assert_eq!(module.last_error(), "");
    }

    #[test]
    fn an_empty_stream_is_read_to_its_end_like_any_other() {
        let module = open();
        let contract = LoadedContract::of(&module).expect("the contract table");

        contract.lifecycle().configure("").expect("configure");
        contract.lifecycle().start().expect("start");

        let bound = contract.bind("any").expect("a descriptor binds");

        assert!(bound.validate(b"").expect("validate").held());
    }
}
