//! A module the host has opened: the library, one instance, and what it says
//! about itself.
//!
//! ADR-0057 clause 1 splits two purchases the estate had been calling by one
//! word. A trait table is a promise; this is the other half — the host
//! opening a shared library, resolving `xmip_create_module_v1`, calling it
//! with a `XmipHost`, checking the descriptor, holding the instance and
//! destroying it on the way down. Written against creation wave one, where
//! the table is already paid for, which is that record's clause 8 step 2.
//!
//! ADR-0025 clause 3 is what this makes real: a delayed Module is loaded on
//! the first call that needs it. A node opens every Module its configuration
//! starts through here, once, as it starts (`library.rs`, startup phase 6),
//! and the descriptor the module filled is judged by `abi::accepts`, the one
//! compatibility rule, beside the descriptor's own, and its table's head
//! against it (`lifecycle::head`), whatever the trait. A surface's probe of a
//! library opens it through here too (`probed.rs`; ADR-0012, amendment
//! 2026-11-17), so what a node would take and what a probe says are one
//! opening and one judgment.
//!
//! What a loaded module is then *asked* is the trait's subject and lives with
//! the trait: `loaded_contract.rs` for creation wave one's contract table;
//! its lifecycle is every trait's alike, `lifecycle.rs`.
//!
//! **This file, the table it hands a module (`host_table.rs`) and the
//! traits' tables (`loaded_contract.rs`, `loaded_work_process.rs`) are the
//! runtime's only crossings of the module boundary**, all in `ffi/`, the one
//! folder of the runtime that may hold unsafe code (ADR-0050, refined
//! 2026-09-25); the boundary that faces the other way, a surface handing a
//! process a pointer, is xmip-core-operate's (ADR-0050, amendment
//! 2026-11-16). Here the process is the host and the pointer comes out of
//! somebody else's library, so every block below says which invariant makes
//! it sound — where the pointer came from, how long it is good for, and who
//! frees it. Specification section 4 is the rule all three answers serve:
//! whoever allocates, releases, and no allocator is shared across the
//! boundary.
//!
//! Unwinding crosses in neither direction (ADR-0012 clause 8; specification
//! section 6). Rust aborts the whole process where a panic reaches an
//! `extern "C"` frame, and the process is a node or a surface's host, so
//! every callback this host hands a module (`host_table.rs`) runs its body
//! through `abi::guarded`, the boundary's one guard, and answers a panic in
//! words its type has.
#![expect(
    unsafe_code,
    reason = "the loader opens a module's library and calls through its table \
              (ADR-0057), in the runtime's one C boundary folder (ADR-0050)"
)]

use std::borrow::Cow;
#[cfg(feature = "dynamic-loading")]
use std::ffi::c_void;
use std::path::{Path, PathBuf};

use abi::ffi::{CreateModuleFn, Host, Module, Slice, Str, status};
#[cfg(feature = "dynamic-loading")]
use abi::{Expectation, accepts};
use abi::{ModuleDescriptor, XMIP_ENTRYPOINT};
use libloading::Library;

use crate::ffi::host_table::{Heard, host_table};

// ----------------------------------------------------------------------
// Reading what the module lent us.
// ----------------------------------------------------------------------

/// The bytes a module lent in `slice`, for as long as it lends them: the
/// runtime's one reading of a borrowed range, empty for `{ NULL, 0 }`.
///
/// # Safety
///
/// `slice` is what a module lent across the boundary, or the host's own:
/// `ptr..ptr + len` readable and unchanged for `'a`, which header section 2
/// promises for the call it arrived in.
pub(crate) unsafe fn lent(slice: Slice<'_>) -> &[u8] {
    if slice.ptr.is_null() || slice.len == 0 {
        return &[];
    }
    // SAFETY: the caller's promise, above.
    unsafe { std::slice::from_raw_parts(slice.ptr, slice.len) }
}

/// The text a module lent in `text`, for as long as it lends it. Lossy
/// rather than check-and-refuse: a name that is not UTF-8 is refused by the
/// compatibility rule anyway, and mangling it into the refusal beats refusing
/// to print the name at all.
///
/// # Safety
///
/// As [`lent`].
pub(crate) unsafe fn lent_text(text: Str<'_>) -> Cow<'_, str> {
    // SAFETY: the caller's promise, which is `lent`'s.
    String::from_utf8_lossy(unsafe { lent(text.as_slice()) })
}

/// Copy a borrowed `XmipStr` into the host's own memory.
///
/// Specification section 4: anything passed across is borrowed for the
/// duration of one call, so a host that needs it longer copies it. Every
/// string this crate keeps out of a module is copied here, at the call it
/// arrived in, which is what lets a [`LoadedModule`] outlive any single call
/// and what makes unloading sound at the end — no borrowed pointer into the
/// library is still held when it closes.
///
/// # Safety
///
/// As [`lent`].
pub(crate) unsafe fn read_str(text: Str<'_>) -> String {
    // SAFETY: the caller's promise, which is `lent`'s.
    unsafe { lent_text(text) }.into_owned()
}

fn read_descriptor(module: &Module<'_>) -> ModuleDescriptor {
    let wire = &module.descriptor;
    // SAFETY: the names are fields of the struct the module filled during
    // the entrypoint's call, which has just returned; the header lends them
    // for the instance's life, and each is copied here.
    let name = |text| unsafe { read_str(text) };

    ModuleDescriptor {
        abi_version: wire.abi_version,
        provider: name(wire.provider),
        module: name(wire.module),
        standard: name(wire.standard),
        trait_major: wire.trait_major,
        trait_minor: wire.trait_minor,
        module_major: wire.module_major,
        module_minor: wire.module_minor,
        module_patch: wire.module_patch,
    }
}

// ----------------------------------------------------------------------
// Opening.
// ----------------------------------------------------------------------

cfg_select! {
    windows => {
        /// Specification section 3: load by absolute path, privately, never
        /// by name. On Windows that is `LoadLibraryExW` with
        /// `LOAD_WITH_ALTERED_SEARCH_PATH`, which `libloading`'s portable
        /// constructor does *not* pass, so this asks for it by name.
        /// Everywhere else it is `dlopen` with `RTLD_LOCAL`, which the portable
        /// constructor does pass — two modules may legitimately carry the same
        /// symbol, and a global namespace makes the second bind to the first
        /// one's copy.
        fn open_library(path: &Path) -> Result<Library, libloading::Error> {
            use libloading::os::windows::{LOAD_WITH_ALTERED_SEARCH_PATH, Library as Windows};

            // SAFETY: opening a library runs its initializers, which is
            // arbitrary code — the host trusts it by naming the path and
            // nothing else here assumes otherwise. The handle is owned by the
            // returned `Library` and closed by its `Drop`, after this file's
            // `Drop` has destroyed the instance.
            unsafe { Windows::load_with_flags(path, LOAD_WITH_ALTERED_SEARCH_PATH) }
                .map(Library::from)
        }
    }
    _ => {
        fn open_library(path: &Path) -> Result<Library, libloading::Error> {
            // SAFETY: as the Windows arm. `Library::new` is
            // `dlopen(RTLD_LAZY | RTLD_LOCAL)`, the private load section 3
            // requires.
            unsafe { Library::new(path) }
        }
    }
}

/// One module instance, its library, and the descriptor copied out of it.
///
/// Held for the module's life and taken down in the order specification
/// section 3 requires: `destroy` first, then unload, never the reverse.
/// `library` is declared last so it is dropped last.
pub struct LoadedModule {
    path: PathBuf,
    descriptor: ModuleDescriptor,
    /// `'static` because nothing it lends is kept: its names are copied as
    /// it is created and its last error as it is asked (`read_str`).
    module: Module<'static>,
    /// The table the module was created with, and what its `ctx` lends:
    /// never read again, kept so both outlive the instance (header section
    /// 7) and dropped after `destroy`.
    #[expect(dead_code, reason = "held so the host table outlives the instance")]
    host: Box<Host<'static>>,
    #[expect(
        dead_code,
        reason = "held so the log the table lends outlives the instance"
    )]
    heard: Option<Heard>,
    /// Never read again after `open`. Its whole job is to outlive every
    /// pointer this struct hands out and to close in `Drop`, after `destroy`
    /// — specification section 3: unloading frees the library's code, and any
    /// pointer still held into it becomes a jump into unmapped memory.
    #[expect(dead_code, reason = "held so the library outlives the instance")]
    library: Option<Library>,
}

/// An entrypoint that refused to create a module: the status it returned,
/// and the sentence that says so, naming the library.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Refused {
    pub status: i32,
    pub sentence: String,
}

impl std::fmt::Debug for LoadedModule {
    /// `Module` and `Library` are the boundary's own types and neither is
    /// `Debug`. What a reader wants is the descriptor and the file it came
    /// from, which is what a refusal names too.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} loaded from {}", self.descriptor, self.path.display())
    }
}

impl LoadedModule {
    /// Open `path`, create one instance, and keep it only if the capability
    /// that asked takes what the descriptor says.
    ///
    /// # Errors
    ///
    /// A library that will not open, one that exports no entrypoint, an
    /// entrypoint that refuses this host's ABI version, or a descriptor
    /// [`accepts`] turns down — which names the field that disagreed. A
    /// refusal after creation still destroys the instance and unloads the
    /// library, because the guard is built before the judgment is made.
    #[cfg(feature = "dynamic-loading")]
    pub fn open(path: &Path, expected: &Expectation) -> Result<Self, String> {
        let (create, library) = Self::resolved(path)?;
        Self::accepted(Self::instance(path, create, Some(library), None), expected)
    }

    /// A module whose entrypoint is linked into this test program: the
    /// boundary crossed as a library's would be, with no library opened.
    #[cfg(all(test, feature = "dynamic-loading"))]
    pub(crate) fn linked(create: CreateModuleFn, expected: &Expectation) -> Result<Self, String> {
        Self::accepted(
            Self::instance(Path::new("linked"), create, None, None),
            expected,
        )
    }

    /// The instance kept only if the capability that asked takes it and its
    /// table's head agrees with its descriptor (`lifecycle::head`), whatever
    /// its trait, before anything on the table is called. Built before
    /// either is judged, so a refusal leaves through `Drop` and the instance
    /// is destroyed and the library closed: a module the host will not take
    /// is still a module it created (ADR-0055: refused, never half-loaded
    /// anyway).
    #[cfg(feature = "dynamic-loading")]
    fn accepted(instance: Result<Self, Refused>, expected: &Expectation) -> Result<Self, String> {
        let loaded = instance.map_err(|refused| refused.sentence)?;
        accepts(&loaded.descriptor, expected).map_err(|refusal| refusal.to_string())?;
        crate::ffi::lifecycle::head(&loaded)?;
        Ok(loaded)
    }

    /// `path` opened, privately, and its one entrypoint found.
    ///
    /// # Errors
    /// The library would not open, or exports no entrypoint: why, naming
    /// the path.
    pub(crate) fn resolved(path: &Path) -> Result<(CreateModuleFn, Library), String> {
        let library = open_library(path)
            .map_err(|why| format!("{} would not open: {why}", path.display()))?;
        let create = resolve(&library, path)?;
        Ok((create, library))
    }

    /// One instance created through `create`, its descriptor copied out and
    /// judged by no one yet. Its lines go into `heard` where one is given.
    ///
    /// # Errors
    /// The entrypoint refused: its status, and the sentence that says so.
    pub(crate) fn instance(
        path: &Path,
        create: CreateModuleFn,
        library: Option<Library>,
        heard: Option<Heard>,
    ) -> Result<Self, Refused> {
        let host = host_table(heard.as_ref());

        // SAFETY: all-zero is a valid `Module` — null pointers, and `None`
        // for every `Option<extern "C" fn>` — which is how the host can tell
        // an untouched `*out` from a filled one. Header section 7 leaves
        // `*out` untouched on a refusal.
        let mut module: Module<'static> = unsafe { std::mem::zeroed() };

        // SAFETY: `host` is boxed and kept beside the instance, so it
        // outlives the module, and its three callbacks are `'static` items
        // in this binary. The module writes `*out` only on OK. Nothing can
        // unwind back out: the entrypoint is `extern "C"`.
        let answer = unsafe { create(&raw const *host, &raw mut module) };

        if answer != status::OK {
            return Err(Refused {
                status: answer,
                sentence: format!(
                    "{} refused to create a module: status {answer}, and *out was \
                     left untouched as header section 7 requires",
                    path.display()
                ),
            });
        }

        Ok(Self {
            path: path.to_path_buf(),
            descriptor: read_descriptor(&module),
            module,
            host,
            heard,
            library,
        })
    }

    #[must_use]
    pub const fn descriptor(&self) -> &ModuleDescriptor {
        &self.descriptor
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Module-private state, opaque to the host and handed back untouched to
    /// every call on this instance.
    #[cfg(feature = "dynamic-loading")]
    pub(crate) const fn state(&self) -> *mut c_void {
        self.module.state
    }

    /// The trait table named by `descriptor.module`. The host selects the
    /// type by that name; a mismatch is a load-time rejection, not a cast,
    /// which is why this hands back the untyped pointer the header defines
    /// and the trait's own file does the selecting.
    #[cfg(feature = "dynamic-loading")]
    pub(crate) const fn vtable(&self) -> *const c_void {
        self.module.vtable
    }

    /// Header section 7: detail for the most recent failing call on this
    /// instance, borrowed until the next call and therefore copied here.
    #[must_use]
    pub fn last_error(&self) -> String {
        let Some(ask) = self.module.last_error else {
            return String::new();
        };
        // SAFETY: `state` is the module's own, handed back untouched.
        let said = unsafe { ask(self.module.state) };
        // SAFETY: what comes back is valid until the next call on this
        // instance, and `read_str` copies it before this returns.
        unsafe { read_str(said) }
    }
}

/// Find the one exported symbol, by the header's own name.
fn resolve(library: &Library, path: &Path) -> Result<CreateModuleFn, String> {
    // libloading looks the name up as bytes and POSIX wants it terminated.
    let symbol = format!("{XMIP_ENTRYPOINT}\0");

    // SAFETY: the name is the header's and the signature is
    // `abi::ffi::CreateModuleFn`, which mirrors `XmipCreateModuleFn`. A
    // library exporting that name with another signature is a defect no host
    // can detect and conformance rule 1 forbids. The pointer is copied out,
    // so the borrow of `library` ends with this function.
    let found = unsafe { library.get::<CreateModuleFn>(symbol.as_bytes()) };

    found.map(|symbol| *symbol).map_err(|why| {
        format!(
            "{} exports no {XMIP_ENTRYPOINT}: {why}. Every conforming module \
             exports exactly that symbol",
            path.display()
        )
    })
}

impl Drop for LoadedModule {
    fn drop(&mut self) {
        if let Some(destroy) = self.module.destroy {
            // SAFETY: `state` came from this instance's own entrypoint call
            // and is destroyed exactly once, here, with no call in flight —
            // `&mut self` says there is none. Every string read out of this
            // module was copied at the call it arrived in, so no borrowed
            // pointer into the library is still held.
            unsafe { destroy(self.module.state) };
        }

        // `library` is dropped after this body returns, which is the order
        // specification section 3 requires: destroy, then unload.
    }
}

#[cfg(all(test, feature = "dynamic-loading"))]
mod tests {
    use super::*;

    #[test]
    fn a_library_that_is_not_there_is_refused_naming_the_path() {
        let missing = Path::new("no_such_module_library.dll");

        let refusal = LoadedModule::open(missing, &Expectation::new("contract", 1, 0))
            .expect_err("nothing to open");

        assert!(refusal.contains("no_such_module_library"), "got: {refusal}");
        assert!(refusal.contains("would not open"), "got: {refusal}");
    }

    #[test]
    fn a_file_that_is_not_a_library_is_refused_rather_than_loaded() {
        // Cargo.toml is a real file and not an image for this platform, which
        // is the case an operator hits by pointing a path at a manifest.
        let manifest = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");

        let refusal = LoadedModule::open(&manifest, &Expectation::new("contract", 1, 0))
            .expect_err("a manifest is not a module");

        assert!(refusal.contains("would not open"), "got: {refusal}");
    }
}
