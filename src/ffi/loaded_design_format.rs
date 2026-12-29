//! The design format trait of a module, driven through its table
//! (`include/xmip_module.h` section 16; ADR-0066): a Work Process design
//! drawn, edited and compiled by the format's own code, whether the program
//! links the module or a library on a path holds it.
//!
//! The module is held started ([`Started`]) for as long as the format is
//! asked, and what it writes is copied out of the host's own room, so
//! nothing of it is held once the format is let go.
#![expect(
    unsafe_code,
    reason = "the design format trait is called through a module's table \
              (header section 16), in the runtime's one C boundary folder \
              (ADR-0050)"
)]

use std::ffi::c_void;

use abi::Expectation;
use abi::ffi::{DesignFormatVtable, Str, status};
use process::form::{Compilation, read_compiled};

use crate::budget::Ceiling;
use crate::ffi::answered::answered;
use crate::ffi::lifecycle::{self, Started};
use crate::ffi::loaded_module::LoadedModule;

/// The trait this file drives, as `descriptor.module` spells it.
pub const DESIGN_FORMAT: &str = process::export::DESIGN_FORMAT;

/// The most one answer may take, 64 MiB: a design is a drawing a person
/// made, and a module asking for more room than this is refused.
const MOST: Ceiling = Ceiling::of(64 << 20);

/// What this host requires of a module offering the design format trait.
#[must_use]
pub const fn expectation() -> Expectation {
    Expectation::new(DESIGN_FORMAT, 1, 0)
}

/// A design format, its module started.
#[derive(Debug)]
pub struct LoadedDesignFormat(Started);

impl LoadedDesignFormat {
    /// The format `module` holds, started.
    ///
    /// # Errors
    /// A module of another trait, one with no table or whose table disagrees
    /// with its descriptor, or its own refusal to configure or start.
    pub fn started(module: LoadedModule) -> Result<Self, String> {
        let descriptor = module.descriptor();
        if descriptor.module != DESIGN_FORMAT {
            return Err(format!(
                "{descriptor} does not answer the '{DESIGN_FORMAT}' trait"
            ));
        }
        Started::start(module, "").map(Self)
    }

    /// `design` as a designer draws it, JSON in the format's own shape.
    ///
    /// # Errors
    /// The design does not read, in the format's words, or the module did
    /// not answer.
    pub fn view(&self, design: &str) -> Result<String, String> {
        let table = self.table()?;
        let view = table.view.ok_or_else(|| self.missing("view"))?;
        self.text("view", |state, out, cap, written| {
            // SAFETY: the module's own state, the design lent for the call,
            // and the host's room, of which the module writes at most `cap`.
            unsafe { view(state, Str::new(design), out, cap, written) }
        })
    }

    /// `design` with `edit`, JSON in the format's own shape, made to it.
    ///
    /// # Errors
    /// The edit or the design is refused, in the format's words, or the
    /// module did not answer.
    pub fn edit(&self, design: &str, edit: &str) -> Result<String, String> {
        let table = self.table()?;
        let make = table.edit.ok_or_else(|| self.missing("edit"))?;
        self.text("edit", |state, out, cap, written| {
            // SAFETY: as `view`'s, the edit lent for the call too.
            unsafe { make(state, Str::new(design), Str::new(edit), out, cap, written) }
        })
    }

    /// What `design` compiles to: its program, or every refusal.
    ///
    /// # Errors
    /// The module did not answer, or what it answered is no compilation.
    pub fn compile(&self, design: &str) -> Result<Compilation, String> {
        let table = self.table()?;
        let compile = table.compile.ok_or_else(|| self.missing("compile"))?;
        let bytes = self.asked("compile", |state, out, cap, written| {
            // SAFETY: as `view`'s.
            unsafe { compile(state, Str::new(design), out, cap, written) }
        })?;
        read_compiled(&bytes).map_err(|why| self.said(&format!("answered no compilation: {why}")))
    }

    /// The module's table, borrowed no longer than the module is held.
    fn table(&self) -> Result<&DesignFormatVtable, String> {
        let module = self.0.module();
        lifecycle::head(module)?;
        // SAFETY: the table is the one `descriptor.module` names, checked as
        // it started, which `head` found and judged, and it lives until
        // `destroy`, which runs only as the module this borrows drops.
        Ok(unsafe { &*module.vtable().cast::<DesignFormatVtable>() })
    }

    /// What `call` answers as text.
    fn text(
        &self,
        call: &str,
        ask: impl Fn(*mut c_void, *mut u8, usize, *mut usize) -> i32,
    ) -> Result<String, String> {
        String::from_utf8(self.asked(call, ask)?).map_err(|why| {
            self.said(&format!(
                "answered {call} with text that is not UTF-8: {why}"
            ))
        })
    }

    /// What `call` wrote; the words it refused in where it refused the
    /// design (`XMIP_E_CONTRACT`), else the status it answered.
    fn asked(
        &self,
        call: &str,
        ask: impl Fn(*mut c_void, *mut u8, usize, *mut usize) -> i32,
    ) -> Result<Vec<u8>, String> {
        let state = self.0.module().state();
        let (answer, bytes) = answered(MOST, |out, cap, written| ask(state, out, cap, written))
            .map_err(|over| self.said(&format!("answering {call}: {over}")))?;
        match answer {
            status::OK => Ok(bytes),
            status::CONTRACT => Err(String::from_utf8_lossy_owned(bytes)),
            other => Err(self.said(&format!(
                "answered status {other} to {call}: {}",
                self.0.module().last_error()
            ))),
        }
    }

    fn missing(&self, call: &str) -> String {
        self.said(&format!("carries no {call}"))
    }

    /// `what`, said of this module.
    fn said(&self, what: &str) -> String {
        format!("{} {what}", self.0.module().descriptor())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use abi::ffi::{Host, Module};
    use process_bpmn::Bpmn;

    /// Text that is not UTF-8, and no compilation.
    unsafe extern "C" fn garbage(
        _: *mut c_void,
        _: Str<'_>,
        out: *mut u8,
        cap: usize,
        out_len: *mut usize,
    ) -> i32 {
        assert!(cap >= 2, "the host gives room");
        // SAFETY: the host's room holds `cap` bytes, two at least.
        unsafe { std::ptr::write_bytes(out, 0xff, 2) };
        // SAFETY: the host's own, writable for the call.
        unsafe { *out_len = 2 };
        status::OK
    }

    /// Room for more than any design takes.
    unsafe extern "C" fn endless(
        _: *mut c_void,
        _: Str<'_>,
        _: *mut u8,
        _: usize,
        out_len: *mut usize,
    ) -> i32 {
        // SAFETY: the host's own, writable for the call.
        unsafe { *out_len = usize::MAX };
        status::CAPACITY
    }

    /// BPMN's module with another table: its `view` as given, its `compile`
    /// garbage and its `edit` left out.
    unsafe fn hostile<const ENDLESS: bool>(host: *const Host<'_>, out: *mut Module<'_>) -> i32 {
        // SAFETY: the host's pointers are passed through unchanged.
        let made = unsafe { process::export::design_format::<Bpmn>(host, out) };
        assert_eq!(made, status::OK);
        // SAFETY: filled just now, its table living until its `destroy`.
        let table = unsafe { (*out).vtable.cast_mut().cast::<DesignFormatVtable>() };
        let view = if ENDLESS { endless } else { garbage };
        // SAFETY: the table is in the module's own state, which nothing else
        // reads before the entrypoint returns.
        let table = unsafe { &mut *table };
        table.view = Some(view);
        table.compile = Some(garbage);
        table.edit = None;
        status::OK
    }

    unsafe extern "C" fn speaks_garbage(host: *const Host<'_>, out: *mut Module<'_>) -> i32 {
        // SAFETY: as `hostile`'s.
        unsafe { hostile::<false>(host, out) }
    }

    unsafe extern "C" fn never_ends(host: *const Host<'_>, out: *mut Module<'_>) -> i32 {
        // SAFETY: as `hostile`'s.
        unsafe { hostile::<true>(host, out) }
    }

    fn started(create: abi::ffi::CreateModuleFn) -> LoadedDesignFormat {
        LoadedModule::linked(create, &expectation())
            .and_then(LoadedDesignFormat::started)
            .expect("started")
    }

    #[test]
    fn what_a_module_answers_is_taken_only_as_what_the_header_says_it_is() {
        let format = started(speaks_garbage);
        let refused = format.view("").expect_err("no text");
        assert!(refused.contains("not UTF-8"), "{refused}");
        let refused = format.compile("").expect_err("no compilation");
        assert!(refused.contains("answered no compilation"), "{refused}");
        let refused = format.edit("", "{}").expect_err("no call");
        assert!(refused.contains("carries no edit"), "{refused}");

        let refused = started(never_ends).view("").expect_err("too much");
        assert!(refused.contains("is over the 67108864"), "{refused}");
    }

    #[cfg(feature = "dynamic-loading")]
    #[test]
    fn a_module_of_another_trait_is_no_design_format() {
        use crate::ffi::strict_unit::{self, Plan};

        let unit = crate::ffi::loaded_work_process::expectation();
        let (taken, record) = strict_unit::linked(Plan::WORK_PROCESS, &unit);
        let refused =
            LoadedDesignFormat::started(taken.expect("a unit")).expect_err("no design format");
        assert!(refused.contains("'design-format' trait"), "{refused}");
        assert_eq!(record.calls(), ["destroy"]);
    }
}
