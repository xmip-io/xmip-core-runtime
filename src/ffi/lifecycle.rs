//! The head every trait table begins with (`include/xmip_module.h` section
//! 8), and the lifecycle driven through it alike whichever table it heads.
//! The head states the trait version, which must be the descriptor's
//! ([`head`], judged as a module of any trait opens). The lifecycle:
//! `configure` once, before `start`, with the artifact's TOML fragment;
//! `start` and `stop` in that order, as often as asked; calls on the trait
//! itself only between them. Every table is driven through here — a
//! contract's, a Work Process unit's and a Promote unit's — and a node takes
//! each module it drives as [`Started`]: configured and started once as it
//! opens, and stopped before it is destroyed, a refusal on the way leaving
//! nothing started.
#![expect(
    unsafe_code,
    reason = "the lifecycle is called through a module's table (header \
              section 8), in the runtime's one C boundary folder (ADR-0050)"
)]

use std::ffi::c_void;
use std::fmt;

use abi::ModuleDescriptor;
use abi::ffi::{Str, VtableHeader, status};
use xcore::told::told;

use crate::ffi::loaded_module::LoadedModule;

/// `configure`, `start` and `stop` differ only in what they are called; the
/// first also takes the artifact's TOML fragment.
type LifecycleFn = unsafe extern "C" fn(*mut c_void) -> i32;

/// Why a module's table is not driven, or a call through it refused, each
/// naming the module as its descriptor says it.
#[derive(Debug)]
pub(crate) enum Undriven<'a> {
    /// It carries no table.
    NoTable(&'a ModuleDescriptor),
    /// Its table states another trait version than its descriptor: the
    /// table's, major and minor.
    Disagrees(&'a ModuleDescriptor, u32, u32),
    /// Its table carries no such call.
    Missing(&'a ModuleDescriptor, &'static str),
    /// It answered a call with a status other than OK, and said why.
    Answered {
        module: &'a ModuleDescriptor,
        call: &'static str,
        answer: i32,
        said: String,
    },
}

impl fmt::Display for Undriven<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoTable(module) => write!(
                f,
                "{module} names the '{}' trait and carries no table",
                module.module
            ),
            Self::Disagrees(module, major, minor) => write!(
                f,
                "{module} declares trait {}.{} and its table says {major}.{minor}: \
                 a module that disagrees with itself is not driven",
                module.trait_major, module.trait_minor
            ),
            Self::Missing(module, call) => write!(f, "{module} carries no {call}"),
            Self::Answered {
                module,
                call,
                answer,
                said,
            } => write!(f, "{module} answered status {answer} to {call}: {said}"),
        }
    }
}

impl std::error::Error for Undriven<'_> {}

/// The refusal in words, for a caller that answers in words.
impl From<Undriven<'_>> for String {
    fn from(undriven: Undriven<'_>) -> Self {
        undriven.to_string()
    }
}

/// The head `module`'s table begins with, judged against its descriptor:
/// the table's own `trait_major` and `trait_minor` are the descriptor's. The
/// host's one comparison of the two statements a module makes of its trait
/// version, made as `LoadedModule::open` takes a module of any trait, before
/// anything on its table is called, and asked again by each trait's file
/// before it casts the table.
///
/// # Errors
/// A module with no table, or whose table states another trait version than
/// its descriptor, naming both.
pub(crate) fn head(module: &LoadedModule) -> Result<&VtableHeader, Undriven<'_>> {
    let descriptor = module.descriptor();
    if module.vtable().is_null() {
        return Err(Undriven::NoTable(descriptor));
    }

    // SAFETY: header section 7 — `vtable` is the module's own table, valid
    // until `destroy`, which runs only as `module` drops, so this borrow
    // cannot outlive it. Every trait's table begins with `XmipVtableHeader`
    // (section 8), so its head is one whatever the trait, and nothing past
    // the head is read through this borrow.
    let header = unsafe { &*module.vtable().cast::<VtableHeader>() };

    if (header.trait_major, header.trait_minor) != (descriptor.trait_major, descriptor.trait_minor)
    {
        return Err(Undriven::Disagrees(
            descriptor,
            header.trait_major,
            header.trait_minor,
        ));
    }
    Ok(header)
}

/// The header of one loaded module's table, borrowed for as long as the
/// module is held.
#[derive(Debug)]
pub struct Lifecycle<'a> {
    module: &'a LoadedModule,
    header: &'a VtableHeader,
}

impl<'a> Lifecycle<'a> {
    /// The lifecycle of `module` through `header`, the head of the table its
    /// descriptor names, which the table's own file has selected.
    pub(crate) const fn of(module: &'a LoadedModule, header: &'a VtableHeader) -> Self {
        Self { module, header }
    }

    /// The lifecycle of `module`, whatever its trait: the head its table
    /// begins with, judged against its descriptor ([`head`]).
    ///
    /// # Errors
    /// No table, or one whose trait version is not its descriptor's.
    pub fn of_module(module: &'a LoadedModule) -> Result<Self, String> {
        Ok(Self::of(module, head(module)?))
    }

    /// `configure`, once, before `start`, with the artifact's TOML fragment.
    ///
    /// # Errors
    /// A table with no `configure`, or the module's own status.
    pub fn configure(&self, toml: &str) -> Result<(), String> {
        let Some(call) = self.header.configure else {
            return Err(Undriven::Missing(self.module.descriptor(), "configure").into());
        };
        let fragment = Str::new(toml);

        // SAFETY: `toml` outlives the call, which is all the header lends it
        // for — a module that keeps the fragment copies it. `state` is this
        // instance's own and no other call is in flight.
        let answer = unsafe { call(self.module.state(), fragment) };

        Ok(self.judge("configure", answer)?)
    }

    /// # Errors
    /// A table with no `start`, or the module's own status.
    pub fn start(&self) -> Result<(), String> {
        Ok(self.call("start", self.header.start)?)
    }

    /// # Errors
    /// A table with no `stop`, or the module's own status. Conformance rule 7
    /// makes this legal even where `start` never ran.
    pub fn stop(&self) -> Result<(), String> {
        Ok(self.call("stop", self.header.stop)?)
    }

    fn call(&self, what: &'static str, call: Option<LifecycleFn>) -> Result<(), Undriven<'a>> {
        let Some(call) = call else {
            return Err(Undriven::Missing(self.module.descriptor(), what));
        };

        // SAFETY: `state` is this instance's own, handed back untouched, and
        // no other call on it is in flight — the host serializes calls on one
        // instance (specification section 5).
        let answer = unsafe { call(self.module.state()) };

        self.judge(what, answer)
    }

    fn judge(&self, what: &'static str, answer: i32) -> Result<(), Undriven<'a>> {
        if answer == status::OK {
            return Ok(());
        }

        Err(Undriven::Answered {
            module: self.module.descriptor(),
            call: what,
            answer,
            said: self.module.last_error(),
        })
    }
}

/// A module configured once and started, held so: stopped as it is let go,
/// before its own drop destroys it and unloads its library (header section 8;
/// specification section 3). How a node takes every module it drives,
/// whatever its trait, so calls on the trait fall between its start and its
/// stop.
#[derive(Debug)]
pub struct Started(LoadedModule);

impl Started {
    /// `module` configured with `toml`, once, and started.
    ///
    /// # Errors
    /// Its table refused ([`Lifecycle::of_module`]), or its own refusal to
    /// configure or to start, and nothing is left started: a module that
    /// refused `configure` is destroyed, never started; one asked to
    /// `start` is stopped before it is destroyed whatever it answered, so
    /// what it began before refusing is wound down, and conformance rule 7
    /// has it take a `stop` that follows no `start`.
    pub fn start(module: LoadedModule, toml: &str) -> Result<Self, String> {
        Lifecycle::of_module(&module)?.configure(toml)?;
        // From here, letting it go stops it.
        let started = Self(module);
        Lifecycle::of_module(&started.0)?.start()?;
        Ok(started)
    }

    /// The module it is.
    #[must_use]
    pub const fn module(&self) -> &LoadedModule {
        &self.0
    }
}

impl Drop for Started {
    fn drop(&mut self) {
        // A module that refuses to stop is let go all the same, its refusal
        // told: nothing is left to call it.
        if let Ok(lifecycle) = Lifecycle::of_module(&self.0) {
            told(lifecycle.stop(), "a module stopped as it was let go");
        }
    }
}
