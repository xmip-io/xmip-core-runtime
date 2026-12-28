//! A module, for the runtime's tests, that holds its host to the lifecycle
//! every table begins with (`include/xmip_module.h` section 8) and says what
//! the host did: each call — `configure`, `start`, `declared`, `advance`,
//! `stop` and `destroy` — is recorded in the order it was made, and one made
//! out of that order is refused, `XMIP_E_STATE`, and recorded as such. Its
//! [`Plan`] says the trait it answers, the trait version its table's head
//! states, and the lifecycle call it refuses on purpose.
//!
//! As a Work Process unit its turns are a real unit's: the one generated from
//! the runtime's example design (`examples/approval_unit.bpmn`), made beneath
//! it through `process::export`, to which every call it lets through is
//! passed. As a contract its table is its head and nothing else, which is all
//! a node drives of a contract as it starts. Linked into the test program and
//! created through the boundary as a library's would be
//! (`LoadedModule::linked`), as every module fixture of this folder is.
#![expect(
    unsafe_code,
    reason = "a module linked into the runtime's tests, the far side of the \
              tables the host drives (header sections 8 and 13)"
)]

use std::cell::RefCell;
use std::ffi::c_void;
use std::sync::{Arc, Mutex};

use abi::Expectation;
use abi::ffi::{ContractVtable, Host, Module, Slice, Str, VtableHeader, WorkProcessVtable, status};
use process::{DesignFormat, NoResources};
use xcore::lock::Locked;

use crate::ffi::loaded_contract::CONTRACT;
use crate::ffi::loaded_module::LoadedModule;
use crate::ffi::loaded_work_process::WORK_PROCESS;

/// The design its turns are taken over.
const DESIGN: &str = include_str!("../../examples/approval_unit.bpmn");

// The unit it is, as its descriptor's standard names it: the one its design
// declares.
pub(crate) use crate::fixture::EXAMPLE_UNIT as UNIT;

/// What one strict module is to be.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Plan {
    /// The trait it answers, as `descriptor.module` spells it.
    pub module: &'static str,
    /// The trait version its table's head states; its descriptor says 1.0.
    pub table: (u32, u32),
    /// The lifecycle call it answers with a refusal, `configure` or
    /// `start`, if any.
    pub refuses: Option<&'static str>,
    /// The room its turns ask for.
    pub asks: Asks,
}

/// The room a strict unit's turn says its answer needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Asks {
    /// This much, given or not; what the answer itself takes where it is
    /// given.
    Room(usize),
    /// A byte more than it is given, however much that is.
    OneMore,
}

impl Plan {
    /// A Work Process unit that keeps to its descriptor and refuses nothing.
    pub(crate) const WORK_PROCESS: Self = Self {
        module: WORK_PROCESS,
        table: (1, 1),
        refuses: None,
        asks: Asks::Room(0),
    };
    /// A contract that keeps to its descriptor and refuses nothing.
    pub(crate) const CONTRACT: Self = Self {
        module: CONTRACT,
        table: (1, 0),
        ..Self::WORK_PROCESS
    };
}

/// The calls a strict module was made, in order, shared with the test that
/// planned it: it outlives the module, so `destroy` is in it too.
#[derive(Clone, Debug, Default)]
pub(crate) struct Record(Arc<Mutex<Vec<String>>>);

impl Record {
    /// Every call so far.
    pub(crate) fn calls(&self) -> Vec<String> {
        self.0.locked().clone()
    }

    fn add(&self, call: impl Into<String>) {
        self.0.locked().push(call.into());
    }
}

/// A strict module planned as `plan`, created through the boundary as a
/// library's would be and taken against `expected`, and the record of what
/// it is made to do.
pub(crate) fn linked(plan: Plan, expected: &Expectation) -> (Result<LoadedModule, String>, Record) {
    let record = Record::default();
    NEXT.set(Some((plan, record.clone())));
    (LoadedModule::linked(create, expected), record)
}

thread_local! {
    /// The plan and the record the next `create` on this thread takes.
    static NEXT: RefCell<Option<(Plan, Record)>> = const { RefCell::new(None) };
}

/// Where its lifecycle stands, by the calls made so far.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Created,
    Configured,
    Started,
    Stopped,
}

/// One strict module's own state: what `create` made, handed back to every
/// call, and freed by `destroy`.
struct State {
    plan: Plan,
    record: Record,
    stage: Mutex<Stage>,
    /// Why it last refused, for `last_error`.
    said: Mutex<&'static str>,
    /// Its table as a Work Process unit, its head stating the plan's version.
    unit: WorkProcessVtable,
    /// Its table as a contract: its head alone.
    contract: ContractVtable,
    /// The unit beneath it, made by `process::export`; `'static` because what
    /// it lends is lent on, never kept.
    beneath: Module<'static>,
}

impl State {
    /// The call `call` on the trait itself recorded, and whether it is made
    /// between `start` and `stop`, where alone it is legal.
    fn on_the_trait(&self, call: &str) -> bool {
        let started = *self.stage.locked() == Stage::Started;
        if started {
            self.record.add(call);
        } else {
            self.record.add(format!("{call} out of order"));
            *self.said.locked() = "called outside start and stop";
        }
        started
    }

    /// The unit beneath's own table.
    fn beneath(&self) -> &WorkProcessVtable {
        // SAFETY: `process::export::create` filled `beneath` with its table,
        // which lives in its state until its `destroy`, called only as this
        // state is freed.
        unsafe { &*self.beneath.vtable.cast::<WorkProcessVtable>() }
    }
}

/// `with` handed the state `create` made, borrowed for that call alone: a
/// borrow of it cannot outlive the call that was handed it (the Nomicon,
/// *Unbounded lifetimes*).
///
/// # Safety
/// `state` is a pointer `create` handed the host, not yet destroyed.
unsafe fn with_state<T>(state: *mut c_void, with: impl FnOnce(&State) -> T) -> T {
    // SAFETY: as the caller vouches; it lives until `destroy`, and the
    // borrow ends as `with` returns.
    with(unsafe { &*state.cast::<State>() })
}

/// A lifecycle call taken in the header's order, or refused out of it, and
/// recorded either way.
fn lifecycle(state: &State, call: &'static str) -> i32 {
    let mut current = state.stage.locked();
    let next = match (call, *current) {
        ("configure", Stage::Created) => Some(Stage::Configured),
        ("start", Stage::Configured | Stage::Stopped) => Some(Stage::Started),
        ("stop", Stage::Started) => Some(Stage::Stopped),
        // Conformance rule 7: a stop that follows no start is taken.
        ("stop", now) => Some(now),
        _ => None,
    };
    let Some(next) = next else {
        state.record.add(format!("{call} out of order"));
        *state.said.locked() = "called out of the order header section 8 gives";
        return status::STATE;
    };
    state.record.add(call);
    if state.plan.refuses == Some(call) {
        *state.said.locked() = "refuses as its plan says";
        return status::IO;
    }
    *current = next;
    status::OK
}

unsafe extern "C" fn configure(state: *mut c_void, _: Str<'_>) -> i32 {
    // SAFETY: the host hands back the state `create` made.
    unsafe { with_state(state, |state| lifecycle(state, "configure")) }
}

unsafe extern "C" fn start(state: *mut c_void) -> i32 {
    // SAFETY: as `configure`.
    unsafe { with_state(state, |state| lifecycle(state, "start")) }
}

unsafe extern "C" fn stop(state: *mut c_void) -> i32 {
    // SAFETY: as `configure`.
    unsafe { with_state(state, |state| lifecycle(state, "stop")) }
}

unsafe extern "C" fn declared(state: *mut c_void, out: *mut Slice<'_>) -> i32 {
    let declared = |state: &State| {
        if !state.on_the_trait("declared") {
            return status::STATE;
        }
        let Some(declared) = state.beneath().declared else {
            return status::UNSUPPORTED;
        };
        // SAFETY: the unit beneath's own call, on its own state, with the
        // host's `out`, lent for this call.
        unsafe { declared(state.beneath.state, out) }
    };
    // SAFETY: the host hands back the state `create` made.
    unsafe { with_state(state, declared) }
}

unsafe extern "C" fn advance(
    state: *mut c_void,
    turn: Slice<'_>,
    out: *mut u8,
    cap: usize,
    out_len: *mut usize,
) -> i32 {
    let advance = |state: &State| {
        if !state.on_the_trait("advance") {
            return status::STATE;
        }
        let Some(advance) = state.beneath().advance else {
            return status::UNSUPPORTED;
        };
        let needs = match state.plan.asks {
            Asks::Room(room) => room,
            Asks::OneMore => cap + 1,
        };
        if needs > cap {
            // SAFETY: the host's own, valid for this call.
            unsafe { *out_len = needs };
            return status::CAPACITY;
        }
        // SAFETY: the unit beneath's own call, on its own state, with the
        // host's turn and room, lent for this call.
        unsafe { advance(state.beneath.state, turn, out, cap, out_len) }
    };
    // SAFETY: the host hands back the state `create` made.
    unsafe { with_state(state, advance) }
}

unsafe extern "C" fn last_error(state: *mut c_void) -> Str<'static> {
    // SAFETY: the host hands back the state `create` made.
    unsafe { with_state(state, |state| Str::new(*state.said.locked())) }
}

unsafe extern "C" fn destroy(state: *mut c_void) {
    // SAFETY: the state `create` made, handed back once, here, and freed.
    let state = unsafe { Box::from_raw(state.cast::<State>()) };
    state.record.add("destroy");
    if let Some(destroy) = state.beneath.destroy {
        // SAFETY: the unit beneath's own state, destroyed once, here.
        unsafe { destroy(state.beneath.state) };
    }
}

/// The head of its table, stating `table` as its trait version.
const fn head(table: (u32, u32)) -> VtableHeader {
    VtableHeader {
        trait_major: table.0,
        trait_minor: table.1,
        configure: Some(configure),
        start: Some(start),
        stop: Some(stop),
    }
}

/// The program its turns are taken over.
#[expect(
    clippy::expect_used,
    reason = "test support: the runtime's own example design not compiling \
              is the test failing"
)]
fn program() -> Vec<u8> {
    let compiled = process_bpmn::Bpmn.compile(DESIGN, &NoResources);
    process::form::program(&compiled.expect("the example design compiles"))
}

/// The entrypoint: the unit beneath made, then this one around it, by the
/// plan [`linked`] left for it.
unsafe extern "C" fn create(host: *const Host<'_>, out: *mut Module<'_>) -> i32 {
    abi::guarded(status::PANIC, || {
        let Some((plan, record)) = NEXT.take() else {
            return status::INVALID;
        };
        // SAFETY: all-zero is a valid `Module`, null pointers and `None`.
        let mut beneath: Module<'static> = unsafe { std::mem::zeroed() };
        let identity = process::export::Identity {
            unit: UNIT,
            version: (0, 1, 0),
        };
        let flow = process::export::compiled(&program());
        // SAFETY: the host's table, valid for this call, and a live local
        // for the unit beneath to fill.
        let made = unsafe {
            process::export::create(host.cast(), (&raw mut beneath).cast(), flow, identity)
        };
        if made != status::OK {
            return made;
        }
        let mut descriptor = beneath.descriptor;
        descriptor.module = Str::new(plan.module);
        if plan.module == CONTRACT {
            descriptor.trait_minor = 0;
        }
        let state = Box::into_raw(Box::new(State {
            plan,
            record,
            stage: Mutex::new(Stage::Created),
            said: Mutex::new(""),
            unit: WorkProcessVtable {
                header: head(plan.table),
                declared: Some(declared),
                advance: Some(advance),
                expected_completion: None,
            },
            contract: ContractVtable {
                header: head(plan.table),
                load: None,
                release: None,
                validate: None,
                implies: None,
            },
            beneath,
        }));
        let vtable: *const c_void = if plan.module == CONTRACT {
            // SAFETY: `state` was just made and lives until `destroy`; its
            // tables live in it.
            unsafe { (&raw const (*state).contract).cast() }
        } else {
            // SAFETY: as the contract's.
            unsafe { (&raw const (*state).unit).cast() }
        };
        // SAFETY: `out` is the host's live `*out`, written once, on OK.
        unsafe {
            *out = Module {
                descriptor,
                state: state.cast(),
                vtable,
                last_error: Some(last_error),
                destroy: Some(destroy),
            };
        }
        status::OK
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ffi::lifecycle::Lifecycle;
    use crate::ffi::loaded_work_process::expectation;
    use std::assert_matches;

    #[test]
    fn a_call_out_of_the_headers_order_is_refused_and_recorded() {
        let (module, record) = linked(Plan::WORK_PROCESS, &expectation());
        let module = module.expect("taken at trait 1.0");
        let lifecycle = Lifecycle::of_module(&module).expect("its head");

        let early = lifecycle.start().expect_err("start before configure");
        assert!(early.contains("out of the order"), "{early}");
        lifecycle.configure("").expect("configures");
        assert_matches!(lifecycle.configure(""), Err(_), "configure is once");
        lifecycle.start().expect("starts");
        lifecycle.stop().expect("stops");
        drop(module);

        assert_eq!(
            record.calls(),
            [
                "start out of order",
                "configure",
                "configure out of order",
                "start",
                "stop",
                "destroy"
            ]
        );
    }
}
