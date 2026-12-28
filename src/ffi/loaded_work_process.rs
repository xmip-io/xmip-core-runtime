//! The work process trait of a loaded module, driven through its table
//! (`include/xmip_module.h` section 13; ADR-0066, amendment 2026-10-22).
//!
//! A Work Process compiled from a design ships apart from Xmip, as a
//! library a node loads, so a change to a process never rebuilds the node.
//! This is the host side of its table: what the unit declares, copied out
//! once as it opens, and a turn — the Instance, the event and the time in
//! `xmip-core-process`'s turn form — handed to `advance` and its answer
//! read back. Its module keeps the lifecycle every table begins with
//! (section 8): configured and started once before any flow is taken from
//! it, and stopped when the last flow lets it go ([`UnitModule`]). The unit
//! keeps nothing between turns, so between its start and its stop any
//! thread asks it at any time.
//!
//! The third of the files in this crate that cross the boundary inward;
//! every `unsafe` block names the invariant that makes it sound.
#![expect(
    unsafe_code,
    reason = "the work process trait is called through a module's table \
              (header section 13), in the runtime's one C boundary folder \
              (ADR-0050)"
)]

use std::fmt;
use std::sync::Arc;

use abi::Expectation;
use abi::ffi::{Slice, WorkProcessVtable, status};
use process::form::{self, read_acts, write_turn};
use process::{Act, Declared, Event, Flow, Instance, Refused};

use crate::budget::{Ceiling, Over};
use crate::ffi::lent::lent;
use crate::ffi::lifecycle::{self, Started};
use crate::ffi::loaded_module::LoadedModule;

/// The trait this file drives, as `descriptor.module` spells it: the work
/// process capability's word, as a manifest writes it.
pub const WORK_PROCESS: &str = abi::UnitCapability::WorkProcess.word();

/// What this host requires of a module offering the work process trait.
#[must_use]
pub fn expectation() -> Expectation {
    Expectation::new(WORK_PROCESS, 1, 1)
}

/// The room a turn's answer is first given; a unit asking for more is
/// asked again with what it said it needs, twice what it had at least, up
/// to the node's ceiling.
const FIRST_ROOM: usize = 4096;

/// A loaded Work Process unit's module, started once and shared by every
/// flow taken from it: stopped, then destroyed, when the last lets it go.
#[derive(Debug)]
pub struct UnitModule(Started);

#[expect(
    clippy::non_send_fields_in_send_ty,
    reason = "a loaded module is not Send of itself; a work process module is, \
              by header section 13, and this claims that and no more"
)]
// SAFETY: header section 13 - a work process module keeps nothing between
// turns, and `advance` may be called from any thread, many at once, between
// its start and its stop: it is started before it is shared, and stopped
// only as the last holder lets it go, with no turn in flight. The table and
// the state live until `destroy`, which runs once, right after that stop.
unsafe impl Send for UnitModule {}
// SAFETY: as above; nothing of it is changed after it starts.
unsafe impl Sync for UnitModule {}

impl UnitModule {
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
}

/// A loaded unit's flow: its module held while any turn may still ask it.
#[derive(Debug)]
pub struct LoadedFlow {
    module: Arc<UnitModule>,
    table: *const WorkProcessVtable,
    declared: Declared,
    /// The most an answer may take.
    ceiling: Ceiling,
}

// SAFETY: header section 13 — the module keeps nothing between turns and
// `advance` may be called from any thread, many at once, while it is
// started, which it is for as long as an `Arc` of it is held; the table and
// the state live until `destroy`, which runs only once the last `Arc` of the
// module is let go.
unsafe impl Send for LoadedFlow {}
// SAFETY: as above; nothing of the flow is mutated after it opens.
unsafe impl Sync for LoadedFlow {}

impl LoadedFlow {
    /// The flow of `unit`, started, its table selected by its descriptor and
    /// what it declares copied out; no answer of it held above `ceiling`.
    ///
    /// # Errors
    /// A module of another trait, one with no table or whose table disagrees
    /// with its descriptor (`lifecycle::head`), or one whose declared form
    /// does not read.
    pub fn of(unit: Arc<UnitModule>, ceiling: Ceiling) -> Result<Self, String> {
        let module = unit.module();
        let descriptor = module.descriptor();
        if descriptor.module != WORK_PROCESS {
            return Err(format!(
                "{descriptor} does not answer the '{WORK_PROCESS}' trait"
            ));
        }
        lifecycle::head(module)?;
        let table = module.vtable().cast::<WorkProcessVtable>();
        // SAFETY: the table is the one `descriptor.module` names, checked
        // above, which `head` found and judged, and lives in the library
        // `module` holds.
        let Some(declared) = (unsafe { (*table).declared }) else {
            return Err(format!("{descriptor} carries no 'declared'"));
        };
        let mut out = Slice::empty();
        // SAFETY: `state` is the module's own; `out` is ours for the call.
        let answer = unsafe { declared(module.state(), &raw mut out) };
        if answer != status::OK || out.ptr.is_null() {
            return Err(format!(
                "{descriptor} did not say what it declares: {answer}"
            ));
        }
        // SAFETY: header section 13 — borrowed until destroy, and read
        // whole here.
        let bytes = unsafe { lent(out) };
        let declared =
            form::read::<Declared>(bytes).map_err(|why| format!("{descriptor}: {why}"))?;
        Ok(Self {
            module: unit,
            table,
            declared,
            ceiling,
        })
    }

    fn turn(&self, bytes: &[u8]) -> Result<Vec<u8>, Unturned<'_>> {
        // SAFETY: the table lives as long as `self.module`.
        let Some(advance) = (unsafe { (*self.table).advance }) else {
            return Err(Unturned::NoAdvance);
        };
        let turn = Slice::new(bytes);
        let mut room = vec![0u8; FIRST_ROOM];
        loop {
            let mut written = 0usize;
            // SAFETY: `state` is the module's; `turn` and `room` are ours and
            // valid for the call; the module writes at most `room.len()`.
            let answer = unsafe {
                advance(
                    self.module.module().state(),
                    turn,
                    room.as_mut_ptr(),
                    room.len(),
                    &raw mut written,
                )
            };
            match answer {
                status::OK => {
                    room.truncate(written);
                    return Ok(room);
                }
                status::CAPACITY if written > room.len() => {
                    let wide = |size: usize| u64::try_from(size).unwrap_or(u64::MAX);
                    self.ceiling
                        .admits(wide(written))
                        .map_err(|over| Unturned::Over(&self.declared.name, over))?;
                    let most = usize::try_from(self.ceiling.bytes()).unwrap_or(usize::MAX);
                    let twice = room.len().saturating_mul(2).min(most);
                    room.resize(written.max(twice), 0);
                }
                other => {
                    return Err(Unturned::Answered(
                        &self.declared.name,
                        other,
                        self.module.module().last_error(),
                    ));
                }
            }
        }
    }
}

/// Why a turn has no answer: the unit carries no `advance`, asks for more
/// room than the node's ceiling, or answered another status, naming the
/// unit, the status and what it said.
#[derive(Debug)]
enum Unturned<'a> {
    NoAdvance,
    Over(&'a str, Over),
    Answered(&'a str, i32, String),
}

impl fmt::Display for Unturned<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoAdvance => f.write_str("the unit carries no 'advance'"),
            Self::Over(unit, over) => write!(f, "the answer of the unit '{unit}': {over}"),
            Self::Answered(unit, answer, said) => {
                write!(f, "the unit '{unit}' answered {answer}: {said}")
            }
        }
    }
}

impl std::error::Error for Unturned<'_> {}

impl Flow for LoadedFlow {
    fn expected_completion(&self, instance: &Instance, now_unix_nanos: i128) -> Option<i128> {
        // The general ABI accepts older minor tables. Never read an appended entry there.
        if self.module.module().descriptor().trait_minor < 1 {
            return None;
        }
        let now = i64::try_from(now_unix_nanos).ok()?;
        // SAFETY: accepted trait 1.1, with the table held by this flow's module.
        let ask = unsafe { (*self.table).expected_completion }?;
        let bytes = form::instance(instance);
        let mut expected = 0;
        // SAFETY: module state and Instance bytes live for the call; output is ours.
        let status = unsafe {
            ask(
                self.module.module().state(),
                Slice::new(&bytes),
                now,
                &raw mut expected,
            )
        };
        (status == status::OK).then_some(i128::from(expected))
    }
    fn declared(&self) -> &Declared {
        &self.declared
    }

    fn advance(
        &self,
        instance: &mut Instance,
        event: &Event,
        now_unix_nanos: i128,
    ) -> Result<Vec<Act>, Refused> {
        let answer = self
            .turn(&write_turn(instance, event, now_unix_nanos))
            .map_err(|unturned| Refused::Unfit(unturned.to_string()))?;
        let (after, acts) =
            read_acts(&answer).map_err(|why| Refused::Unfit(format!("its answer: {why}")))??;
        *instance = after;
        Ok(acts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use abi::ffi::CreateModuleFn;
    use process::{Arrival, DesignFormat, NoResources, Outcome};
    use process_bpmn::Bpmn;

    /// A design that waits for a second Message and publishes it.
    const DESIGN: &str = r#"<bpmn:definitions
        xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="D"
        targetNamespace="urn:example">
      <bpmn:process id="Approval" isExecutable="true">
        <bpmn:startEvent id="S"/>
        <bpmn:receiveTask id="Wait"/>
        <bpmn:sendTask id="Send"/>
        <bpmn:endEvent id="E"/>
        <bpmn:sequenceFlow id="F1" sourceRef="S" targetRef="Wait"/>
        <bpmn:sequenceFlow id="F2" sourceRef="Wait" targetRef="Send"/>
        <bpmn:sequenceFlow id="F3" sourceRef="Send" targetRef="E"/>
      </bpmn:process>
    </bpmn:definitions>"#;

    fn program() -> Vec<u8> {
        form::program(&Bpmn.compile(DESIGN, &NoResources).expect("compiles"))
    }

    // The unit, exported as a generated unit is, linked into this test.
    process::export_work_process!(&program(), unit = "Approval", version = (0, 1, 0));

    fn driven(module: LoadedModule) -> LoadedFlow {
        let unit = UnitModule::started(module).expect("starts");
        LoadedFlow::of(unit, Ceiling::of(1 << 20)).expect("drives")
    }

    /// The room is the module's word for it, so it is given only up to the
    /// node's ceiling, and a unit asking for ever more is soon there.
    #[test]
    fn an_answer_above_the_nodes_ceiling_is_refused_and_no_room_made_for_it() {
        use crate::ffi::strict_unit::{self, Asks, Plan};

        for (asks, turns) in [
            (Asks::Room(usize::MAX), 1),
            (Asks::Room((1 << 20) + 1), 1),
            (Asks::OneMore, 9),
        ] {
            let plan = Plan {
                asks,
                ..Plan::WORK_PROCESS
            };
            let (taken, record) = strict_unit::linked(plan, &expectation());
            let flow = driven(taken.expect("taken"));
            let refused = flow
                .advance(&mut Instance::new(), &arrived(1), 0)
                .expect_err("above the ceiling");
            let said = format!("{refused:?}");
            assert!(said.contains("is over the 1048576"), "{said}");
            let calls = record.calls();
            let advanced = calls.iter().filter(|call| *call == "advance").count();
            assert_eq!(advanced, turns, "{calls:?}");
        }
        let plan = Plan {
            asks: Asks::Room(1 << 20),
            ..Plan::WORK_PROCESS
        };
        let (taken, _) = strict_unit::linked(plan, &expectation());
        driven(taken.expect("taken"))
            .advance(&mut Instance::new(), &arrived(1), 0)
            .expect("the ceiling itself is given");
    }

    fn arrived(message: u128) -> Event {
        Event::Arrived(Arrival {
            message,
            values: Vec::new(),
            keys: Vec::new(),
        })
    }

    #[test]
    fn a_unit_crosses_the_boundary_a_turn_at_a_time_and_says_why_it_refuses() {
        // SAFETY: the exported entrypoint has the header's signature; the
        // macro spells its pointers as `c_void` where the binding names them.
        let create: CreateModuleFn = unsafe {
            std::mem::transmute::<
                unsafe extern "C" fn(*const std::ffi::c_void, *mut std::ffi::c_void) -> i32,
                CreateModuleFn,
            >(xmip_create_module_v1)
        };
        let module = LoadedModule::linked(create, &expectation()).expect("created");
        let unit = UnitModule::started(module).expect("started");
        let flow = LoadedFlow::of(unit, Ceiling::of(1 << 20)).expect("its table drives");
        assert_eq!(flow.declared().name, "Approval");
        let mut instance = Instance::new();
        assert_eq!(
            flow.advance(&mut instance, &arrived(1), 0).expect("starts"),
            [] as [Act; 0]
        );
        assert!(instance.waits_for_a_message(), "the Instance crossed back");
        let acts = flow
            .advance(&mut instance, &arrived(2), 0)
            .expect("goes on");
        assert_eq!(
            acts,
            vec![Act::Publish { message: 2 }, Act::Ended(Outcome::Completed)]
        );
        assert_eq!(
            flow.advance(&mut instance, &Event::Due, 0),
            Err(Refused::Ended)
        );
    }

    /// Found by the outside review of 2026-11-28: a unit's table was driven
    /// with its head never compared with its descriptor. The loader compares
    /// them as it opens a module of any trait: a table that disagrees, in
    /// major or in minor, is refused naming both, and neither `declared` nor
    /// `advance` is called.
    #[test]
    fn a_table_that_disagrees_with_its_descriptor_is_refused_before_any_call() {
        use crate::ffi::strict_unit::{self, Plan};

        for table in [(2, 0), (1, 2)] {
            let plan = Plan {
                table,
                ..Plan::WORK_PROCESS
            };
            let (taken, record) = strict_unit::linked(plan, &expectation());
            let refusal = taken.expect_err("refused as it opens");
            let says = format!("its table says {}.{}", table.0, table.1);
            assert!(
                refusal.contains("declares trait 1.1") && refusal.contains(&says),
                "{refusal}"
            );
            assert_eq!(
                record.calls(),
                ["destroy"],
                "nothing on its table was called"
            );
        }

        let (taken, record) = strict_unit::linked(Plan::WORK_PROCESS, &expectation());
        let module = taken.expect("a table that agrees is taken");
        let flow = driven(module);
        flow.advance(&mut Instance::new(), &arrived(1), 0)
            .expect("a turn");
        drop(flow);
        assert_eq!(
            record.calls(),
            [
                "configure",
                "start",
                "declared",
                "advance",
                "stop",
                "destroy"
            ]
        );
    }
}
