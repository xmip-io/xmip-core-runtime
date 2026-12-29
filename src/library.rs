//! The Modules a node opens from their library, startup phase 6 (ADR-0018,
//! ADR-0025): every `[[modules]]` entry the configuration starts, opened once
//! through the C ABI and held until the node stops (ADR-0057) — a module
//! holding only Work Process units only where a Work Process the node starts
//! names it ([`to_open`]) — each from its `library_path` read against the
//! folder the node's configuration is in ([`located`]).
//!
//! The loader is `ffi/loaded_module.rs`, and whether the host takes what it
//! opened is `abi::accepts`, beside the descriptor's own rule, and the
//! table's head against the descriptor. What is here is the order: which
//! trait a Module is asked for, and that each is taken started
//! (`ffi::lifecycle::Started`), the lifecycle the header gives every table —
//! `configure` once, `start`, and `stop` before the library is let go
//! (header section 8) — a Work Process unit's module as a contract's: started
//! once however many flows are taken from it, and stopped once, when the last
//! is let go.

mod located;

pub use located::{library, located};

#[cfg(feature = "dynamic-loading")]
use std::path::Path;

use configure::{ModuleConfiguration, WorkProcessConfiguration};

/// What a Module's manifest claims it serves, as the trait `descriptor.module`
/// must name: `contract` of `contract`, `transport` of `transport:file`.
fn claimed_trait(capability: &str) -> &str {
    capability
        .split_once(':')
        .map_or(capability, |(capability, _)| capability)
}

/// Whether `module` holds Work Process units and nothing else: every trait
/// its manifest claims is the work process trait (`xmip_module.h` section
/// 13).
#[must_use]
pub fn holds_only_work_processes(module: &ModuleConfiguration) -> bool {
    let claims = &module.manifest.capabilities;
    let word = abi::UnitCapability::WorkProcess.word();
    !claims.is_empty()
        && claims
            .iter()
            .all(|claim| claimed_trait(&claim.capability) == word)
}

/// The Modules of `modules` a node opens: each that starts, and of those a
/// module holding only Work Process units only where one of `processes`,
/// the Work Processes the node starts, names it — a unit's library given to
/// the whole cluster is opened by the nodes that run its flow, and no other
/// (ADR-0056, amendment 2026-11-13).
#[must_use]
pub fn to_open(
    modules: Vec<ModuleConfiguration>,
    processes: &[WorkProcessConfiguration],
) -> Vec<ModuleConfiguration> {
    modules
        .into_iter()
        .filter(|module| module.start)
        .filter(|module| {
            !holds_only_work_processes(module)
                || processes
                    .iter()
                    .any(|process| process.module.as_deref() == Some(module.name.as_str()))
        })
        .collect()
}

/// Every Module `modules` starts, opened from its library and started, each
/// stopped as it is let go (`ffi::lifecycle::Started`).
#[cfg(feature = "dynamic-loading")]
#[derive(Default)]
pub struct Libraries {
    opened: Vec<crate::ffi::lifecycle::Started>,
    /// The Work Process units opened, each by its module and its unit:
    /// started once, and stopped when the last flow taken from it is let go.
    flows: Vec<(
        String,
        String,
        std::sync::Arc<crate::ffi::loaded_work_process::UnitModule>,
    )>,
    /// The step units opened, each by its module and what the manifest
    /// declares of it: started once, and stopped when the last step opened
    /// from it is let go.
    steps: Vec<(
        String,
        abi::ModuleUnit,
        std::sync::Arc<crate::ffi::loaded_step::StepModule>,
    )>,
}

/// What a step is opened from: its unit's module, and what it gives.
#[cfg(feature = "dynamic-loading")]
type Called = (
    std::sync::Arc<crate::ffi::loaded_step::StepModule>,
    Vec<(String, xcore::settings::Given)>,
);

/// What the manifest of `module` declares of the unit `loaded` is, its
/// descriptor's standard naming it: a library holds one unit.
#[cfg(feature = "dynamic-loading")]
fn declared<'a>(
    module: &'a ModuleConfiguration,
    loaded: &crate::ffi::loaded_module::LoadedModule,
    capability: abi::UnitCapability,
) -> Result<&'a abi::ModuleUnit, String> {
    let unit = &loaded.descriptor().standard;
    module
        .manifest
        .units
        .iter()
        .find(|declared| &declared.name == unit && declared.capability == capability)
        .ok_or_else(|| {
            format!(
                "the module '{}' holds the unit '{unit}', which its manifest does not \
                 declare as a {} unit",
                module.name,
                capability.word()
            )
        })
}

#[cfg(feature = "dynamic-loading")]
impl std::fmt::Debug for Libraries {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let units: Vec<(&str, &str)> = self
            .flows
            .iter()
            .map(|(module, unit, _)| (module.as_str(), unit.as_str()))
            .chain(
                self.steps
                    .iter()
                    .map(|(module, unit, _)| (module.as_str(), unit.name.as_str())),
            )
            .collect();
        f.debug_struct("Libraries")
            .field("opened", &self.opened.len())
            .field("units", &units)
            .finish()
    }
}

/// How an instance of a Module is made: the Module, and what the capability
/// asking for it expects (`abi::accepts`).
#[cfg(feature = "dynamic-loading")]
type Create<'a> = dyn FnMut(
        &ModuleConfiguration,
        &abi::Expectation,
    ) -> Result<crate::ffi::loaded_module::LoadedModule, String>
    + 'a;

#[cfg(feature = "dynamic-loading")]
impl Libraries {
    /// Open each Module, once, from its library read against `base`, the
    /// folder the node's configuration is in ([`located`]), and start what
    /// the host drives of it.
    ///
    /// # Errors
    /// One sentence per Module that could not be opened, was refused by
    /// `abi::accepts` or by its table's head, claims a trait this host
    /// drives no table of, or refused its own lifecycle. Every Module
    /// started is then stopped and let go, the one that refused included.
    pub fn open(modules: &[ModuleConfiguration], base: &Path) -> Result<Self, Vec<String>> {
        use crate::ffi::loaded_module::LoadedModule;

        Self::taken(modules, &mut |module, expected| {
            let path = located(module, base)?;
            LoadedModule::open(&path, expected)
                .map_err(|why| format!("the module '{}': {why}", module.name))
        })
    }

    /// Each of `modules` made by `create` and taken started, in order:
    /// [`open`](Self::open)'s order, whatever makes an instance.
    ///
    /// # Errors
    /// As [`open`](Self::open).
    fn taken(
        modules: &[ModuleConfiguration],
        create: &mut Create<'_>,
    ) -> Result<Self, Vec<String>> {
        let mut libraries = Self::default();
        let problems: Vec<String> = modules
            .iter()
            .filter_map(|module| libraries.take(module, create).err())
            .collect();
        if problems.is_empty() {
            Ok(libraries)
        } else {
            drop(libraries);
            Err(problems)
        }
    }

    /// `module` made by `create`, as the trait its manifest claims, and
    /// kept started.
    fn take(
        &mut self,
        module: &ModuleConfiguration,
        create: &mut Create<'_>,
    ) -> Result<(), String> {
        use crate::ffi::lifecycle::Started;
        use crate::ffi::loaded_contract::{self, CONTRACT};
        use crate::ffi::loaded_step::{self, STEPS, StepModule};
        use crate::ffi::loaded_work_process::{self, UnitModule, WORK_PROCESS};

        let named = |why: String| format!("the module '{}': {why}", module.name);
        if holds_only_work_processes(module) {
            // A Work Process unit: opened once, its flow taken by every
            // Work Process naming one of its units (`crate::work_step`).
            let loaded = create(module, &loaded_work_process::expectation())?;
            let unit = declared(module, &loaded, abi::UnitCapability::WorkProcess)?;
            let unit = unit.name.clone();
            let started = UnitModule::started(loaded).map_err(named)?;
            self.flows.push((module.name.clone(), unit, started));
            return Ok(());
        }
        let traits: Vec<&str> = module
            .manifest
            .capabilities
            .iter()
            .map(|claim| claimed_trait(&claim.capability))
            .collect();
        let step = STEPS
            .into_iter()
            .find(|capability| traits == [capability.word()]);
        if let Some(capability) = step {
            let loaded = create(module, &loaded_step::expectation(capability))?;
            let unit = declared(module, &loaded, capability)?.clone();
            let started = StepModule::started(loaded).map_err(named)?;
            self.steps.push((module.name.clone(), unit, started));
            return Ok(());
        }
        if traits != [CONTRACT] {
            let steps = STEPS.map(abi::UnitCapability::word).join("', '");
            return Err(format!(
                "the module '{}' claims {traits:?}; this runtime drives one table of a loaded \
                 module, '{CONTRACT}', '{WORK_PROCESS}', '{steps}'",
                module.name
            ));
        }
        let loaded = create(module, &loaded_contract::expectation())?;
        self.opened.push(Started::start(loaded, "").map_err(named)?);
        Ok(())
    }

    /// The Modules opened, each with the file it came from.
    pub fn modules(&self) -> impl Iterator<Item = &crate::ffi::loaded_module::LoadedModule> {
        let units = self.flows.iter().map(|(_, _, unit)| unit.module());
        self.opened
            .iter()
            .map(crate::ffi::lifecycle::Started::module)
            .chain(units)
            .chain(self.steps.iter().map(|(_, _, unit)| unit.module()))
    }

    /// The unit the step entry `entry` calls as `capability` at `stage`,
    /// where it was opened, and what the entry gives it, every default its
    /// declaration states filled in.
    ///
    /// # Errors
    /// No such unit was opened, it does not run at `stage`, or its
    /// declaration refuses a setting.
    pub(crate) fn step(
        &self,
        entry: &configure::step::StepEntry,
        capability: abi::UnitCapability,
        stage: node::Stage,
    ) -> Result<Called, String> {
        let (name, unit, module) = self
            .steps
            .iter()
            .find(|(module, unit, _)| {
                *module == entry.module && unit.name == entry.unit && unit.capability == capability
            })
            .ok_or_else(|| {
                format!(
                    "no module '{}' opened holds the {} unit '{}'",
                    entry.module,
                    capability.word(),
                    entry.unit
                )
            })?;
        if !unit.stages.iter().any(|word| word == stage.name()) {
            return Err(format!(
                "the unit '{}' does not run at {}",
                unit.name,
                stage.name()
            ));
        }
        let mut given = entry.settings.given();
        configure::modules::declared(name, unit)?
            .read(xcore::settings::Applies::Both, &given)
            .map_err(|refused| refused.to_string())?;
        for setting in &unit.settings {
            if let Some(default) = &setting.default
                && given.iter().all(|(name, _)| *name != setting.name)
            {
                given.push((setting.name.clone(), filled(default)));
            }
        }
        Ok((std::sync::Arc::clone(module), given))
    }

    /// The flow of the unit `unit` of the module `module`, where it was
    /// opened, no answer of it held above `ceiling`.
    ///
    /// # Errors
    /// None of that name was opened, or its table does not drive.
    pub fn flow(
        &self,
        (module, unit): (&str, &str),
        ceiling: crate::budget::Ceiling,
    ) -> Result<Box<dyn process::Flow>, String> {
        let (_, _, loaded) = self
            .flows
            .iter()
            .find(|(of, name, _)| of == module && name == unit)
            .ok_or_else(|| format!("no module '{module}' opened holds the unit '{unit}'"))?;
        crate::ffi::loaded_work_process::LoadedFlow::of(std::sync::Arc::clone(loaded), ceiling)
            .map(|flow| Box::new(flow) as Box<dyn process::Flow>)
    }
}

/// A setting's declared default, as an entry would give it.
#[cfg(feature = "dynamic-loading")]
fn filled(default: &abi::UnitDefault) -> xcore::settings::Given {
    use xcore::settings::Given;

    match default {
        abi::UnitDefault::Text(text) => Given::Text(text.clone()),
        abi::UnitDefault::Integer(integer) => Given::Integer(*integer),
        abi::UnitDefault::Boolean(boolean) => Given::Boolean(*boolean),
    }
}

/// Without the `dynamic-loading` feature a node opens no library: every
/// Module the configuration starts is refused, naming the feature.
///
/// # Errors
/// One sentence per started Module.
#[cfg(not(feature = "dynamic-loading"))]
pub fn refuse(modules: &[ModuleConfiguration]) -> Result<(), Vec<String>> {
    let problems: Vec<String> = modules
        .iter()
        .map(|module| match library(module) {
            Ok(path) => format!(
                "the module '{}' is a library ({path}), and this runtime was built without \
                 the dynamic-loading feature that opens one",
                module.name
            ),
            Err(problem) => problem,
        })
        .collect();

    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems)
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use abi::ModuleEntrypoint;

    /// The design the runtime's example Work Process unit is generated
    /// from, beside it.
    const DESIGN: &str = include_str!("../examples/approval_unit.bpmn");

    /// Where the example unit is, and what it is called: its design's file
    /// and its module named as a developer may name them, with quotes, a
    /// backslash, backticks, a character beyond ASCII and a line break, so
    /// the example cargo builds is generated from such names (open problem
    /// 251). The module makes the crate `approval-unit`, whose library the
    /// example is.
    const ORIGIN: process::generate::Origin<'static> = process::generate::Origin {
        design: "approval \"unit\" \\ `\u{e9}`\n.bpmn",
        format: process_bpmn::FORMAT,
        module: "Approval\"Unit",
        version: (0, 1, 0),
    };

    // The unit [`DESIGN`]'s process is, by the name the design gives it.
    use crate::fixture::EXAMPLE_UNIT as UNIT;

    /// The unit [`DESIGN`] compiles into now: its crate's library source and
    /// its `[[modules]]` entry.
    fn generated() -> process::generate::Generated {
        use process::DesignFormat;
        let program = process_bpmn::Bpmn
            .compile(DESIGN, &process::NoResources)
            .expect("the design compiles");
        process::generate::unit(&program, &ORIGIN).expect("the module's name makes a crate")
    }

    /// A node's configuration holding the module entry `module`, read.
    fn modules(module: &str) -> Vec<ModuleConfiguration> {
        let cluster = configure::fixture::test_cluster();
        let text = format!(
            "[service]\nname = \"xmip\"\ncluster_name = \"{}\"\nnode_name = \"{}\"\n\n{module}",
            cluster.name,
            cluster.node(0).name
        );
        configure::parse_toml(&text).expect("reads").modules
    }

    /// An entrypoint naming the library at `path` and no symbol.
    const fn library_at(path: String) -> ModuleEntrypoint {
        ModuleEntrypoint::Library { path, symbol: None }
    }

    #[test]
    fn a_library_is_read_against_the_configurations_folder_an_absolute_one_as_written() {
        let [module] =
            <[ModuleConfiguration; 1]>::try_from(modules(&generated().module)).expect("one module");
        // The generated entry names the module, and the host names its
        // library as this platform does (`xmip_module.h` section 1).
        let name = process::generate::library_name(ORIGIN.module);
        assert_eq!(library(&module), Ok(name.as_str()));
        let file = process::generate::library_file(ORIGIN.module);
        let base = Path::new("configuration");
        assert_eq!(located(&module, base), Ok(base.join(&file)));
        let mut below = module.clone();
        below.manifest.entrypoint = library_at(format!("work-process/{name}"));
        assert_eq!(
            located(&below, base),
            Ok(base.join("work-process").join(&file))
        );
        // A library written as a file is that file, on every system.
        for written in ["unit.dll", "libunit.so", "libunit.so.1", "libunit.dylib"] {
            let mut as_file = module.clone();
            as_file.manifest.entrypoint = library_at(format!("work-process/{written}"));
            assert_eq!(
                located(&as_file, base),
                Ok(base.join("work-process").join(written))
            );
        }
        let folder = file::temporary::Folder::new("runtime-library-absolute");
        let absolute = folder.join(&file);
        let mut elsewhere = module;
        elsewhere.manifest.entrypoint = library_at(absolute.display().to_string());
        assert_eq!(located(&elsewhere, base), Ok(absolute));
    }

    #[test]
    fn a_module_of_work_process_units_opens_only_where_a_started_work_process_names_it() {
        let units = modules(&generated().module);
        assert!(holds_only_work_processes(&units[0]));
        let process = WorkProcessConfiguration {
            name: "Approval".to_string(),
            start: true,
            required_modules: Vec::new(),
            extensions: Vec::new(),
            module: Some(ORIGIN.module.to_string()),
            unit: Some(UNIT.to_string()),
            settings: configure::LocationSettings::default(),
        };
        assert_eq!(to_open(units.clone(), &[process]), units);
        assert_eq!(to_open(units, &[]), [] as [ModuleConfiguration; 0]);
    }

    /// `source` with its layout taken out — every blank, and a comma before
    /// a closing bracket — so a file `cargo fmt` laid out compares equal to
    /// the text it was written as.
    fn unlaid(source: &str) -> String {
        source
            .split_whitespace()
            .collect::<String>()
            .replace(",]", "]")
            .replace(",)", ")")
    }

    /// The example unit is what its design generates now, laid out as
    /// `cargo fmt` lays it, so it cannot drift from the design or from
    /// `process::generate`.
    #[test]
    fn the_example_unit_is_what_its_design_generates_now() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/approval_unit.rs");
        let held = std::fs::read_to_string(&path).unwrap_or_default();
        let now = generated().library;
        assert!(
            unlaid(&held) == unlaid(&now),
            "{} is not what its design generates now; generated:\n{now}",
            path.display()
        );
    }

    /// The unit generated from a design, built as a library (the example
    /// `approval_unit`), opened from beside a node's configuration through
    /// the C ABI, and turned: the first test of `xmip_module.h` section 13
    /// over a library a node opens (ADR-0056, amendment 2026-11-13).
    #[cfg(feature = "dynamic-loading")]
    #[test]
    fn a_unit_generated_from_a_design_opens_from_beside_its_configuration_and_turns() {
        use process::{Act, Arrival, Event, Instance, Outcome};

        let file = process::generate::library_file(ORIGIN.module);
        // Cargo writes an example into the profile's folder, above the test
        // program: one folder up from `deps/` before Cargo 1.100, and four up
        // from a unit's own `build/<package>/<hash>/out/` in the build
        // directory's layout 1.100 brought.
        let built = ::file::built::found(Path::new("examples").join(&file)).unwrap_or_else(|| {
            panic!(
                "no unit library in an examples folder above {}: build the example \
                     first, cargo build --example approval_unit (cargo test builds it)",
                std::env::current_exe().expect("the test program").display()
            )
        });
        let configuration = file::temporary::Folder::new("runtime-library");
        let folder = configuration.join("work-process");
        std::fs::create_dir_all(&folder).expect("the configuration's folder");
        std::fs::copy(&built, folder.join(&file)).expect("the library beside it");
        let name = process::generate::library_name(ORIGIN.module);
        let entry = generated().module.replace(
            &format!("library_path = \"{name}\""),
            &format!("library_path = \"work-process/{name}\""),
        );
        assert_ne!(entry, generated().module, "the entry names its library");
        let modules = modules(&entry);

        let elsewhere = Libraries::open(&modules, Path::new("elsewhere"))
            .expect_err("not against the working directory");
        assert!(elsewhere[0].contains("would not open"), "{elsewhere:?}");
        let libraries = Libraries::open(&modules, &configuration).expect("opens");
        let flow = libraries
            .flow((ORIGIN.module, UNIT), crate::budget::Ceiling::of(1 << 20))
            .expect("its unit's flow");
        assert_eq!(flow.declared().name, UNIT);
        let arrived = |message| {
            Event::Arrived(Arrival {
                message,
                values: Vec::new(),
                keys: Vec::new(),
            })
        };
        let mut instance = Instance::new();
        let first = flow.advance(&mut instance, &arrived(1), 0).expect("starts");
        assert!(first.is_empty(), "{first:?}");
        assert!(instance.waits_for_a_message());
        let acts = flow
            .advance(&mut instance, &arrived(2), 0)
            .expect("goes on");
        assert_eq!(
            acts,
            vec![Act::Publish { message: 2 }, Act::Ended(Outcome::Completed)]
        );
        drop(flow);
        drop(libraries);
    }

    /// Each Module taken started and stopped through the header's lifecycle
    /// (section 8), held by a module that refuses any other order and
    /// records each call (`ffi::strict_unit`). Found by the outside review
    /// of 2026-11-28: a Work Process unit's module was neither configured,
    /// started nor stopped.
    #[cfg(feature = "dynamic-loading")]
    mod started {
        use super::*;
        use crate::ffi::loaded_contract::CONTRACT;
        use crate::ffi::loaded_work_process::WORK_PROCESS;
        use crate::ffi::strict_unit::{self, Plan, Record, UNIT};

        /// What a Module started and then let go was made to do.
        const STARTED: [&str; 4] = ["configure", "start", "stop", "destroy"];

        /// A Module entry for each `(name, trait)`: a Work Process unit's
        /// declaring the strict unit, or a contract's.
        fn entries(named: &[(&str, &str)]) -> Vec<ModuleConfiguration> {
            let [unit] = <[ModuleConfiguration; 1]>::try_from(modules(&generated().module))
                .expect("one module");
            named
                .iter()
                .map(|&(name, claimed)| {
                    let mut entry = unit.clone();
                    entry.name = name.to_string();
                    if claimed == CONTRACT {
                        entry.manifest.capabilities[0].capability = CONTRACT.to_string();
                        entry.manifest.units.clear();
                    }
                    entry
                })
                .collect()
        }

        /// `modules` taken as a node takes them, each a strict module of the
        /// trait its entry claims, refusing what `refuses` says of it; and
        /// what each was made to do, in their order.
        fn taken(
            modules: &[ModuleConfiguration],
            refuses: impl Fn(&str) -> Option<&'static str>,
        ) -> (Result<Libraries, Vec<String>>, Vec<Record>) {
            let mut records = Vec::new();
            let taken = Libraries::taken(modules, &mut |module, expected| {
                let plan = if holds_only_work_processes(module) {
                    Plan::WORK_PROCESS
                } else {
                    Plan::CONTRACT
                };
                let refuses = refuses(&module.name);
                let (loaded, record) = strict_unit::linked(Plan { refuses, ..plan }, expected);
                records.push(record);
                loaded
            });
            (taken, records)
        }

        #[test]
        fn each_module_starts_once_and_a_unit_stops_once_its_last_flow_is_let_go() {
            use process::{Arrival, Event, Instance};

            let modules = entries(&[("checks", CONTRACT), ("approves", WORK_PROCESS)]);
            let (libraries, records) = taken(&modules, |_| None);
            let libraries = libraries.expect("both start");
            let calls = |at: usize| records[at].calls();
            assert_eq!(calls(0), ["configure", "start"]);
            assert_eq!(calls(1), ["configure", "start"]);

            let ceiling = crate::budget::Ceiling::of(1 << 20);
            let first = libraries.flow(("approves", UNIT), ceiling).expect("a flow");
            let second = libraries
                .flow(("approves", UNIT), ceiling)
                .expect("another of the unit");
            let arrived = Event::Arrived(Arrival {
                message: 1,
                values: Vec::new(),
                keys: Vec::new(),
            });
            first
                .advance(&mut Instance::new(), &arrived, 0)
                .expect("a turn");
            let turned = ["configure", "start", "declared", "declared", "advance"];
            assert_eq!(calls(1), turned);

            drop(libraries);
            assert_eq!(calls(0), STARTED);
            drop(first);
            assert_eq!(calls(1), turned, "a flow still holds the unit started");
            drop(second);
            let stopped: Vec<&str> = turned.into_iter().chain(["stop", "destroy"]).collect();
            assert_eq!(calls(1), stopped);
        }

        #[test]
        fn a_module_refusing_its_lifecycle_leaves_none_started() {
            let modules = entries(&[
                ("checks", CONTRACT),
                ("refuses-start", WORK_PROCESS),
                ("refuses-configure", WORK_PROCESS),
                ("checks-after", CONTRACT),
            ]);
            let (libraries, records) = taken(&modules, |name| match name {
                "refuses-start" => Some("start"),
                "refuses-configure" => Some("configure"),
                _ => None,
            });
            let problems = libraries.expect_err("refused");
            assert_eq!(problems.len(), 2, "{problems:?}");
            assert!(
                problems[0].contains("'refuses-start'") && problems[0].contains("to start"),
                "{problems:?}"
            );
            assert!(
                problems[1].contains("'refuses-configure'") && problems[1].contains("to configure"),
                "{problems:?}"
            );
            // Asked to start, refused, and stopped all the same; never
            // started where configure was refused; every other let go.
            let calls: Vec<Vec<String>> = records.iter().map(Record::calls).collect();
            assert_eq!(calls[0], STARTED);
            assert_eq!(calls[1], STARTED);
            assert_eq!(calls[2], ["configure", "destroy"]);
            assert_eq!(calls[3], STARTED);
        }

        #[test]
        fn a_table_disagreeing_with_its_descriptor_is_never_configured() {
            let modules = entries(&[("approves", WORK_PROCESS)]);
            let mut records = Vec::new();
            let taken = Libraries::taken(&modules, &mut |_, expected| {
                let plan = Plan {
                    table: (1, 2),
                    ..Plan::WORK_PROCESS
                };
                let (loaded, record) = strict_unit::linked(plan, expected);
                records.push(record);
                loaded
            });
            let problems = taken.expect_err("refused");
            assert!(problems[0].contains("its table says 1.2"), "{problems:?}");
            assert_eq!(records[0].calls(), ["destroy"]);
        }
    }
}
