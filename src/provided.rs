//! What a program can use, asked in one enumeration (ADR-0025, amendment
//! 2026-12-06; open problem 217): the modules the program links and carried
//! here, and those the libraries of a path hold, every one asked through the
//! same C ABI, opened and judged by the one loader (`ffi::loaded_module`,
//! `ffi::probed`). No list of names is kept: what a module provides is its
//! own descriptor's to say, so a technology is found by the trait and the
//! standard it answers, and this names none.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use abi::ModuleDescriptor;
use abi::ffi::CreateModuleFn;
use xcore::lock::Locked;

use crate::ffi::loaded_design_format::{self, DESIGN_FORMAT, LoadedDesignFormat};
use crate::ffi::loaded_module::LoadedModule;
use crate::ffi::probed::{self, Probed};

/// The modules the program carried, in the order carried, each once by its
/// descriptor.
static CARRIED: Mutex<Vec<(ModuleDescriptor, CreateModuleFn)>> = Mutex::new(Vec::new());

/// A module found, and what it says when asked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Provided {
    /// The library holding it; `None` where the program links it.
    pub library: Option<PathBuf>,
    pub probed: Probed,
}

/// Where a module is made.
enum Source {
    Linked(CreateModuleFn),
    Library(PathBuf),
}

impl Source {
    fn probed(&self) -> Probed {
        match self {
            Self::Linked(create) => probed::linked(*create),
            Self::Library(path) => probed::probe(path),
        }
    }

    fn opened(&self, expected: &abi::Expectation) -> Result<LoadedModule, String> {
        match self {
            Self::Linked(create) => LoadedModule::linked(*create, expected),
            Self::Library(path) => LoadedModule::open(path, expected),
        }
    }
}

/// Carry the module whose entrypoint is `create`, linked into the program
/// for as long as it runs: from now on it is found as one on a path is. One
/// carried already is there once.
///
/// # Errors
/// The host refuses it, in the words a probe says.
pub fn carry(create: CreateModuleFn) -> Result<(), String> {
    let asked = probed::linked(create);
    let descriptor = match asked.descriptor {
        Some(descriptor) if asked.refusal.is_empty() => descriptor,
        _ => return Err(asked.refusal),
    };
    let mut carried = CARRIED.locked();
    if !carried.iter().any(|(held, _)| *held == descriptor) {
        carried.push((descriptor, create));
    }
    drop(carried);
    Ok(())
}

/// Every module the program carried, then every library in the folder
/// `path` itself, by its name, each asked what it is: one the host refuses,
/// or that is no module, is there with why.
///
/// # Errors
/// `path` cannot be read, naming it.
pub fn provided(path: Option<&Path>) -> Result<Vec<Provided>, String> {
    Ok(sources(path)?
        .into_iter()
        .map(|source| {
            let probed = source.probed();
            let library = match source {
                Source::Linked(_) => None,
                Source::Library(path) => Some(path),
            };
            Provided { library, probed }
        })
        .collect())
}

/// The design format whose standard is `word`, in any case, from the first
/// module that holds one: what the program carried before what is in `path`.
///
/// # Errors
/// No module holds it, every design format there is named; or `path` cannot
/// be read, or the module holding it does not start.
pub fn design_format(word: &str, path: Option<&Path>) -> Result<LoadedDesignFormat, String> {
    let mut known = Vec::new();
    for source in sources(path)? {
        let probed = source.probed();
        let conforms = probed.conforms();
        let Some(descriptor) = probed.descriptor else {
            continue;
        };
        if !conforms || descriptor.module != DESIGN_FORMAT {
            continue;
        }
        if descriptor.standard.eq_ignore_ascii_case(word) {
            let module = source.opened(&loaded_design_format::expectation())?;
            return LoadedDesignFormat::started(module);
        }
        known.push(descriptor.standard);
    }
    let there = if known.is_empty() {
        "there is none".to_string()
    } else {
        format!("there is {}", known.join(", "))
    };
    Err(format!(
        "no Work Process design format '{word}' is provided; {there}"
    ))
}

/// Each place a module is made: what the program carried, then the
/// libraries in `path`.
fn sources(path: Option<&Path>) -> Result<Vec<Source>, String> {
    let mut sources: Vec<Source> = CARRIED
        .locked()
        .iter()
        .map(|(_, create)| Source::Linked(*create))
        .collect();
    if let Some(path) = path {
        let found = libraries(path).map_err(|why| format!("{}: {why}", path.display()))?;
        sources.extend(found.into_iter().map(Source::Library));
    }
    Ok(sources)
}

/// The files in `folder` this platform names as a module's library
/// (`xmip_module.h` section 1), by their names.
fn libraries(folder: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(folder)? {
        let path = entry?.path();
        if path.is_file() && is_library(&path) {
            found.push(path);
        }
    }
    found.sort_unstable();
    Ok(found)
}

/// Whether `path`'s file is named as this platform names a library.
fn is_library(path: &Path) -> bool {
    path.file_stem()
        .and_then(|stem| stem.to_str())
        .and_then(|stem| stem.strip_prefix(std::env::consts::DLL_PREFIX))
        .is_some_and(|module| {
            path.file_name()
                .is_some_and(|name| *name == *abi::boundaries::library_file_name(module))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use process_bpmn::Bpmn;

    /// The library `examples/design_format.rs` is built into: `cargo test`
    /// builds it.
    fn built() -> PathBuf {
        let file = abi::boundaries::library_file_name("design_format");
        file::built::found(Path::new("examples").join(&file)).unwrap_or_else(|| {
            panic!(
                "no {file} above the test program: first, cargo build --example \
                     design_format (cargo test builds it)"
            )
        })
    }

    /// One enumeration answers a module the program links and the same one
    /// in a library on a path alike; what is no module is there with why,
    /// and a file of another name is not opened.
    #[test]
    fn a_path_is_asked_with_what_the_program_carried_and_says_what_is_no_module() {
        carry(process::export::design_format::<Bpmn>).expect("carried");
        carry(process::export::design_format::<Bpmn>).expect("carried again");
        let folder = file::temporary::Folder::new("runtime-provided");
        let library = folder.join(abi::boundaries::library_file_name("formats"));
        std::fs::copy(built(), &library).expect("the library on the path");
        let broken = folder.join(abi::boundaries::library_file_name("broken"));
        std::fs::write(&broken, b"no library").expect("written");
        std::fs::write(folder.join("notes.txt"), b"no library").expect("written");

        let found = provided(Some(&folder)).expect("read");
        let (linked, on_path): (Vec<_>, Vec<_>) =
            found.into_iter().partition(|one| one.library.is_none());
        let [linked] = linked.as_slice() else {
            panic!("carried twice, there once: {linked:?}");
        };
        let [refused, loaded] = on_path.as_slice() else {
            panic!("two libraries: {on_path:?}");
        };
        assert_eq!(refused.library.as_ref(), Some(&broken));
        assert!(!refused.probed.loaded(), "{refused:?}");
        assert_eq!(loaded.library.as_ref(), Some(&library));
        assert!(loaded.probed.conforms(), "{loaded:?}");
        assert_eq!(loaded.probed.descriptor, linked.probed.descriptor);
        let descriptor = loaded.probed.descriptor.as_ref().expect("asked");
        assert_eq!(
            (descriptor.module.as_str(), descriptor.standard.as_str()),
            (DESIGN_FORMAT, process_bpmn::FORMAT)
        );
    }

    #[test]
    fn a_design_format_is_opened_from_its_library_and_asked() {
        let format = Source::Library(built())
            .opened(&loaded_design_format::expectation())
            .and_then(LoadedDesignFormat::started)
            .expect("opened");
        let design = include_str!("../examples/approval_unit.bpmn");
        let program = format.compile(design).expect("answered").expect("compiles");
        assert_eq!(program.name, crate::fixture::EXAMPLE_UNIT);
        assert!(
            format
                .view(design)
                .is_ok_and(|drawn| drawn.contains("nodes"))
        );
    }

    #[test]
    fn a_module_the_host_refuses_is_not_carried() {
        #[derive(Default)]
        struct Nameless;
        impl process::DesignFormat for Nameless {
            fn format(&self) -> &'static str {
                ""
            }
            fn provider(&self) -> &'static str {
                "example"
            }
            fn version(&self) -> (u32, u32, u32) {
                (1, 0, 0)
            }
            fn view(&self, _: &str) -> Result<String, String> {
                Ok(String::new())
            }
            fn edit(&self, design: &str, _: &str) -> Result<String, String> {
                Ok(design.to_string())
            }
            fn compile(
                &self,
                _: &str,
                _: &dyn process::LocalResources,
            ) -> Result<process::Program, Vec<process::Refusal>> {
                Err(Vec::new())
            }
        }
        let refused = carry(process::export::design_format::<Nameless>).expect_err("refused");
        assert!(refused.contains("names no standard"), "{refused}");
    }
}
