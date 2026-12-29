//! A Work Process design viewed, edited, checked and compiled for every
//! surface (ADR-0066; open problem 217): exported by xmip-core-operate
//! (`xmip_operate.h` section 31) and called by the command line.
//!
//! Nothing here is a design format's rule, and none is named. How a design
//! is drawn and edited and what it compiles to is its format's, a module
//! found among those the program carried and those of a path
//! ([`crate::provided`]) and asked through the C ABI; the unit a program is
//! built into is `xmip-core-process`'s (`process::generate`).

use std::path::Path;

use process::generate::{self, Origin};
use process::{DEFAULT_FORMAT, Refusal};

use crate::ffi::loaded_design_format::LoadedDesignFormat;
use crate::provided;

/// The format a design is read by, and where it is looked for.
#[derive(Clone, Copy, Debug, Default)]
pub struct Format<'a> {
    /// The word a design names it by; the default where none is named.
    pub named: Option<&'a str>,
    /// The folder whose libraries are asked after what the program carried.
    pub path: Option<&'a Path>,
}

impl Format<'_> {
    fn word(&self) -> &str {
        self.named.unwrap_or(DEFAULT_FORMAT)
    }

    fn found(&self) -> Result<LoadedDesignFormat, String> {
        provided::design_format(self.word(), self.path)
    }
}

/// The unit a design is compiled into: the design's file as the developer
/// names it, and the module's name and version.
#[derive(Clone, Copy, Debug)]
pub struct Named<'a> {
    pub design: &'a str,
    pub module: &'a str,
    pub version: (u32, u32, u32),
}

/// A module's version where none is given.
pub const FIRST_VERSION: (u32, u32, u32) = (0, 1, 0);

/// A Work Process unit a design compiled into, to be written: the folder,
/// named for its crate, and each file by its path there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unit {
    pub folder: String,
    pub files: [(&'static str, String); 3],
}

/// `design` as a designer draws it: JSON in its format's own shape.
///
/// # Errors
/// No such format is provided, or the design does not read.
pub fn view(design: &str, format: Format<'_>) -> Result<String, String> {
    format.found()?.view(design)
}

/// `design` with `edit`, JSON in its format's own shape, made to it.
///
/// # Errors
/// No such format is provided, or the edit or the design is refused.
pub fn edit(design: &str, edit: &str, format: Format<'_>) -> Result<String, String> {
    format.found()?.edit(design, edit)
}

/// What keeps `design` from compiling, each by the element it names; none
/// where it compiles.
///
/// # Errors
/// No such format is provided, or its module did not answer.
pub fn check(design: &str, format: Format<'_>) -> Result<Vec<Refusal>, String> {
    Ok(format.found()?.compile(design)?.err().unwrap_or_default())
}

/// `design` compiled into its Work Process unit.
///
/// # Errors
/// No such format is provided; the design does not compile, every refusal
/// said, one a line; or the module's name makes a crate cargo refuses
/// ([`generate::refusal`]).
pub fn compile(design: &str, named: &Named<'_>, format: Format<'_>) -> Result<Unit, String> {
    let program = format.found()?.compile(design)?.map_err(|refusals| {
        let said: Vec<String> = refusals.iter().map(Refusal::to_string).collect();
        said.join("\n")
    })?;
    let unit = generate::unit(
        &program,
        &Origin {
            design: named.design,
            format: format.word(),
            module: named.module,
            version: named.version,
        },
    )?;
    Ok(Unit {
        folder: generate::crate_name(named.module),
        files: [
            ("Cargo.toml", unit.cargo),
            ("src/lib.rs", unit.library),
            ("module.toml", unit.module),
        ],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use process_bpmn::Bpmn;

    const DESIGN: &str = "<definitions xmlns=\"http://www.omg.org/spec/BPMN/20100524/MODEL\" \
                          id=\"D\" targetNamespace=\"urn:example\"><process id=\"Orders\" \
                          isExecutable=\"true\"><startEvent id=\"S\"/><endEvent id=\"E\"/>\
                          <sequenceFlow id=\"F\" sourceRef=\"S\" targetRef=\"E\"/></process>\
                          </definitions>";

    const ORDERS: Named<'static> = Named {
        design: "orders.bpmn",
        module: "orders-flow",
        version: FIRST_VERSION,
    };

    /// The default format, its module linked into this test and carried.
    fn carried() -> Format<'static> {
        provided::carry(process::export::design_format::<Bpmn>).expect("carried");
        Format::default()
    }

    #[test]
    fn a_design_is_viewed_edited_checked_and_compiled_through_a_carried_module() {
        let format = carried();
        let drawn = view(DESIGN, format).expect("drawn");
        assert!(drawn.contains(r#""process":"Orders""#), "{drawn}");
        let renamed = edit(
            DESIGN,
            r#"{"edit":"rename","id":"S","name":"Order in"}"#,
            format,
        )
        .expect("edited");
        assert!(renamed.contains("name=\"Order in\""), "{renamed}");
        assert_eq!(check(&renamed, format), Ok(Vec::new()));

        let unit = compile(&renamed, &ORDERS, format).expect("compiled");
        assert_eq!(unit.folder, "orders-flow");
        let [(cargo, manifest), (library, source), (module, entry)] = &unit.files;
        assert_eq!(
            (*cargo, *library, *module),
            ("Cargo.toml", "src/lib.rs", "module.toml")
        );
        assert!(manifest.contains("[package]"), "{manifest}");
        assert!(source.contains("export_work_process!"), "{source}");
        assert!(entry.contains("offline = true"), "{entry}");
    }

    #[test]
    fn a_design_that_does_not_compile_is_checked_by_element_and_refused_whole() {
        let format = carried();
        let flow = "<sequenceFlow id=\"F\" sourceRef=\"S\" targetRef=\"E\"/>";
        let broken = DESIGN.replace(flow, "");
        let problems = check(&broken, format).expect("checked");
        assert!(
            problems
                .iter()
                .any(|p| p.at == "S" && p.why.contains("leads nowhere")),
            "{problems:?}"
        );
        let refused = compile(&broken, &ORDERS, format).expect_err("refused");
        let every: Vec<String> = problems.iter().map(Refusal::to_string).collect();
        assert_eq!(refused, every.join("\n"));

        assert!(view("<not-bpmn/>", format).is_err_and(|why| !why.is_empty()));
        let unread = edit(DESIGN, r#"{"edit":"explode"}"#, format).expect_err("no edit");
        assert!(unread.starts_with("not a design edit: "), "{unread}");
    }

    /// No surface checks a module's name: a blank one and one cargo refuses
    /// are refused here, in the generator's words, and a name of any other
    /// characters compiles.
    #[test]
    fn a_module_name_cargo_refuses_is_refused_in_words() {
        let format = carried();
        let named = |module| Named { module, ..ORDERS };
        for (module, said) in [
            ("  ", "a Work Process unit needs a module name"),
            ("1st", "cannot begin with a digit"),
            ("fn", "is a Rust keyword"),
        ] {
            let refused = compile(DESIGN, &named(module), format).expect_err("refused");
            assert!(refused.contains(said), "{module:?}: {refused}");
        }
        let typed = Named {
            design: "a \"b\"\n.bpmn",
            ..named("Order \"flow\"")
        };
        let unit = compile(DESIGN, &typed, format).expect("compiled");
        assert_eq!(unit.folder, "order-flow");
        assert!(
            unit.files[2].1.contains(r#"name = "Order \"flow\"""#),
            "{unit:?}"
        );
    }

    #[test]
    fn a_format_no_module_provides_is_refused_naming_those_there_are() {
        let format = Format {
            named: Some("open-workflow"),
            ..carried()
        };
        let refused = view(DESIGN, format).expect_err("refused");
        assert_eq!(
            refused,
            "no Work Process design format 'open-workflow' is provided; there is bpmn"
        );
        let nowhere = Format {
            path: Some(Path::new("no/such/folder")),
            ..format
        };
        let refused = view(DESIGN, nowhere).expect_err("refused");
        assert!(refused.contains("folder: "), "{refused}");
    }
}
