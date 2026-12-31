//! Units written over `abi::export::Unit` and linked into the test, called
//! through the C table as a library's are.

use std::io::Read;

use abi::UnitCapability;
use abi::export::{Call, Identity, Unit, create};
use abi::ffi::{Host, Module};
use message::{XmipMessageSection, XmipMessageTreatment};
use xcore::settings::given;
use xcore::{SectionId, XmipMessageId, XmipStreamId};

use super::*;
use crate::ffi::loaded_module::LoadedModule;
use crate::ffi::loaded_step::expectation;

/// Its content between the setting `mark` and the context's `Customer`, or
/// a Message for each line where it is called as a Debatch; content of `!`
/// alone is refused, and of `?` panics.
struct Marked {
    stage: String,
    mark: String,
}

impl Unit for Marked {
    fn open(stage: &str, settings: &str) -> Result<Self, String> {
        let read: serde_json::Value =
            serde_json::from_str(settings).map_err(|why| why.to_string())?;
        let mark = read["mark"].as_str().ok_or("the step gives no mark")?;
        Ok(Self {
            stage: stage.to_string(),
            mark: mark.to_string(),
        })
    }

    fn apply(&self, call: &mut Call<'_>) -> Result<(), String> {
        let mut text = String::new();
        let read = call.content.read_to_string(&mut text);
        read.map_err(|why| why.to_string())?;
        let write = |bytes: &str| {
            let written = call.output.write(bytes.as_bytes());
            written.map_err(|why| why.to_string())
        };
        if self.mark == "lines" {
            for line in text.lines() {
                write(line)?;
                call.output.part().map_err(|why| why.to_string())?;
            }
            return Ok(());
        }
        match text.as_str() {
            "!" => Err("it is refused".to_string()),
            "?" => fault(),
            _ => {
                let customer = call.context.value("Customer").unwrap_or_default();
                write(&format!("{} {} {text} {customer}", self.stage, self.mark))
            }
        }
    }
}

/// The fault of a unit that does not answer.
fn fault() -> ! {
    panic!("a unit's own fault")
}

unsafe fn made(host: *const Host<'_>, out: *mut Module<'_>, capability: UnitCapability) -> i32 {
    let identity = Identity {
        capability,
        unit: "Marked",
        version: (0, 1, 0),
    };
    // SAFETY: the host's pointers are passed through unchanged.
    unsafe { create::<Marked>(host, out, identity) }
}

unsafe extern "C" fn transforms(host: *const Host<'_>, out: *mut Module<'_>) -> i32 {
    // SAFETY: as `made`.
    unsafe { made(host, out, UnitCapability::Transform) }
}

unsafe extern "C" fn debatches(host: *const Host<'_>, out: *mut Module<'_>) -> i32 {
    // SAFETY: as `made`.
    unsafe { made(host, out, UnitCapability::Debatch) }
}

fn transforming() -> Arc<StepModule> {
    let expected = expectation(UnitCapability::Transform);
    let module = LoadedModule::linked(transforms, &expected).expect("taken at trait 1.0");
    StepModule::started(module).expect("configured and started")
}

fn message() -> XmipMessage {
    let stream = stream::XmipStream::new(XmipStreamId::new(1), Vec::new(), None);
    let context = Context::new().with_value("Customer", xcore::ScalarValue::Integer(7));
    let section = XmipMessageSection {
        section_id: SectionId::new(3),
        name: None,
        stream,
        contract: None,
    };
    let treatment = XmipMessageTreatment::BUSINESS;
    XmipMessage::received(XmipMessageId::new(2), vec![section], context, treatment)
}

#[test]
fn a_loaded_unit_reads_the_content_and_the_context_and_writes_the_content() {
    let step = ContentStep::open(transforming(), Stage::Send, &[given("mark", "<")]);
    let step = step.expect("a step opens");
    let mut out = Vec::new();
    step.transform(&message(), &mut &b"order"[..], &mut out)
        .expect("transforms");
    assert_eq!(out, b"send < order 7");
    out.clear();
    step.prepare(&mut &b"order"[..], &mut out)
        .expect("prepares");
    assert_eq!(out, b"send < order ");
}

#[test]
fn a_loaded_units_refusal_and_panic_are_answered_and_its_step_goes_on() {
    let refused = ContentStep::open(transforming(), Stage::Receive, &[]).expect_err("refused");
    assert!(refused.contains("the step gives no mark"), "{refused}");
    let step = ContentStep::open(transforming(), Stage::Receive, &[given("mark", "<")]);
    let step = step.expect("a step opens");
    let mut out = Vec::new();
    for (content, why) in [("!", "it is refused"), ("?", "apply")] {
        let refused = step
            .transform(&message(), &mut content.as_bytes(), &mut out)
            .expect_err("refused");
        assert!(refused.to_string().contains(why), "{refused}");
    }
    let mut full = io::Cursor::new([0_u8; 4]);
    let refused = step.prepare(&mut &b"order"[..], &mut full);
    assert!(
        refused.is_err(),
        "the node takes no more than it has room for"
    );
    step.prepare(&mut &b"order"[..], &mut out)
        .expect("the step goes on");
}

#[test]
fn a_loaded_debatch_splits_a_message_within_the_ceiling() {
    let expected = expectation(UnitCapability::Debatch);
    let module = LoadedModule::linked(debatches, &expected).expect("taken at trait 1.0");
    let module = StepModule::started(module).expect("configured and started");
    let step = ContentStep::open(module, Stage::Receive, &[given("mark", "lines")]);
    let step = Arc::new(step.expect("a step opens"));
    let split = |ceiling, chunks: [&str; 2]| {
        let mut split = ContentSplit::of(Arc::clone(&step), Ceiling::of(ceiling));
        let mut records = Vec::new();
        for chunk in chunks {
            split.feed(chunk.as_bytes(), &mut records);
        }
        assert_eq!(records, [], "it is split once whole");
        split.end(&mut records);
        records
    };
    let part = |text: &str| Record::Part(text.into());
    let refused = |why: &str| Record::Refused(why.into());
    assert_eq!(split(64, ["a\nb", "c\n\nd"])[..2], [part("a"), part("bc")]);
    assert_eq!(split(64, ["a\nb", "c\n\nd"])[2], refused("empty record"));
    let over = "the Message exceeds what a loaded Debatch unit is given whole";
    assert_eq!(split(3, ["a\nb", "c"]), [refused(over)]);
}
