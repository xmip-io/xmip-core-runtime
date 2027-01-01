//! Feed the splitter incrementally across ordered Sections.
use super::{Arrived, Kept, Record, Runtime, Split, Staged, XmipMessage, XmipStreamId, split};
use std::io::Read;

// Valid records already have an ordered descriptor for cleanup. Only
// refusals need extra positions to reconstruct the complete input order.
#[derive(Default)]
pub(super) struct Framing {
    pub(super) count: i64,
    pub(super) errors: std::collections::VecDeque<(i64, String)>,
}

pub(super) fn read(
    runtime: &Runtime<'_>,
    parent: &XmipMessage,
    splitter: &mut dyn Split,
    stage: &mut Staged,
    check_contracts: bool,
) -> Result<Framing, String> {
    let mut framing = Framing::default();
    visit(runtime, parent, splitter, |record| {
        stage.keep()?;
        let Some(record) = record else { return Ok(()) };
        framing.count = framing.count.checked_add(1).ok_or("too many records")?;
        // Reserve space for the result, including positions in a failure report.
        stage.charge(size_of::<XmipMessage>() + size_of::<Arrived>() + size_of::<u128>())?;
        match record {
            Record::Part(bytes) => {
                if check_contracts || framing.errors.is_empty() {
                    stage.charge(size_of::<Kept>())?;
                    stage.save(XmipStreamId::new(runtime.ids.next_u128()), bytes.into())?;
                }
            }
            Record::Refused(why) => {
                stage.charge(why.len().saturating_add(size_of::<(i64, String)>()))?;
                framing.errors.push_back((framing.count, why));
            }
        }
        Ok(())
    })?;
    Ok(framing)
}

pub(super) fn visit(
    runtime: &Runtime<'_>,
    parent: &XmipMessage,
    splitter: &mut dyn Split,
    mut take: impl FnMut(Option<Record>) -> Result<(), String>,
) -> Result<(), String> {
    // Even a chunk containing only delimiters can emit one diagnostic per byte.
    let window = runtime.chunk.max(1).div_ceil(size_of::<Record>());
    let mut buffer = vec![0; window];
    let mut ready = Vec::new();
    for (number, section) in parent.sections().iter().enumerate() {
        let mut input = section
            .stream()
            .utf8_reader()
            .map_err(|why| why.to_string())?;
        loop {
            take(None)?;
            let n = input.read(&mut buffer).map_err(|why| why.to_string())?;
            if n == 0 {
                if number + 1 == parent.sections().len() {
                    splitter.end(&mut ready);
                    for record in ready.drain(..) {
                        take(Some(record))?;
                    }
                }
                break;
            }
            let mut chunk = &buffer[..n];
            while !chunk.is_empty() {
                split::advance(splitter, &mut chunk, &mut ready)?;
                for record in ready.drain(..) {
                    take(Some(record))?;
                }
            }
        }
    }
    Ok(())
}
