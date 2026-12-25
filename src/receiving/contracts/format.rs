//! An undeclared Stream is Raw after both identity gates. A sender's
//! declaration is a claim, never permission to skip an assigned Contract.

use std::io::Read;
use std::sync::Arc;

use codec::charset::{Charset, Decoded};
use contract::{Contract, ContractFactory, media};
use message::Message;
use stream::Stream;
use xcore::ScalarValue;

use super::{Action, Contracts};
use crate::budget::Ceiling;
use crate::outcome::{Arrived, Refused};

/// Bare validators are linked by the program, never loaded from a sender's
/// header. Resolve them at startup, outside the per-Stream path.
#[derive(Clone, Default)]
pub(super) struct Formats(Arc<[Box<dyn Contract>]>);

impl Formats {
    pub(super) fn linked(factories: &[&dyn ContractFactory]) -> Self {
        let validators = factories
            .iter()
            .filter(|factory| {
                !matches!(factory.technology(), "regex" | "fixed-width" | "schematron")
            })
            .filter_map(|factory| factory.load("").ok())
            .collect();
        Self(validators)
    }

    fn find(&self, media: &str) -> Option<&dyn Contract> {
        let mut matching = self
            .0
            .iter()
            .filter(|v| v.descriptor().representation.eq_ignore_ascii_case(media));
        let first = matching.next()?;
        matching.next().is_none().then_some(first.as_ref())
    }
}

fn refused(reason: &'static str) -> Box<Arrived> {
    Box::new(Arrived::Refused {
        reason: Refused::Format(reason),
    })
}

fn token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

fn declared(message: &Message) -> Result<Option<&str>, Box<Arrived>> {
    if let Some(value) = message.context().get(transport::headers::PAYLOAD_TYPE) {
        return parse(value).map(Some);
    }
    let mut found = None;
    for (key, value) in message.context().iter() {
        let Some((_, name)) = key.split_once(".header.") else {
            continue;
        };
        if !name.eq_ignore_ascii_case("content-type") {
            continue;
        }
        if found.is_some() {
            return Err(refused("ambiguous Content-Type"));
        }
        found = Some(parse(value)?);
    }
    Ok(found)
}

// A quoted parameter can contain commas or semicolons. A second
// declaration outside quotes must never disappear behind a parameter.
fn parameters_valid(text: &str) -> bool {
    let Some((_, mut rest)) = text.split_once(';') else {
        return true;
    };
    loop {
        let Some((name, value)) = rest.split_once('=') else {
            return false;
        };
        if !token(name.trim()) {
            return false;
        }
        let value = value.trim_start();
        if let Some(quoted) = value.strip_prefix('"') {
            let mut chars = quoted.chars();
            loop {
                match chars.next() {
                    Some('"') => break,
                    Some('\\') if chars.next().is_some() => {}
                    None | Some('\r' | '\n') => return false,
                    _ => {}
                }
            }
            let tail = chars.as_str().trim_start();
            if tail.is_empty() {
                return true;
            }
            let Some(next) = tail.strip_prefix(';') else {
                return false;
            };
            rest = next;
        } else if let Some((bare, next)) = value.split_once(';') {
            if !token(bare.trim()) {
                return false;
            }
            rest = next;
        } else {
            return token(value.trim());
        }
    }
}

fn parse(value: &ScalarValue) -> Result<&str, Box<Arrived>> {
    let ScalarValue::Text(text) = value else {
        return Err(refused("non-text Content-Type"));
    };
    if !parameters_valid(text) {
        return Err(refused("invalid Content-Type parameters"));
    }
    let essence = media::essence(text);
    if !essence
        .split_once('/')
        .is_some_and(|(a, b)| token(a) && token(b))
    {
        return Err(refused("invalid Content-Type"));
    }
    Ok(essence)
}

impl Contracts {
    pub(super) fn recognize(
        &self,
        message: &Message,
        ceiling: Ceiling,
    ) -> Result<(), Box<Arrived>> {
        let Some(kind) = declared(message)? else {
            return Ok(());
        };
        if kind.eq_ignore_ascii_case("application/octet-stream") {
            return Ok(());
        }
        let source = &message.sections()[0].stream;
        let normalized = kind.to_ascii_lowercase();
        let kind = normalized.as_str();
        let base = if media::is_json(kind) {
            "application/json"
        } else if media::is_xml(kind) {
            "application/xml"
        } else {
            kind
        };

        // Only a validator of the original representation can replace this
        // check. A Port Contract after a conversion checks the new format.
        for step in &self.0 {
            match step.action.as_ref() {
                Action::Prepare(_) | Action::Debatch(_) | Action::Promote(_, _) => {}
                Action::Validate(check) => {
                    let expected = &check.descriptor().representation;
                    if expected.eq_ignore_ascii_case(kind) || expected.eq_ignore_ascii_case(base) {
                        return Ok(());
                    }
                    break;
                }
                Action::Transform(..) | Action::Demote(_) => break,
            }
        }
        if kind == "text/plain" {
            return text(source);
        }
        let check = self
            .1
            .find(kind)
            .or_else(|| self.1.find(base))
            .ok_or_else(|| refused("unsupported Content-Type"))?;
        if !matches!(
            check.descriptor().representation.as_str(),
            "application/json" | "application/xml" | "text/csv"
        ) {
            ceiling.admits(source.length()).map_err(|why| {
                Box::new(Arrived::Refused {
                    reason: Refused::Ceiling(why),
                })
            })?;
        }
        if check
            .validate(source)
            .is_ok_and(|r| r.valid && r.issues.is_empty())
        {
            Ok(())
        } else {
            Err(refused("content does not match the declared format"))
        }
    }
}

fn text(source: &Stream) -> Result<(), Box<Arrived>> {
    let failed = |why: std::io::Error| {
        Box::new(Arrived::Failed {
            reason: why.to_string(),
        })
    };
    let mut reader = source.reader().map_err(failed)?;
    let mut decoder = Charset::UTF_8.decoder();
    let mut input = [0; 4096];
    let mut output = [0; 4096];
    loop {
        let read = reader.read(&mut input).map_err(failed)?;
        let mut piece = &input[..read];
        loop {
            let (step, used, _) = decoder.decode(piece, &mut output, read == 0);
            match step {
                Decoded::Malformed(_) => return Err(refused("invalid UTF-8 text")),
                Decoded::InputEmpty => break,
                Decoded::OutputFull => piece = &piece[used..],
            }
        }
        if read == 0 {
            return Ok(());
        }
    }
}
