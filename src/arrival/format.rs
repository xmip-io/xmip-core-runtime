//! Validate the declaration itself once, before a possible Debatch.
//! Payload bytes are read only by configured steps, never by a header.

use contract::media;
use message::XmipMessage;
use xcore::ScalarValue;

use crate::outcome::Refused;

fn token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

pub(super) fn check(message: &XmipMessage) -> Result<(), Refused> {
    if let Some(value) = message.context().get(context::property::PAYLOAD_TYPE) {
        return parse(value);
    }
    let mut found = false;
    for (key, value) in message.context().iter() {
        let Some((_, name)) = context::property::header_of(key) else {
            continue;
        };
        if !name.eq_ignore_ascii_case(codec::header::CONTENT_TYPE) {
            continue;
        }
        if found {
            return Err(Refused::Format("ambiguous Content-Type"));
        }
        parse(value)?;
        found = true;
    }
    Ok(())
}

// A quoted parameter can contain commas or semicolons. A second
// declaration outside quotes must never disappear behind a parameter.
fn parameters_valid(text: &str) -> bool {
    let Some((_, mut rest)) = text.split_once(';') else {
        return true;
    };
    loop {
        // A parameter may be empty: `text/plain;` and `a/b; ;c=d` are well
        // formed (RFC 9110 5.6.6).
        rest = rest.trim_start_matches([';', ' ', '\t']);
        if rest.is_empty() {
            return true;
        }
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

fn parse(value: &ScalarValue) -> Result<(), Refused> {
    let ScalarValue::Text(text) = value else {
        return Err(Refused::Format("non-text Content-Type"));
    };
    if !parameters_valid(text) {
        return Err(Refused::Format("invalid Content-Type parameters"));
    }
    let essence = media::essence(text);
    if !essence
        .split_once('/')
        .is_some_and(|(a, b)| token(a) && token(b))
    {
        return Err(Refused::Format("invalid Content-Type"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_parameter_is_well_formed_and_a_nameless_or_valueless_one_is_not() {
        for text in [
            codec::mime::PLAIN_TEXT,
            "text/plain;",
            "text/plain; ",
            "text/plain;;",
            "text/plain; ;charset=utf-8",
            "text/plain;charset=utf-8;",
            "text/plain;charset=\"utf-8\"; ;",
        ] {
            assert!(parameters_valid(text), "{text}");
        }
        for text in [
            "text/plain;charset",
            "text/plain;=utf-8",
            "text/plain;charset=",
            "text/plain;charset=;",
            "text/plain;charset=utf-8;boundary",
            "text/plain;charset=utf-8, text/html;",
        ] {
            assert!(!parameters_valid(text), "{text}");
        }
    }
}
