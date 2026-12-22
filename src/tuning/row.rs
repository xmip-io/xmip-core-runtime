//! How a `[tuning]` row is written in its declaration (`super::declared`):
//! a duration or a count either direction reads, its default the constant
//! beside the code it bounds, or worked out where it is left out; or what
//! the node favors (`super::favor`), one of its words.

use std::time::Duration;

use xcore::settings::{Applies, Fixed, Kind, Presence, Setting};

/// A duration either direction reads, its default the constant beside the
/// code it bounds: the Storage client's and node's, the operate plane's, the
/// sync plane's (`xcluster::timing`) and the connect's.
pub(super) const fn duration(
    name: &'static str,
    default: Duration,
    meaning: &'static str,
) -> Setting {
    Setting {
        name,
        kind: Kind::Duration,
        presence: Presence::Default(Fixed::Duration(default)),
        meaning,
        applies: Applies::Both,
    }
}

/// A duration calculated from peer measurements unless explicitly set.
pub(super) const fn measured(name: &'static str, meaning: &'static str) -> Setting {
    Setting {
        name,
        kind: Kind::Duration,
        presence: Presence::Optional,
        meaning,
        applies: Applies::Both,
    }
}

/// A count either direction reads, from `minimum` to `maximum`, its default
/// the constant beside the code it bounds.
pub(super) const fn count(
    name: &'static str,
    (minimum, maximum): (i64, i64),
    default: usize,
    meaning: &'static str,
) -> Setting {
    Setting {
        name,
        kind: Kind::Integer { minimum, maximum },
        presence: Presence::Default(Fixed::Integer(as_integer(default))),
        meaning,
        applies: Applies::Both,
    }
}

/// A count either direction reads, from `minimum` to `maximum`, that may be
/// left out: its default is worked out from the rest of the node's tuning
/// where it is, its meaning saying how.
pub(super) const fn persistence(name: &'static str, meaning: &'static str) -> Setting {
    Setting {
        name,
        kind: Kind::Boolean,
        presence: Presence::Optional,
        meaning,
        applies: Applies::Both,
    }
}

pub(super) const fn optional(
    name: &'static str,
    (minimum, maximum): (i64, i64),
    meaning: &'static str,
) -> Setting {
    Setting {
        name,
        kind: Kind::Integer { minimum, maximum },
        presence: Presence::Optional,
        meaning,
        applies: Applies::Both,
    }
}

/// One of `choices` either direction reads, its default the first of them.
pub(super) const fn choice(
    name: &'static str,
    choices: &'static [&'static str],
    meaning: &'static str,
) -> Setting {
    Setting {
        name,
        kind: Kind::Choice { choices },
        presence: Presence::Default(Fixed::Text(choices[0])),
        meaning,
        applies: Applies::Both,
    }
}

/// A count as the declaration writes its default.
#[expect(
    clippy::cast_possible_wrap,
    reason = "a declared default is a constant of the code, far below i64::MAX"
)]
pub(super) const fn as_integer(count: usize) -> i64 {
    count as i64
}
