//! How a Receive Location's Debatch splits a Message: by a delimiter, Xmip's
//! own unit, or by a unit of a module the node opened.

use crate::budget::Ceiling;
use crate::split::{Records, Split};

pub(crate) enum Debatching {
    /// Xmip's own, which splits as the bytes come, a record at a time.
    Delimited(Records),
    /// A loaded unit's, handed the Message whole.
    #[cfg(feature = "dynamic-loading")]
    Unit(std::sync::Arc<crate::ffi::loaded_content::ContentStep>),
}

impl Debatching {
    /// The delimiter's rules, where a Message is split as its bytes come.
    #[cfg_attr(
        not(feature = "dynamic-loading"),
        expect(clippy::unnecessary_wraps, reason = "a loaded unit has none")
    )]
    pub(crate) const fn delimited(&self) -> Option<&Records> {
        match self {
            Self::Delimited(records) => Some(records),
            #[cfg(feature = "dynamic-loading")]
            Self::Unit(_) => None,
        }
    }

    /// The splitting of one Message at a Location whose ceiling is `ceiling`.
    pub(crate) fn splitter(&self, ceiling: Ceiling) -> Box<dyn Split> {
        match self {
            Self::Delimited(records) => Box::new(records.bounded(ceiling.bytes()).splitter()),
            #[cfg(feature = "dynamic-loading")]
            Self::Unit(step) => Box::new(crate::ffi::loaded_content::ContentSplit::of(
                std::sync::Arc::clone(step),
                ceiling,
            )),
        }
    }
}
