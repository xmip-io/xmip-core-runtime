//! The promote trait of a loaded module, driven through its table
//! (`include/xmip_module.h` section 14; ADR-0066, amendment 2026-10-22;
//! ADR-0075).
//!
//! A Promote unit reads values out of a Message's content into its context,
//! at receive. This is the host side of its call: the content handed in
//! through a `XmipReader`, and each value the unit hands the host's sink
//! copied out as the `ScalarValue` it is. How its module is held and a step
//! of it opened is `super::loaded_step`'s, every step unit's.
#![expect(
    unsafe_code,
    reason = "the promote trait is called through a module's table (header \
              section 14), in the runtime's one C boundary folder (ADR-0050)"
)]

use std::ffi::c_void;
use std::fmt;
use std::io::Read;
use std::num::ParseFloatError;
use std::str::Utf8Error;
use std::sync::Arc;

use abi::ffi::{PromotionSink, Reader, Slice, Str, status, value_kind};
use node::Stage;
use xcore::ScalarValue;
use xcore::settings::Given;

use crate::ffi::lent::{lent, read_str};
use crate::ffi::lifecycle::Undriven;
use crate::ffi::loaded_step::{Opened, Source, StepModule};

type Promote =
    unsafe extern "C" fn(*mut c_void, *mut c_void, *const Reader, *const PromotionSink) -> i32;

/// One step opened of a loaded Promote unit.
#[derive(Debug)]
pub struct PromoteStep {
    opened: Opened,
    promote: Promote,
}

impl PromoteStep {
    /// The Promote unit of `module` opened for one step entry at `stage`,
    /// with its settings `given` as read through the unit's declaration,
    /// every default filled in.
    ///
    /// # Errors
    /// A module of another trait, a table that carries no `open` or no
    /// `promote`, or the unit's refusal, with why.
    pub fn open(
        module: Arc<StepModule>,
        stage: Stage,
        given: &[(String, Given)],
    ) -> Result<Self, String> {
        let table = module.promotes()?;
        let promote = table
            .promote
            .ok_or_else(|| Undriven::Missing(module.module().descriptor(), "promote"))?;
        let calls = (table.open, table.release);
        Ok(Self {
            opened: Opened::of(module, calls, stage, given)?,
            promote,
        })
    }

    /// The values the unit promotes from `content`, each under its
    /// property, in the order it handed them.
    ///
    /// # Errors
    /// The unit's own status with why, a value handed in a kind the header
    /// does not give a promoted value, or the content could not be read.
    pub fn promote(&self, content: &mut dyn Read) -> Result<Vec<(String, ScalarValue)>, String> {
        let module = self.opened.module();
        let mut source = Source::of(content);
        let reader = source.lent();
        let mut gathered = Gathered::default();
        let sink = PromotionSink {
            ctx: (&raw mut gathered).cast(),
            promoted: Some(take_promoted),
        };
        // SAFETY: `source`, `reader`, `gathered` and `sink` live across the
        // call and the unit may keep none of them; the step came from this
        // table's own `open` and is not yet released.
        let answer = unsafe {
            (self.promote)(
                module.state(),
                self.opened.step(),
                &raw const reader,
                &raw const sink,
            )
        };
        if let Some(why) = source.failure() {
            return Err(why.to_string());
        }
        if let Some(refused) = gathered.refused {
            return Err(format!("{}: {refused}", module.descriptor()));
        }
        self.opened.judged("promote", answer)?;
        Ok(gathered.values)
    }
}
/// What the sink was handed during one `promote`, or the first thing it
/// refused.
#[derive(Default)]
struct Gathered {
    values: Vec<(String, ScalarValue)>,
    refused: Option<Unpromoted>,
}

/// Why a promoted value is not one the context holds.
#[derive(Debug, PartialEq, Eq)]
enum Unpromoted {
    /// Its bytes are not UTF-8.
    NotUtf8(Utf8Error),
    /// A boolean that reads neither `true` nor `false`: what it reads.
    Boolean(String),
    /// A number that reads as none: what it reads, and why not as a
    /// decimal.
    Number(String, ParseFloatError),
    /// A kind the header gives no promoted value.
    Kind(i32),
}

impl fmt::Display for Unpromoted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotUtf8(error) => write!(f, "a promoted value is not UTF-8 ({error})"),
            Self::Boolean(read) => write!(f, "a promoted boolean reads '{read}'"),
            Self::Number(read, error) => write!(f, "a promoted number reads '{read}' ({error})"),
            Self::Kind(kind) => write!(
                f,
                "a promoted value is of kind {kind}; a Promote unit hands a boolean, a number, \
                 text or bytes (header section 14)"
            ),
        }
    }
}

impl std::error::Error for Unpromoted {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::NotUtf8(error) => Some(error),
            Self::Number(_, error) => Some(error),
            Self::Boolean(_) | Self::Kind(_) => None,
        }
    }
}

/// The host's sink: each value copied out as the call hands it, borrowed
/// for that call alone (header section 14).
unsafe extern "C" fn take_promoted(
    ctx: *mut c_void,
    property: Str<'_>,
    kind: i32,
    value: Slice<'_>,
) -> i32 {
    abi::guarded(status::PANIC, || {
        if ctx.is_null() || (value.ptr.is_null() && value.len > 0) {
            return status::INVALID;
        }
        // SAFETY: `ctx` is the `Gathered` that `promote` above keeps on its
        // stack across the one call it hands this sink to.
        let gathered = unsafe { &mut *ctx.cast::<Gathered>() };
        // SAFETY: the header lends `value` for this call; copied below.
        let bytes = unsafe { lent(value) };
        match scalar(kind, bytes) {
            Ok(scalar) => {
                // SAFETY: the header lends `property` for this call, and it
                // is copied here.
                let property = unsafe { read_str(property) };
                gathered.values.push((property, scalar));
                status::OK
            }
            Err(why) => {
                gathered.refused.get_or_insert(why);
                status::INVALID
            }
        }
    })
}

/// A promoted value as the context holds it, from its kind and its bytes
/// written as section 10 writes a leaf.
fn scalar(kind: i32, bytes: &[u8]) -> Result<ScalarValue, Unpromoted> {
    let text = || str::from_utf8(bytes).map_err(Unpromoted::NotUtf8);
    match kind {
        value_kind::BOOL => match text()? {
            "true" => Ok(ScalarValue::Bool(true)),
            "false" => Ok(ScalarValue::Bool(false)),
            other => Err(Unpromoted::Boolean(other.to_string())),
        },
        value_kind::NUMBER => {
            let written = text()?;
            written
                .parse::<i64>()
                .map(ScalarValue::Integer)
                .or_else(|_| written.parse::<f64>().map(ScalarValue::Decimal))
                .map_err(|error| Unpromoted::Number(written.to_string(), error))
        }
        value_kind::STRING => Ok(ScalarValue::Text(context::property::word(text()?))),
        value_kind::BINARY => Ok(ScalarValue::Binary(bytes.to_vec())),
        other => Err(Unpromoted::Kind(other)),
    }
}

#[cfg(test)]
mod tests;
