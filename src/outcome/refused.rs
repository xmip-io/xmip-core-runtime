//! Reasons a Receive Location or Port refuses a Stream.
use crate::budget::Over;
use identity::authenticate::Refusal;
use identity::authorize::Decision;
use identity::identify::Presented;
use route::SourceError;
use std::fmt;

/// Why a Stream never began a Journey.
#[derive(Clone, Debug)]
pub enum Refused {
    /// The arrival carried something this mechanism recognizes and could not
    /// read — a malformed certificate, a truncated envelope.
    ///
    /// Distinct from carrying nothing, which is ordinary and reaches the
    /// circumstance instead.
    Identification(String),
    /// The secret was not accepted, or not accepted here: why, and the
    /// claim the gate was handed, with its layer and how it was established
    /// (ADR-0019 clauses 5 and 8), so the refused attempt is audited as the
    /// transport event ADR-0013 clause 1 makes it. Its proof never leaves
    /// the gate: what is kept of it is its mechanism, value and provenance.
    Authentication(Refusal, Box<Presented>),
    /// Verified, and not permitted to post here.
    Authorization(Decision),
    /// Verified and permitted, and a property a Subscription's filter names
    /// cannot be read: bytes where text is compared, or a prefix no loaded
    /// route technology provides (ADR-0046, amended 2026-09-24).
    Promotion(SourceError),
    /// A sender supplied an unsupported or malformed representation.
    Format(&'static str),
    /// A named receive Contract refused this Message before publication.
    Contract(String),
    /// Verified and permitted, and above its Receive Location's ceiling: a
    /// large Message at a Location that takes none, read no further than
    /// its ceiling and a byte (open problem 256), or one a step must hold
    /// whole at a Location that takes them (open problems 38 and 50). Never
    /// read whole, its sender refused and so still answering for it (the
    /// owner, 2026-12-02).
    Ceiling(Over),
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Format(detail) => f.write_str(detail),
            Self::Identification(detail) | Self::Contract(detail) => write!(f, "{detail}"),
            Self::Authentication(refusal, _) => write!(f, "{refusal}"),
            Self::Authorization(decision) => write!(f, "{decision}"),
            Self::Promotion(error) => write!(f, "{error}"),
            Self::Ceiling(over) => write!(f, "{over}"),
        }
    }
}
