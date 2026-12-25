//! What each Location presents to the party it connects to, resolved once as
//! its node starts (ADR-0019 clause 3, amendments 2026-12-03 and
//! 2026-12-04; ADR-0006).
//!
//! A Send Location presents the first holder found on it, its Send Port,
//! its Send Port Group, then the Xmip Sending Process
//! (`configure::presenting::presents`, the one reading every surface shows
//! too). What of that holder is handed to its technology is decided here,
//! by where the technology's protocol carries an identity
//! (`transport::Configured::FRAMES`) and the presenters the program links,
//! each the outward side of one mechanism, its module's (the owner,
//! 2026-12-04: *outwards we just have to present an identity*): the
//! Location's own secret, as it is or in the forms its technology names for
//! it; every `send` identity of a Party whose mechanism a linked presenter
//! presents in one of those frames, in the order the Party declares them,
//! each with its own secret; Xmip's own certificate, the node's `[operate]`
//! certificate and key (ADR-0034, the `node` purpose, which authenticates
//! a client as well as a server), where the technology carries a TLS
//! client certificate, a presenter of one is linked, and the node names
//! one. A Party named on the Send Location that its technology presents
//! nothing of refuses the node, in words; one named on a Send Port or
//! Group is passed over there, as is Xmip's own.
//!
//! A polling Receive Location can present its Party or its own Secret.
//! Parties in accept.party identify callers only.
//!
//! No secret is read here, nor kept: each is read by name as its technology
//! connects (`transport::Secured`). What is resolved — whose, at which
//! level, and each identity by its mechanism, value and secret's name — is
//! the [`Presentation`] the departure records and every surface shows.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use authenticate::present::Presenters;
use configure::presenting::{Holder, OWN, Presents};
use configure::{ConfiguredLocation, PartyConfiguration};
use send::SendLevel;
use transport::{Form, Frame, Presented, Presenting, Secured};
use xcore::{Failure, Mechanism, Purpose, Secret, SecretKind, SecretName, Secrets};

use crate::execution_tree::ExecutionTree;

/// Xmip's own certificate: the node's `[operate]` certificate chain and its
/// key, read from their files as each connection is made, so a certificate
/// renewed in place reaches the next connection.
#[derive(Debug)]
pub struct OwnCertificate {
    certificate: PathBuf,
    key: PathBuf,
}

impl OwnCertificate {
    /// The `[operate]` certificate and key the configuration at `base`'s
    /// document names; none where it names no pair.
    #[must_use]
    pub fn configured(
        operate: Option<&configure::OperateConfiguration>,
        base: &Path,
    ) -> Option<Self> {
        let operate = operate?;
        Some(Self {
            certificate: base.join(operate.certificate.as_deref()?),
            key: base.join(operate.key.as_deref()?),
        })
    }
}

impl Secrets for OwnCertificate {
    fn secret(&self, name: &SecretName) -> Result<Option<Secret>, Failure> {
        let read = |path: &Path| {
            std::fs::read(path).map_err(|failed| {
                Failure::retryable(format!(
                    "Xmip's own certificate, [operate], could not be read from {}: {failed}",
                    path.display()
                ))
            })
        };
        let mut pem = read(&self.certificate)?;
        pem.push(b'\n');
        pem.extend(read(&self.key)?);
        Secret::new(name.clone(), SecretKind::Certificate, pem)
            .map(Some)
            .map_err(Failure::permanent)
    }
}

/// One identity handed to a technology, as it is recorded and shown: never
/// its secret, only the secret's name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shown {
    /// The mechanism it is presented by; empty for the Location's own
    /// secret, which its kind says how to present.
    pub mechanism: String,
    /// What the mechanism names; empty for the Location's own secret.
    pub value: String,
    /// The secret's name.
    pub secret: String,
}

impl fmt::Display for Shown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.mechanism.is_empty() {
            write!(f, "the secret '{}'", self.secret)
        } else {
            write!(
                f,
                "{} '{}' by the secret '{}'",
                self.mechanism, self.value, self.secret
            )
        }
    }
}

/// What a Location presents, as its node resolved it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Presentation {
    /// Whose, and the level it was found at.
    pub presents: Presents,
    /// Each identity handed to its technology, in the order it was handed.
    pub identities: Vec<Shown>,
    /// Why nothing is handed, completing a sentence after the holder: its
    /// technology presents none of it, or the node holds no certificate of
    /// its own; `None` where something is.
    pub unpresented: Option<String>,
}

impl Presentation {
    /// Whether anything is handed to its technology.
    #[must_use]
    pub const fn presented(&self) -> bool {
        self.unpresented.is_none()
    }

    /// Xmip's own, from the Xmip Sending Process, which `technology` does
    /// not present: what a Send Location of a technology presenting no
    /// identity resolves to where nothing names a holder.
    #[must_use]
    pub fn none_by(technology: &str) -> Self {
        Self {
            presents: Presents {
                holder: Holder::Xmip,
                level: SendLevel::Process,
                at: String::new(),
            },
            identities: Vec::new(),
            unpresented: Some(format!("which {technology} does not present")),
        }
    }

    /// The Location's own secret `secret`, presented as it is.
    fn own(location: &str, secret: &SecretName) -> Self {
        Self {
            presents: Presents {
                holder: Holder::Own(secret.to_string()),
                level: SendLevel::Location,
                at: location.to_string(),
            },
            identities: vec![Shown {
                mechanism: String::new(),
                value: String::new(),
                secret: secret.to_string(),
            }],
            unpresented: None,
        }
    }
}

impl fmt::Display for Presentation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (&self.unpresented, &self.presents.holder) {
            (Some(why), _) => write!(f, "nothing: {}, {why}", self.presents),
            (None, Holder::Own(_)) => write!(f, "{}", self.presents),
            (None, _) => {
                let shown: Vec<String> = self.identities.iter().map(ToString::to_string).collect();
                write!(f, "{}: {}", self.presents, shown.join(" and "))
            }
        }
    }
}

/// Where a node reads what its Locations present: the Administration
/// Database's secrets, and its own certificate where it names one.
pub struct Held {
    pub secrets: Arc<dyn Secrets>,
    pub own: Option<Arc<OwnCertificate>>,
}

impl fmt::Debug for Held {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Held")
            .field("own", &self.own)
            .finish_non_exhaustive()
    }
}

impl Held {
    /// The secrets `secrets` keeps, and Xmip's own certificate `own`.
    #[must_use]
    pub fn new(secrets: Arc<dyn Secrets>, own: Option<OwnCertificate>) -> Self {
        Self {
            secrets,
            own: own.map(Arc::new),
        }
    }
}

/// What the program links that a Location presents by: the presenters of
/// its mechanisms' modules, and the mechanisms its modules declare, by
/// which a Party's identity names one (ADR-0068, amendment 2026-12-04).
pub type Linking<'a> = (&'a Presenters, &'a [Mechanism]);

/// What the Location `location`, of the technology `technology` carrying
/// identities in `frames`, presents on `side` in `tree`, by what `linking`
/// links: the presentation recorded and shown — none for a Receive
/// Location naming no secret — and the identities handed to its
/// technology, none where nothing is. The Location's own secret goes out
/// in the forms its technology names as it is built
/// (`crate::linked::built_on`).
///
/// # Errors
/// In words naming the Location: its secret's name is no name, its Send
/// Ports or Groups do not agree on a Party, the Party it names holds no
/// `send` identity its technology presents, or a Party's identity names a
/// secret that is none.
pub fn resolved(
    location: &ConfiguredLocation,
    (tree, side): (&ExecutionTree, xcore::settings::Applies),
    (technology, frames): (&str, &[Frame]),
    (held, linking): (&Held, Linking<'_>),
) -> Result<(Option<Presentation>, Option<Presenting>), String> {
    let own = |location: &ConfiguredLocation| -> Result<Option<Presenting>, String> {
        let name = location.secret_name().transpose()?;
        Ok(name
            .map(|name| Presenting::own(Secured::new(name, Arc::clone(&held.secrets)), Vec::new())))
    };
    let sending_side = side == xcore::settings::Applies::Send;
    if !sending_side && location.party.is_none() {
        let presenting = own(location)?;
        let presentation = presenting.as_ref().map(|presenting| {
            Presentation::own(&location.name, presenting.first().secured().name())
        });
        return Ok((presentation, presenting));
    }
    let presents = if sending_side {
        configure::presenting::presents(
            location,
            &tree.designed_send_ports,
            &tree.send_port_groups,
        )?
    } else {
        configure::presenting::presents(location, &[], &[])?
    };
    let unpresented = |why: String| Presentation {
        presents: presents.clone(),
        identities: Vec::new(),
        unpresented: Some(why),
    };
    let presenting = match &presents.holder {
        Holder::Own(_) => own(location)?,
        Holder::Party(party) => {
            let identities = sending(
                &tree.parties,
                party,
                location,
                frames,
                linking,
                &held.secrets,
            )?;
            if identities.is_empty() && presents.level == SendLevel::Location {
                return Err(format!(
                    "the {} Location '{}' names the Party '{party}', which holds no send \
                     identity {technology} presents{}",
                    if sending_side { "Send" } else { "Receive" },
                    location.name,
                    carried(frames)
                ));
            }
            Presenting::party(party.clone(), identities)
        }
        Holder::Xmip => xmip(
            &tree.service.node_name,
            frames,
            linking.0,
            held.own.as_ref(),
        ),
    };
    let Some(presenting) = presenting else {
        let why = match &presents.holder {
            Holder::Xmip if frames.contains(&Frame::Certificate) => {
                "which this node does not hold: its [operate] names no certificate and key, or \
                 this build links no presenter of a TLS client certificate"
                    .to_string()
            }
            _ => format!("which {technology} does not present"),
        };
        return Ok((Some(unpresented(why)), None));
    };
    let identities = presenting.identities().iter().map(shown).collect();
    let presentation = Presentation {
        presents,
        identities,
        unpresented: None,
    };
    Ok((Some(presentation), Some(presenting)))
}

/// The `send` identities `party`, among `parties`, holds that a presenter
/// `linking` links presents in one of `frames`, in the order it declares
/// them, each with every such presenter and form, each reading its secret
/// from `secrets`.
fn sending(
    parties: &[PartyConfiguration],
    party: &str,
    location: &ConfiguredLocation,
    frames: &[Frame],
    (presenters, mechanisms): Linking<'_>,
    secrets: &Arc<dyn Secrets>,
) -> Result<Vec<Presented>, String> {
    let Some(declared) = parties.iter().find(|declared| declared.name == party) else {
        return Err(format!(
            "the Party '{party}' is not declared in [[parties]]"
        ));
    };
    let mut identities = Vec::new();
    let selected = configure::connection::outgoing(declared, location)?;
    for identity in declared.configured_for(Purpose::Send) {
        if selected.is_some_and(|one| one != identity) {
            continue;
        }
        let named = mechanisms
            .iter()
            .find(|declared| declared.name() == identity.mechanism);
        let Some(mechanism) = named else {
            continue;
        };
        let by = presenters.forms(mechanism, frames);
        if by.is_empty() {
            continue;
        }
        let Some(secret) = &identity.secret else {
            return Err(format!(
                "the Party '{party}''s send identity under {} names no secret",
                identity.mechanism
            ));
        };
        let name = SecretName::new(secret.clone())
            .map_err(|why| format!("the Party '{party}''s send identity: its secret {why}"))?;
        let secured = Secured::new(name, Arc::clone(secrets));
        identities.push(Presented::new(identity.value.clone(), secured, by));
    }
    Ok(identities)
}

/// Xmip's own certificate, the node `node`'s, where its technology carries
/// a TLS client certificate, the node holds `own`, and `presenters` links
/// a presenter of one.
fn xmip(
    node: &str,
    frames: &[Frame],
    presenters: &Presenters,
    own: Option<&Arc<OwnCertificate>>,
) -> Option<Presenting> {
    if !frames.contains(&Frame::Certificate) {
        return None;
    }
    let presenter = presenters.in_form(CERTIFICATE)?;
    let own = Arc::clone(own?) as Arc<dyn Secrets>;
    let name = SecretName::new(OWN).ok()?;
    Some(Presenting::xmip(
        node,
        Secured::new(name, own),
        (presenter, CERTIFICATE),
    ))
}

/// The form Xmip's own certificate goes out in: a TLS client certificate,
/// as its handshake carries it, by whichever module presents one.
const CERTIFICATE: Form = Form::new(Frame::Certificate, "");

/// Where `frames` carries an identity, completing a sentence: nowhere
/// where it is empty.
fn carried(frames: &[Frame]) -> String {
    if frames.is_empty() {
        return ": it presents none".to_string();
    }
    let named: Vec<String> = frames.iter().map(ToString::to_string).collect();
    format!(", in {}", named.join(" or "))
}

/// One identity handed, as it is shown.
fn shown(presented: &Presented) -> Shown {
    Shown {
        mechanism: presented
            .mechanism()
            .map_or_default(|mechanism| mechanism.name().to_string()),
        value: presented.value().unwrap_or_default().to_string(),
        secret: presented.secured().name().to_string(),
    }
}

#[cfg(test)]
mod tests;
