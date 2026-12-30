//! The inward side of a secret a Party shares with Xmip: a user's password,
//! an API key. A Party's `receive` identity names the secret it is proven
//! by, as its `send` identity names the one Xmip presents
//! (`configure::party`; ADR-0019 clause 4), so one table keeps both.
//!
//! What a mechanism's proof is, and when it holds against a secret, is its
//! module's: the program links [`Shared`], the mechanism and that check.
//! Here is what the modules have no hand in — which secret a claim is held
//! to. It is read from Xmip Storage as the claim is verified, as a Location
//! reads the one it presents as it connects, so one changed or taken away
//! counts from the next Stream on.
//!
//! A claim no Party holds is held to another Party's secret and refused
//! whatever that says, so neither the answer nor its time tells a caller
//! which names there are.

use std::fmt;
use std::sync::{Arc, OnceLock};

use configure::PartyConfiguration;
use context::Verified;
use identity::authenticate::{AuthenticateError, Authenticator};
use identity::identify::Presented;
use xcore::{Mechanism, Purpose, SecretKind, SecretName, Secrets};

/// Whether what was presented is proven by the secret given.
pub type Proves = fn(&Presented, &str) -> Result<Verified, AuthenticateError>;

/// A mechanism whose proof is a secret a Party shares, and its module's
/// check of one.
#[derive(Clone, Debug)]
pub struct Shared {
    pub mechanism: Mechanism,
    pub proves: Proves,
}

/// The secrets of the Storage a node reached, set as it opens its
/// Locations: a node is checked before it reaches Storage.
pub type Reached = Arc<OnceLock<Arc<dyn Secrets>>>;

/// The authenticator of one [`Shared`] mechanism, over the Parties a node
/// was configured with.
pub struct PartySecret {
    shared: Shared,
    /// Each value a Party is received by, and its secret's name.
    kept: Vec<(String, Option<SecretName>)>,
    reached: Reached,
}

impl PartySecret {
    /// Holds what `shared`'s mechanism presents to the secrets `parties`
    /// name, read from `reached`.
    #[must_use]
    pub fn of(shared: &Shared, parties: &[PartyConfiguration], reached: &Reached) -> Self {
        let kept = parties
            .iter()
            .flat_map(|party| party.configured_for(Purpose::Receive))
            .filter(|identity| identity.mechanism == shared.mechanism.name())
            .map(|identity| {
                let named = identity.secret.clone().map(SecretName::new);
                (identity.value.clone(), named.and_then(Result::ok))
            })
            .collect();
        Self {
            shared: shared.clone(),
            kept,
            reached: Arc::clone(reached),
        }
    }
}

impl fmt::Debug for PartySecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartySecret")
            .field("mechanism", &self.shared.mechanism)
            .field("kept", &self.kept.len())
            .finish_non_exhaustive()
    }
}

impl Authenticator for PartySecret {
    fn mechanism(&self) -> Mechanism {
        self.shared.mechanism.clone()
    }

    fn verify(&self, presented: &Presented) -> Result<Verified, AuthenticateError> {
        let mechanism = self.shared.mechanism.name();
        let held = self
            .kept
            .iter()
            .find(|(value, _)| *value == presented.value);
        let Some((value, name)) = held.or_else(|| self.kept.first()) else {
            return Ok(Verified::Refused);
        };
        let kept = name
            .as_ref()
            .ok_or_else(|| {
                AuthenticateError::new(format!(
                    "the {mechanism} identity '{value}' names no secret it is proven by"
                ))
            })
            .and_then(|name| {
                let unread = |why: &dyn fmt::Display| {
                    AuthenticateError::new(format!("the secret '{name}' was not read: {why}"))
                };
                let secrets = self.reached.get();
                let secrets = secrets.ok_or_else(|| unread(&"Xmip Storage is not reached yet"))?;
                let kept = secrets.secret(name).map_err(|failed| unread(&failed))?;
                let kept = kept.ok_or_else(|| unread(&"none is set by that name"))?;
                let text = kept.as_kind(SecretKind::Password, mechanism);
                text.map_err(|failed| unread(&failed))
                    .and_then(|secret| (self.shared.proves)(presented, secret))
            });
        if held.is_none() {
            return Ok(Verified::Refused);
        }
        kept
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, PoisonError};

    use configure::PartyIdentity;
    use identity::authenticate::mechanism;
    use xcore::{Failure, Secret};

    use super::*;

    /// Secrets by name, one of which a test changes.
    #[derive(Default)]
    struct Table(Mutex<Vec<Secret>>);

    impl Table {
        fn set(&self, name: &str, value: &str) {
            let name = SecretName::new(name).expect("a name");
            let secret = Secret::new(name, SecretKind::Password, value.as_bytes().to_vec());
            let mut table = self.0.lock().expect("the table");
            table.retain(|held| held.name() != secret.as_ref().expect("a secret").name());
            table.push(secret.expect("a secret"));
        }
    }

    impl Secrets for Table {
        fn secret(&self, name: &SecretName) -> Result<Option<Secret>, Failure> {
            let table = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(table.iter().find(|held| held.name() == name).cloned())
        }
    }

    fn party(name: &str, secret: Option<&str>) -> PartyConfiguration {
        let identity = PartyIdentity::new("api-key", Purpose::Receive, name);
        let identity = match secret {
            Some(secret) => identity.presenting(secret),
            None => identity,
        };
        PartyConfiguration::new(name, vec![identity])
    }

    fn claim(value: &str, said: &str) -> Presented {
        Presented::passed(mechanism::api_key(), value).with_proof("said", said)
    }

    #[test]
    fn a_party_is_proven_by_the_secret_it_shares_as_it_is_set_now() {
        let shared = Shared {
            mechanism: mechanism::api_key(),
            // Proven where the proof is the secret, whatever name is claimed.
            proves: |presented, secret| {
                Ok(match presented.proof("said") {
                    Some(said) if said == secret => Verified::Proven,
                    _ => Verified::Refused,
                })
            },
        };
        let parties = [party("party-x", Some("x.key")), party("party-y", None)];
        let reached = Reached::default();
        let gate = PartySecret::of(&shared, &parties, &reached);
        let early = gate
            .verify(&claim("party-x", "one"))
            .expect_err("not reached");
        assert!(early.message.contains("not reached yet"), "{early}");

        let table = Arc::new(Table::default());
        let secrets = Arc::<Table>::clone(&table);
        assert!(reached.set(secrets).is_ok(), "reached once");
        let unset = gate.verify(&claim("party-x", "one")).expect_err("none set");
        assert!(unset.message.contains("none is set"), "{unset}");

        table.set("x.key", "one");
        let verdict = |value, said| gate.verify(&claim(value, said)).expect("concluded");
        assert_eq!(verdict("party-x", "one"), Verified::Proven);
        assert_eq!(verdict("party-x", "two"), Verified::Refused);
        // One no Party holds is refused, though it says another's secret.
        assert_eq!(verdict("party-z", "one"), Verified::Refused);

        table.set("x.key", "two");
        assert_eq!(verdict("party-x", "one"), Verified::Refused);
        assert_eq!(verdict("party-x", "two"), Verified::Proven);

        let unnamed = gate
            .verify(&claim("party-y", "one"))
            .expect_err("no secret");
        assert!(unnamed.message.contains("names no secret"), "{unnamed}");
    }
}
