//! The callers a relay vouched for, held by the node (ADR-0009, amendment
//! 2026-11-01: the node decides, not the host).
//!
//! A web host takes a browser's TLS and proves its caller in its own
//! process (`plane::held`); a hostile host in that process could act as
//! its own account. So the node keeps the authority: an account
//! `[operate] relay` names hands the node the browser's handshake
//! (`Vouch`), which proves the browser held its key in a handshake bound to
//! the node's own fresh nonce, to the relay's own listener
//! (`plane::possessed`); the node verifies the browser's chain against its
//! own `[operate] anchors` for client authentication and runs it through
//! its own gate (`plane::caller::certificate`), and only then issues a
//! handle of its own. On a call that names that handle (`call::CALLER_HEADER`) the act is
//! the browser caller's and admitted by the role the node's configuration
//! lists the browser's own certificate with (`plane::grant`), none where it
//! lists it not — never the relay's, nor any role for the whole node — and
//! only where the handle was issued to the very account the
//! call comes through, before any certificate of its path ends, and not yet
//! let go (`Unvouch`). A handle presented by any other account is no one.
//! Relaying grants no act of its own: the relay's own calls are judged by
//! its own role as any caller's.
//!
//! The limit: a compromised host can act only for a browser that made a
//! fresh handshake with it holding its key, and — since it keeps the handle
//! — for as long as it does not let it go, until the browser's certificate
//! ends or the node starts again; within that browser's role and visibly in
//! the node's audit (`through`). It can neither make up an identity nor
//! replay a certificate it once saw.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use context::AuthenticatedIdentity;
use identity::authenticate::x509::{Anchors, Chain, Revocation, Usage, verify};
use serde_json::{Value, json};
use xcore::Clock;
use xcore::lock::Locked;

use crate::plane::caller;
use crate::plane::fresh::Fresh;
use crate::plane::grant::{Grants, Presented};
use crate::plane::handle::{drawn, now};
use crate::plane::role::Role;

/// How many callers a node holds for its relays at once, at most.
pub const MOST: usize = 65_536;

/// How many browsers' verified chains a node keeps at once, at most.
pub const KNOWN: usize = 1024;

/// Who may relay for a caller, and what the caller's certificate must
/// reach — `[operate] relay` and `[operate] anchors` — with what one node
/// holds for its relays: the nonces it issued (`plane::fresh`) and the
/// callers it vouched for, its own and no other node's in the process.
pub struct Relaying {
    relay: Vec<String>,
    anchors: Anchors,
    /// The nonces issued the relays.
    pub fresh: Fresh,
    vouched: Mutex<HashMap<u64, Vouched>>,
    /// The browsers' chains already verified and run through the gate,
    /// until their leaves end or the revocation lists change: a browser
    /// opens several connections with one certificate, and each proves its
    /// possession again, not its chain.
    known: Mutex<KnownChains>,
    /// The lists the authority revokes by, the operate listener's own
    /// (`presented::revocation`); `None` where none is kept.
    revocation: Option<Arc<tls::Revocation>>,
}

/// The chains verified under one standing of the revocation lists.
#[derive(Default)]
struct KnownChains {
    generation: u64,
    chains: HashMap<Vec<Vec<u8>>, Known>,
}

impl fmt::Debug for Relaying {
    /// Who may relay, without the anchors, the nonces and the callers held.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Relaying")
            .field("relay", &self.relay)
            .finish_non_exhaustive()
    }
}

/// A browser's verified caller and until when its path is valid.
type Known = (AuthenticatedIdentity, i64);

impl Relaying {
    /// The accounts and subjects `relay` names, relaying callers whose
    /// certificates reach `anchors` (PEM), the nonces it issues them fresh
    /// on `clock`, the node's.
    ///
    /// # Errors
    ///
    /// Anchors that hold no certificate, in words.
    pub fn new(relay: Vec<String>, anchors: &str, clock: Arc<dyn Clock>) -> Result<Self, String> {
        let anchors = Anchors::from_pem(anchors).map_err(|failed| failed.to_string())?;
        if anchors.is_empty() {
            return Err("[operate] relay needs anchors that hold a certificate".to_string());
        }
        Ok(Self {
            relay,
            anchors,
            fresh: Fresh::timed_by(clock),
            vouched: Mutex::default(),
            known: Mutex::default(),
            revocation: None,
        })
    }

    /// Refusing whom `lists` revoke, as the operate listener refuses them:
    /// a caller already vouched for among them, from its next act on.
    #[must_use]
    pub fn revoking(mut self, lists: Option<Arc<tls::Revocation>>) -> Self {
        self.revocation = lists;
        self
    }

    /// How many times the revocation lists changed, and what reads them as
    /// they stand now where a chain is verified against them; no list where
    /// none is kept.
    fn standing(&self) -> Result<(impl FnOnce() -> Option<Revocation>, u64), String> {
        let standing = self.revocation.as_deref().map(tls::Revocation::standing);
        let standing = standing
            .transpose()
            .map_err(|failed| format!("REFUSED. {}", failed.message))?;
        let generation = standing.as_ref().map_or(0, |(_, generation)| *generation);
        let read = move || standing.map(|(lists, _)| Revocation::from_der(&lists));
        Ok((read, generation))
    }

    /// Whether `who` — the identity a connection proved — is one `relay`
    /// names, without regard to case.
    #[must_use]
    pub fn relays(&self, who: &str) -> bool {
        self.relay
            .iter()
            .any(|relay| relay.trim().eq_ignore_ascii_case(who))
    }

    fn held(&self) -> MutexGuard<'_, HashMap<u64, Vouched>> {
        self.vouched.locked()
    }

    /// A browser's `chain` verified for client authentication and run
    /// through the gate ([`verified`]), once while its path is valid and the
    /// revocation lists stand unchanged; at most [`KNOWN`] chains are kept,
    /// and past that all are let go and verified again.
    fn verified_once(&self, chain: &[Vec<u8>]) -> Result<Known, String> {
        let at = now();
        let (lists, generation) = self.standing()?;
        let mut known = self.known.locked();
        if known.generation != generation {
            known.chains.clear();
            known.generation = generation;
        }
        known.chains.retain(|_, (_, until)| *until > at);
        if let Some(kept) = known.chains.get(chain) {
            return Ok(kept.clone());
        }
        drop(known);
        let verified = verified_against(self, chain, Usage::ClientAuth, lists().as_ref())?;
        let mut known = self.known.locked();
        if known.chains.len() >= KNOWN {
            known.chains.clear();
        }
        // Kept only under the lists it was verified against.
        if known.generation == generation {
            known.chains.insert(chain.to_vec(), verified.clone());
        }
        drop(known);
        Ok(verified)
    }
}

/// One caller a relay vouched for, and the role its certificate is granted.
struct Vouched {
    identity: AuthenticatedIdentity,
    role: Option<Role>,
    /// The certificate it proved, which its role is read from.
    presented: Presented,
    /// The chain it is verified by again on each act, once under each
    /// standing of the revocation lists.
    chain: Vec<Vec<u8>>,
    until: i64,
    through: String,
}

/// The caller `chain` (DER, leaf first) proves — verified against the
/// anchors `relaying` holds for `usage` and the revocation lists as they
/// stand, and run through the node's own gate — and until when its
/// path is valid: the earliest end of its leaf, its intermediates and its anchor ([`identity::authenticate::x509::Path::not_after`]).
///
/// # Errors
///
/// The chain, its verification or the gate, in words.
pub fn verified(relaying: &Relaying, chain: &[Vec<u8>], usage: Usage) -> Result<Known, String> {
    let (lists, _) = relaying.standing()?;
    verified_against(relaying, chain, usage, lists().as_ref())
}

/// [`verified`], against `lists`, read by its caller.
fn verified_against(
    relaying: &Relaying,
    chain: &[Vec<u8>],
    usage: Usage,
    lists: Option<&Revocation>,
) -> Result<Known, String> {
    let der: Vec<&[u8]> = chain.iter().map(Vec::as_slice).collect();
    let leaf = der.first().copied().ok_or("REFUSED. The chain is empty")?;
    let read = Chain::from_der(&der).map_err(|failed| failed.to_string())?;
    let path = verify(&read, &relaying.anchors, usage, lists, now())
        .map_err(|failed| format!("REFUSED. The certificate: {failed}"))?;
    let identity = caller::certificate(leaf)?;
    if !identity.verified.is_proven() {
        return Err(format!("REFUSED. {} is not proven", identity.value));
    }
    let until = path.not_after().map_err(|failed| failed.to_string())?;
    Ok((identity, until))
}

/// The caller `chain` (DER, leaf first) proves ([`verified`]), whose
/// possession of its key a relay's handshake proved (`plane::possessed`),
/// vouched for `through` that relay with the role `grants` lists its leaf
/// with, and held until its certificate ends: the node's handle.
///
/// # Errors
///
/// The chain, its verification, the gate or a full registry, in words.
pub fn vouch(
    relaying: &Relaying,
    through: &str,
    chain: &[Vec<u8>],
    grants: &Grants,
) -> Result<u64, String> {
    let at = now();
    let (identity, until) = relaying.verified_once(chain)?;
    let presented = Presented::Certificate(chain.first().cloned().unwrap_or_default());
    let role = grants.of(&presented);
    let mut held = relaying.held();
    if held.len() >= MOST {
        held.retain(|_, caller| caller.until > at);
        if held.len() >= MOST {
            return Err(format!(
                "REFUSED. The node holds {MOST} relayed callers already"
            ));
        }
    }
    let handle = drawn(|taken| held.contains_key(&taken));
    held.insert(
        handle,
        Vouched {
            identity,
            role,
            presented,
            chain: chain.to_vec(),
            until,
            through: through.to_string(),
        },
    );
    drop(held);
    Ok(handle)
}

/// The caller the node's `handle` holds, the role granted it and the
/// certificate it proved, where it was vouched for `through` this very
/// account, its certificate has not ended and the authority has not revoked
/// it since; `None` — no one — otherwise.
#[must_use]
pub fn proven(
    relaying: &Relaying,
    handle: u64,
    through: &str,
) -> Option<(AuthenticatedIdentity, Option<Role>, Presented)> {
    let mut held = relaying.held();
    let caller = held.get(&handle)?;
    if caller.until <= now() {
        held.remove(&handle);
        return None;
    }
    if caller.through != through {
        return None;
    }
    let theirs = (
        caller.identity.clone(),
        caller.role,
        caller.presented.clone(),
    );
    if relaying.revocation.is_none() {
        return Some(theirs);
    }
    let chain = caller.chain.clone();
    drop(held);
    if relaying.verified_once(&chain).is_err() {
        relaying.held().remove(&handle);
        return None;
    }
    Some(theirs)
}

/// Let the node's `handle` go, where `through` is the account it was
/// vouched for: whether it was.
pub fn unvouch(relaying: &Relaying, handle: u64, through: &str) -> bool {
    let mut held = relaying.held();
    let theirs = held
        .get(&handle)
        .is_some_and(|caller| caller.through == through);
    if theirs {
        held.remove(&handle);
    }
    drop(held);
    theirs
}

/// The answer to a relay's `Nonces` — `{"count", "listener": <base64>}`,
/// the leaf certificate of the listener its browsers reach — once that
/// certificate is verified under the node's anchors, here and once rather
/// than at every browser's handshake (`plane::fresh`): `{"nonces": [hex...],
/// "within_ms"}`, or `{"refused": <why>}`.
#[must_use]
pub fn nonces(relaying: &Relaying, connection: &AuthenticatedIdentity, message: &Value) -> Value {
    let listener = message["listener"]
        .as_str()
        .and_then(|text| codec::base64::decode(text).ok())
        .filter(|leaf| !leaf.is_empty());
    let Some(listener) = listener else {
        return json!({ "refused": "REFUSED. Nonces name the listener they are for" });
    };
    if let Err(refused) = verified(relaying, std::slice::from_ref(&listener), Usage::Any) {
        return json!({ "refused": format!("{refused}: the relay's listener (ADR-0009)") });
    }
    let count = usize::try_from(message["count"].as_u64().unwrap_or(1)).unwrap_or(1);
    relaying.fresh.answered(connection, &listener, count)
}

/// The answer to a relay's `Vouch` — `{"transcript": <base64>, "nonces":
/// [hex...]}`, the browser's handshake and every nonce bound into it —
/// once the handshake proves the browser held its key
/// (`plane::possessed`), held with the role `grants` lists it with:
/// `{"caller": <handle>}`, or `{"refused": <why>}`.
#[must_use]
pub fn vouched_for(relaying: &Relaying, through: &str, message: &Value, grants: &Grants) -> Value {
    let transcript = message["transcript"]
        .as_str()
        .ok_or_else(|| "REFUSED. A Vouch hands the browser's handshake".to_string())
        .and_then(|text| {
            codec::base64::decode(text).map_err(|failed| format!("REFUSED. {failed}"))
        });
    // A nonce that is no hexadecimal is no nonce, and binds nothing.
    let nonces: Vec<Vec<u8>> = message["nonces"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|one| one.as_str().and_then(|hex| codec::hex::decode(hex).ok()))
        .collect();
    let proved = transcript.and_then(|transcript| {
        crate::plane::possessed::possessed(relaying, through, &transcript, &nonces)
    });
    match proved.and_then(|chain| vouch(relaying, through, &chain, grants)) {
        Ok(handle) => json!({ "caller": handle }),
        Err(refused) => json!({ "refused": refused }),
    }
}

/// The answer to a relay's `Unvouch`: `{"released": <whether>}`.
#[must_use]
pub fn unvouched(relaying: &Relaying, through: &str, message: &Value) -> Value {
    let handle = message["caller"].as_u64().unwrap_or(0);
    json!({ "released": unvouch(relaying, handle, through) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture::Authority;
    use crate::plane::fresh::WITHIN;
    use std::assert_matches;
    use std::time::Duration;
    use xcore::clock::Stepped;

    fn relaying(anchors: &str, clock: Arc<dyn Clock>) -> Relaying {
        Relaying::new(vec!["HOST\\gui".to_string()], anchors, clock).expect("anchors")
    }

    #[test]
    fn its_nonces_are_fresh_on_the_clock_it_was_handed() {
        let (_, _, anchors) = Authority::new().pem("alice");
        let clock = Arc::new(Stepped::default());
        let relaying = relaying(&anchors, Arc::clone(&clock) as Arc<dyn Clock>);
        let issued = relaying.fresh.issue("HOST\\gui", b"leaf", 2);
        let (first, second) = (vec![issued[0].to_vec()], vec![issued[1].to_vec()]);
        let short = WITHIN.checked_sub(Duration::from_nanos(1));
        clock.pass(short.expect("a span of seconds"));
        let spent = relaying.fresh.spend(&first, "HOST\\gui");
        assert_eq!(spent, Some(b"leaf".to_vec()), "fresh within its span");
        clock.pass(Duration::from_nanos(1));
        let stale = relaying.fresh.spend(&second, "HOST\\gui");
        assert_eq!(stale, None, "stale at its span on the node's Clock");
    }

    #[test]
    fn a_caller_is_vouched_for_by_its_certificate_and_known_through_its_relay_alone() {
        let authority = Authority::new();
        let (person, _, anchors) = authority.pem("alice");
        let leaf = Chain::from_pem(&person).expect("a chain").leaf().to_vec();
        let relaying = relaying(&anchors, Arc::new(Stepped::default()));
        assert!(relaying.relays("host\\GUI") && !relaying.relays("HOST\\other"));

        // The caller holds the role its own certificate is listed with; a
        // second certificate under the same anchors holds none.
        let (alice, nobody) = (vec!["CN=alice".to_string()], Vec::new());
        let grants = Grants::listed([&nobody, &alice, &nobody]);
        let handle = vouch(&relaying, "HOST\\gui", &[leaf], &grants).expect("vouched");
        let (caller, role, presented) = proven(&relaying, handle, "HOST\\gui").expect("the caller");
        assert_matches!(presented.certificate(), Some(_), "what it proved is kept");
        assert!(caller.value.contains("alice"), "{}", caller.value);
        assert_eq!(role, Some(Role::Operator));
        let (other, _, _) = authority.pem("bob");
        let other = Chain::from_pem(&other).expect("a chain").leaf().to_vec();
        let bob = vouch(&relaying, "HOST\\gui", &[other], &grants).expect("vouched");
        assert_eq!(
            proven(&relaying, bob, "HOST\\gui").map(|(_, role, _)| role),
            Some(None)
        );
        assert_matches!(
            proven(&relaying, handle, "HOST\\other"),
            None,
            "another account's is no one"
        );
        assert_matches!(
            proven(&relaying, handle ^ 1, "HOST\\gui"),
            None,
            "a forged handle is no one"
        );
        assert!(!unvouch(&relaying, handle, "HOST\\other"));
        assert!(unvouch(&relaying, handle, "HOST\\gui"));
        assert_matches!(proven(&relaying, handle, "HOST\\gui"), None, "let go");

        let stranger = Authority::new();
        let (theirs, _, _) = stranger.pem("mallory");
        let leaf = Chain::from_pem(&theirs).expect("a chain").leaf().to_vec();
        let refused =
            vouch(&relaying, "HOST\\gui", &[leaf], &grants).expect_err("not under the anchors");
        assert!(refused.starts_with("REFUSED. The certificate"), "{refused}");
        assert_matches!(
            Relaying::new(Vec::new(), "", Arc::new(Stepped::default())),
            Err(_)
        );
    }

    #[test]
    fn a_caller_the_authority_revokes_is_refused_and_one_vouched_for_is_let_go() {
        let authority = Authority::new();
        let leaf = |name: &str, serial: u64| {
            let (person, _, _) = authority.pem_numbered(name, serial);
            Chain::from_pem(&person).expect("a chain").leaf().to_vec()
        };
        let (alice, bob) = (leaf("alice", 7), leaf("bob", 8));
        let lists = tls::Revocation::from_lists(&authority.revoking(&[])).expect("a list");
        let lists = Arc::new(lists);
        let (_, _, anchors) = authority.pem("anchors");
        let relaying = relaying(&anchors, Arc::new(Stepped::default()));
        let relaying = relaying.revoking(Some(Arc::clone(&lists)));
        let nobody = Vec::new();
        let grants = Grants::listed([&nobody, &nobody, &nobody]);
        let vouching =
            |leaf: &Vec<u8>| vouch(&relaying, "HOST\\gui", std::slice::from_ref(leaf), &grants);
        let (hers, his) = (
            vouching(&alice).expect("alice"),
            vouching(&bob).expect("bob"),
        );
        assert_matches!(proven(&relaying, hers, "HOST\\gui"), Some(_));

        lists
            .replace(&authority.revoking(&[7]))
            .expect("alice revoked");
        assert_matches!(proven(&relaying, hers, "HOST\\gui"), None, "let go");
        assert_matches!(proven(&relaying, his, "HOST\\gui"), Some(_), "bob stands");
        let refused = vouching(&alice).expect_err("revoked");
        assert!(refused.contains("revoked"), "{refused}");
        vouching(&bob).expect("bob again");
    }

    #[test]
    fn a_caller_is_held_no_longer_than_any_certificate_of_its_path() {
        use identity::authenticate::x509::mint;
        const DAY: i64 = 86_400;
        let at = now();
        let root = mint::Authority::root("Vouch Root");
        let issuing = root.intermediate_ending("Vouch Issuing", at + DAY);
        let issued = issuing.issue("alice", at - DAY, at + 10 * DAY);
        let chain = Chain::from_pem(&issued.pem).expect("a chain");
        let der: Vec<Vec<u8>> = [chain.leaf()]
            .into_iter()
            .chain(chain.intermediates())
            .map(|certificate| certificate.to_vec())
            .collect();
        let relaying = relaying(&root.pem(), Arc::new(Stepped::default()));
        let (_, until) = verified(&relaying, &der, Usage::ClientAuth).expect("verified");
        assert_eq!(until, at + DAY, "the intermediate ends first");
    }
}
