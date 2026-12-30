//! The role a proven caller holds and the one check every operator's act
//! passes (ADR-0009, amendments 2026-10-03 and 2026-10-06), written once
//! here, beneath every surface: the node's operate listener asks it of
//! every act that reaches it over the network, and `Xmip.Surface`'s
//! `GatedOperator` asks it through `xmip_act_admitted_v1` for every act a
//! screen takes (ADR-0014, amendment 2026-10-12).
//!
//! A caller nothing proved acts on nothing; one proven acts where the role
//! it holds may (Operator and up). On the listener a caller is what the
//! authentication gate answered for the connection (`plane::caller`,
//! ADR-0009, amendment 2026-11-01), never a name read beside it; on a
//! screen, the caller a handle the runtime handed out holds
//! (`plane::held`), never a name its host passes.
//! Installed hosts and nodes resolve the proof against the provisioned
//! directory snapshot. Monitoring certificates gather publications only.
//!
//! **Every call is decided before it is read**: by its method, the identity
//! the connection proved and the role it holds ([`RULES`], [`admitted`]),
//! never by what the call says.

use context::AuthenticatedIdentity;
use identity::authorize::plane::{self, Rule};

use crate::plane::call;

/// A security role, least first: each includes what the one before it can
/// do. The numbers are what crosses the C boundary.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub enum Role {
    /// Watches. Monitoring only; changes nothing.
    #[default]
    Observer = 0,
    /// Also acts — pauses, resumes, removes, replays, retries,
    /// dismisses — and takes operational actions.
    Operator = 1,
    /// Also builds.
    Developer = 2,
    /// All rights in scope, including access and Secret management.
    Administrator = 3,
}

impl Role {
    /// The role a word names, without regard to case or spaces around it;
    /// Observer for any other word, so a misconfiguration never grants
    /// privilege.
    #[must_use]
    pub fn named(word: &str) -> Self {
        match word.trim().to_ascii_lowercase().as_str() {
            "operator" => Self::Operator,
            "administrator" => Self::Administrator,
            "developer" => Self::Developer,
            _ => Self::Observer,
        }
    }

    /// The role a number crossing the C boundary names, if it is one.
    #[must_use]
    pub const fn from_wire(number: i32) -> Option<Self> {
        match number {
            0 => Some(Self::Observer),
            1 => Some(Self::Operator),
            2 => Some(Self::Developer),
            3 => Some(Self::Administrator),
            _ => None,
        }
    }

    /// What the role is called.
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Observer => "Observer",
            Self::Operator => "Operator",
            Self::Developer => "Developer",
            Self::Administrator => "Administrator",
        }
    }

    /// What the role may do, in the words every host's badge uses.
    #[must_use]
    pub const fn describe(self) -> &'static str {
        match self {
            Self::Observer => "watches — monitoring only",
            Self::Operator => "also operates",
            Self::Developer => "also configures and builds",
            Self::Administrator => "all rights in scope",
        }
    }

    /// Whether the role may act on the running estate (Operator and up).
    #[must_use]
    pub fn may_operate(self) -> bool {
        self >= Self::Operator
    }
}

/// Every human grant includes reads. Operator adds operational actions,
/// Developer adds configuration changes and Administrator may replace Secrets.
pub const RULES: &[Rule] = &[
    Rule::new("read", call::PUBLICATION, Role::Observer as u8),
    Rule::new("read", call::WAIT, Role::Observer as u8),
    Rule::new("read", call::CLUSTER, Role::Observer as u8),
    Rule::new("read", call::CLUSTER_WAIT, Role::Observer as u8),
    Rule::new("read", call::SECRETS, Role::Observer as u8),
    Rule::new("read", call::AUDIT, Role::Observer as u8),
    Rule::new("read", call::DEBUGGER, Role::Observer as u8),
    Rule::new("read", call::PAUSED_JOURNEY, Role::Developer as u8),
    Rule::new("act", call::BREAKPOINT, Role::Operator as u8),
    Rule::new("act", call::ACT, Role::Operator as u8),
    Rule::new("act", call::SECRET, Role::Administrator as u8),
];

/// What a method of the listener does, as [`RULES`] names it.
fn action(method: &str) -> &'static str {
    match method {
        call::PUBLICATION
        | call::WAIT
        | call::CLUSTER
        | call::CLUSTER_WAIT
        | call::SECRETS
        | call::AUDIT
        | call::DEBUGGER
        | call::PAUSED_JOURNEY => "read",
        _ => "act",
    }
}

/// Whether `caller` — the identity the authentication gate answered for
/// the connection (`plane::caller`), `None` where it answered nothing —
/// holding `role`, the one granted that caller (`plane::grant`; `None`
/// where none is), may call `method` of the operate listener ([`RULES`]),
/// to `act` on `target` as its refusal says: the one check the listener
/// asks before it reads a call. Only a caller the gate called proven is
/// anyone; one it called anything weaker acts on nothing, and so does one
/// granted no role. `Ok` where it may, the refusal in words where it may
/// not.
///
/// # Errors
///
/// The refusal: nothing proved who asks, no role is granted it, or its
/// role may not call it.
pub fn admitted(
    caller: Option<&AuthenticatedIdentity>,
    role: Option<Role>,
    method: &str,
    asked: (&str, &str),
) -> Result<(), String> {
    let who = caller
        .filter(|caller| caller.verified.is_proven())
        .map(|caller| caller.value.as_str());
    let (act, target) = asked;
    let (Some(who), None) = (who, role) else {
        return admitted_as(who, role.unwrap_or_default(), method, asked);
    };
    let why = withheld();
    Err(format!(
        "REFUSED. {who} may not {act} {target}: no role on this node is granted {who}; \
         {why} (ADR-0009)"
    ))
}

/// Why no role is granted: what the installed directory says of itself, where
/// it withholds every one, or what to look at.
fn withheld() -> String {
    #[cfg(feature = "node")]
    if let Some(why) = configure::directory::withheld() {
        return why;
    }
    "check the directory membership and cluster scope".into()
}

/// [`admitted`] for a caller holding `role`.
fn admitted_as(
    who: Option<&str>,
    role: Role,
    method: &str,
    (act, target): (&str, &str),
) -> Result<(), String> {
    let admitted = plane::admit(who, role as u8, (action(method), method), RULES);
    match (who, admitted) {
        (_, Ok(())) => Ok(()),
        (None, Err(_)) => Err(format!(
            "REFUSED. Nothing proved who asks to {act} {target}; an act is taken from the \
             identity the connection proved — a client certificate, or on the node's local \
             endpoint the account the operating system names — never from what the caller \
             says, nor from where it connects (ADR-0009)"
        )),
        (Some(who), Err(_)) => Err(format!(
            "REFUSED. {who} may not {act} {target}: {who} is {}, which {} (ADR-0009)",
            role.word(),
            role.describe()
        )),
    }
}

/// Whether the caller `held` — a handle the runtime handed out for a caller
/// it proved (`plane::held`): what `xmip_caller_proven_v1` answered for a
/// web host's connection, or `xmip_caller_process_v1` for the account a
/// desktop runs as; 0, or one unknown, released, revoked or expired, for
/// no one — holding `role` may `act` on `target`: the check every surface
/// asks for an act a screen takes (`xmip_act_admitted_v1`), by
/// [`admitted`]'s rule. No name a host passes is read.
///
/// # Errors
///
/// As [`admitted`].
pub fn act_admitted(held: u64, role: Role, asked: (&str, &str)) -> Result<(), String> {
    let caller = crate::plane::held::proven(held);
    let method = match asked.0 {
        "list secrets" => call::SECRETS,
        "read audit" => call::AUDIT,
        "set" => call::SECRET,
        _ => call::ACT,
    };
    admitted(caller.as_ref(), Some(role), method, asked)
}

#[cfg(test)]
mod tests {
    use super::*;
    use context::Verified;
    use identity::authenticate::mechanism;
    use std::assert_matches;
    use xcore::Established;

    #[test]
    fn a_word_that_is_no_role_grants_nothing() {
        assert_eq!(Role::named(" Operator "), Role::Operator);
        assert_eq!(Role::named("admin"), Role::Observer);
    }

    fn caller(verified: Verified) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new(
            mechanism::mutual_tls(),
            "CN=a",
            Established::Passed,
            verified,
        )
    }

    #[test]
    fn only_an_operator_and_up_proven_is_admitted() {
        let a = caller(Verified::Proven);
        let a = Some(&a);
        let (observer, operator) = (Some(Role::Observer), Some(Role::Operator));
        assert_matches!(admitted(a, operator, call::ACT, ("pause", "x")), Ok(()));
        let watching = admitted(a, observer, call::ACT, ("pause", "x")).unwrap_err();
        assert!(watching.starts_with("REFUSED. CN=a may not pause x: CN=a is Observer"));
        let developer = Some(Role::Developer);
        let nobody = admitted(None, developer, call::ACT, ("pause", "x")).unwrap_err();
        assert!(nobody.starts_with("REFUSED. Nothing proved who asks to pause x"));
        // Every human grant includes metadata reads.
        let read = ("read", "the publication");
        assert_matches!(admitted(a, observer, call::PUBLICATION, read), Ok(()));
        // The cluster's a monitoring node gathered, to an Observer too: what
        // a monitoring node reading another is.
        for method in [call::CLUSTER, call::CLUSTER_WAIT] {
            assert_matches!(admitted(a, observer, method, read), Ok(()), "{method}");
        }
        let names = ("list", "the secrets");
        assert_matches!(admitted(a, observer, call::SECRETS, names), Ok(()));
        assert_matches!(admitted(a, operator, call::SECRETS, names), Ok(()));
        assert_matches!(admitted(a, observer, call::AUDIT, names), Ok(()));
        assert_matches!(admitted(a, operator, call::AUDIT, names), Ok(()));
        assert_matches!(admitted(a, developer, call::AUDIT, names), Ok(()));
        for role in [observer, operator, developer] {
            assert!(admitted(a, role, call::SECRET, names).is_err());
        }
        assert!(admitted(a, Some(Role::Administrator), call::SECRET, names).is_ok());
        assert_matches!(admitted(a, developer, "Nothing", names), Err(_));
    }

    #[test]
    fn a_paused_journeys_content_is_a_developers_and_a_breakpoint_an_operators() {
        let a = caller(Verified::Proven);
        let what = ("read", "x");
        for (method, lowest) in [
            (call::DEBUGGER, Role::Observer),
            (call::BREAKPOINT, Role::Operator),
            (call::PAUSED_JOURNEY, Role::Developer),
        ] {
            for role in [Role::Observer, Role::Operator, Role::Developer] {
                let admitted = admitted(Some(&a), Some(role), method, what);
                assert_eq!(admitted.is_ok(), role >= lowest, "{method} {role:?}");
            }
        }
    }

    #[test]
    fn a_proven_caller_granted_no_role_reads_nothing_and_acts_on_nothing() {
        let a = caller(Verified::Proven);
        let every = [
            call::PUBLICATION,
            call::WAIT,
            call::CLUSTER,
            call::CLUSTER_WAIT,
        ];
        for method in every.into_iter().chain([call::ACT, call::SECRET]) {
            let refused = admitted(Some(&a), None, method, ("read", "x")).unwrap_err();
            assert!(
                refused.starts_with("REFUSED. CN=a may not read x: no role on this node"),
                "{refused}"
            );
        }
        let nobody = admitted(None, None, call::ACT, ("pause", "x")).unwrap_err();
        assert!(nobody.starts_with("REFUSED. Nothing proved"), "{nobody}");
    }

    #[test]
    fn a_caller_the_gate_did_not_call_proven_is_no_one() {
        for verdict in [Verified::Vouched, Verified::Claimed, Verified::Refused] {
            let weaker = caller(verdict);
            let refused = admitted(
                Some(&weaker),
                Some(Role::Developer),
                call::PUBLICATION,
                ("read", "x"),
            );
            assert!(refused.unwrap_err().starts_with("REFUSED. Nothing proved"));
        }
    }

    #[test]
    fn a_screens_act_is_admitted_by_the_same_rule_and_a_handle_held_by_no_one_is_no_one() {
        use crate::plane::held;
        let a = held::hold(caller(Verified::Proven), None, None, None);
        assert_matches!(act_admitted(a, Role::Operator, ("pause", "x")), Ok(()));
        let observer = act_admitted(a, Role::Observer, ("pause", "x"));
        assert!(
            observer
                .unwrap_err()
                .starts_with("REFUSED. CN=a may not pause x")
        );
        assert!(held::release(a));
        for nobody in [a, 0, a ^ 1] {
            let refused = act_admitted(nobody, Role::Developer, ("pause", "x"));
            assert!(refused.unwrap_err().starts_with("REFUSED. Nothing proved"));
        }
    }
}
