//! Installed listeners bind a proven peer to the directory snapshot. Monitoring
//! certificates are confined to publications. Isolated test listeners can
//! additionally match explicit names. Wildcards are never runtime grants.

use identity::authenticate::x509::Chain;
use identity::authenticate::x509::name::names;
use identity::authorize::plane::granted;

use crate::plane::role::Role;

/// Who holds which role on one node's operate listeners.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Grants {
    /// Each caller's name, and the role it is listed with.
    named: Vec<(String, Role)>,
    installed: Option<String>,
    monitoring: Vec<String>,
}

impl Grants {
    /// The callers each role's list names, least role first, as
    /// `configure::operate::OperateConfiguration::grants` hands them: a
    /// node's configuration, and a program hosting a listener through the
    /// C ABI (`xmip_operate_serve_v2`).
    #[must_use]
    pub fn listed(lists: [&[String]; 3]) -> Self {
        Self::with_admins([lists[0], lists[1], lists[2], &[]])
    }

    /// Explicit lists for isolated listeners. Installed nodes use the directory.
    #[must_use]
    pub fn with_admins(lists: [&[String]; 4]) -> Self {
        let roles = [
            Role::Observer,
            Role::Operator,
            Role::Developer,
            Role::Administrator,
        ];
        let named = roles
            .into_iter()
            .zip(lists)
            .flat_map(|(role, names)| {
                names
                    .iter()
                    .map(|name| name.trim())
                    // The development harness resolves its own alias before deployment.
                    .filter(|name| !name.is_empty() && *name != "*")
                    .map(move |name| (name.to_string(), role))
            })
            .collect();
        Self {
            named,
            ..Self::default()
        }
    }

    /// Authorize a local action using the OS identity of this process, including
    /// an SSH forced command running as the connecting individual.
    ///
    /// # Errors
    /// No current grant at the target. Never accept a role or name from stdin.
    pub fn require_account(cluster: &str, required: Role) -> Result<(), String> {
        let account = super::local::running_as()?;
        let grants = Self {
            installed: Some(cluster.to_owned()),
            ..Self::default()
        };
        if !cluster.trim().is_empty() && grants.account(&account) >= Some(required) {
            return Ok(());
        }
        let why = configure::directory::withheld().map_or_default(|why| format!(": {why}"));
        Err(format!("{} required on this cluster{why}", required.word()))
    }

    /// The shortcut is available only in explicitly isolated sessions.
    #[must_use]
    pub fn isolated() -> bool {
        matches!(&*configure::directory::INSTALLED, Ok(None))
            && matches!(
                std::env::var("XMIP_INSTALLATION_MODE").as_deref(),
                Ok("Test" | "Development")
            )
    }

    /// A hosted listener has no cluster argument in the v2 ABI. Bind the
    /// installed listener to the service setting, never its first publication.
    ///
    /// # Errors
    /// An installed host must declare its cluster and valid directory settings.
    pub fn hosted(operate: &configure::operate::OperateConfiguration) -> Result<Self, String> {
        let cluster = std::env::var("XMIP_HOSTED_CLUSTER").unwrap_or_default();
        let grants = Self::for_node(&cluster, operate)?;
        if grants.installed.is_some() && (cluster.trim().is_empty() || cluster == "*") {
            return Err("set XMIP_HOSTED_CLUSTER on the installed listener".into());
        }
        Ok(grants)
    }

    /// Resolve people only from the administrator's snapshot outside a design.
    ///
    /// # Errors
    /// Invalid service settings or malformed directory data.
    pub fn for_node(
        cluster: &str,
        operate: &configure::operate::OperateConfiguration,
    ) -> Result<Self, String> {
        use configure::directory::INSTALLED;
        let lists = operate.grants()?;
        INSTALLED.as_ref().map_err(Clone::clone)?;
        if Self::isolated() {
            return Ok(Self::listed(lists));
        }
        Ok(Self {
            installed: Some(cluster.to_string()),
            monitoring: operate.monitoring.clone(),
            ..Self::default()
        })
    }

    /// A named target belongs to this listener's own cluster. An omitted Secret
    /// target is resolved separately against the node serving the request.
    pub(crate) fn contains(&self, target: &str) -> bool {
        self.installed.as_ref().is_none_or(|cluster| {
            node::Scope::new(target).segments().next() == Some(cluster.as_str())
        })
    }

    /// Check time again on every call, including calls relayed over a long-lived session.
    fn membership(&self, identity: configure::directory::Identity<'_>) -> Option<Role> {
        let cluster = self.installed.as_deref()?;
        let snapshot = configure::directory::INSTALLED.as_ref().ok()?.as_ref()?;
        let level = snapshot.role(identity, cluster, crate::plane::handle::now())?;
        Role::from_wire(level)
    }

    /// A monitoring service can only gather publications, never Audit or Secret metadata.
    pub(crate) fn monitoring(&self, presented: &Presented) -> bool {
        let Some(leaf) = presented.certificate() else {
            return false;
        };
        let Ok(chain) = Chain::from_der(&[leaf]) else {
            return false;
        };
        self.installed.is_some()
            && self
                .monitoring
                .iter()
                .any(|name| name.starts_with("CN=") && names(chain.leaf(), name).unwrap_or(false))
    }

    /// The role the caller `names` answers to holds — the least of the
    /// entries naming it — or `None`, no role.
    fn held(&self, names: impl Fn(&str) -> bool) -> Option<Role> {
        let grants = self
            .named
            .iter()
            .map(|(name, role)| (name.as_str(), *role as u8));
        granted(grants, names).and_then(|standing| Role::from_wire(i32::from(standing)))
    }

    /// The role the caller `leaf` (DER) proves holds, by its subject or an
    /// alternative name it carries; `None` for a certificate no entry names.
    #[must_use]
    pub fn certificate(&self, leaf: &[u8]) -> Option<Role> {
        if self.installed.is_some() {
            let hash = codec::hex::encode(&codec::digest::sha256(leaf));
            return self.membership(configure::directory::Identity::Certificate(&hash));
        }
        let chain = Chain::from_der(&[leaf]).ok()?;
        self.held(|name| names(chain.leaf(), name).unwrap_or(false))
    }

    /// The role the account the operating system named on the local
    /// endpoint holds; `None` for an account no entry names.
    #[must_use]
    pub fn account(&self, account: &str) -> Option<Role> {
        if self.installed.is_some() {
            return self.membership(configure::directory::Identity::Account(account));
        }
        self.held(|name| {
            if cfg!(windows) {
                name.eq_ignore_ascii_case(account.trim())
            } else {
                name == account
            }
        })
    }

    /// The role the caller that presented `presented` holds: a certificate
    /// by [`Grants::certificate`], an account by [`Grants::account`]. The
    /// one rule the operate listener admits a caller by — its own, or one a
    /// relay vouched for — and the node an act is asked of judges that
    /// caller by again from what the act's row carries, so a door grants
    /// nothing this node's lists do not, and this node refuses nothing the
    /// same lists granted at the door (ADR-0009, amendment 2026-11-13).
    #[must_use]
    pub fn of(&self, presented: &Presented) -> Option<Role> {
        match presented {
            Presented::Certificate(leaf) => self.certificate(leaf),
            Presented::Account(account) => self.account(account),
        }
    }
}

/// What a proven caller presented, which the role it holds is read from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Presented {
    /// The leaf certificate (DER) its handshake proved, or a relay's
    /// browser proved to the node.
    Certificate(Vec<u8>),
    /// The account the operating system names on the local endpoint.
    Account(String),
}

impl Presented {
    /// The certificate it presented, where it presented one.
    #[must_use]
    pub fn certificate(&self) -> Option<&[u8]> {
        match self {
            Self::Certificate(leaf) => Some(leaf),
            Self::Account(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture::Authority;

    #[test]
    fn the_development_marker_grants_nothing_at_runtime() {
        let marker = [" * ".to_string()];
        let grants = Grants::listed([&marker, &marker, &marker]);
        assert_eq!(grants, Grants::default());
        assert_eq!(grants.account("*"), None);
    }

    fn leaf(authority: &Authority, name: &str) -> Vec<u8> {
        let (pem, _, _) = authority.pem(name);
        Chain::from_pem(&pem).expect("a chain").leaf().to_vec()
    }

    #[test]
    fn a_certificate_holds_the_role_its_own_name_is_listed_with_and_no_other() {
        let authority = Authority::new();
        let (observers, operators, developers) = (
            vec!["CN=watcher".to_string()],
            vec!["CN=alice".to_string(), r"HOST\jane".to_string()],
            vec![],
        );
        let grants = Grants::listed([&observers, &operators, &developers]);
        assert_eq!(
            grants.certificate(&leaf(&authority, "alice")),
            Some(Role::Operator)
        );
        assert_eq!(
            grants.certificate(&leaf(&authority, "watcher")),
            Some(Role::Observer)
        );
        // A second certificate from the same anchors is no one listed.
        assert_eq!(grants.certificate(&leaf(&authority, "mallory")), None);
        assert_eq!(grants.certificate(b"not a certificate"), None);
        assert_eq!(grants.account(r"HOST\jane"), Some(Role::Operator));
        assert_eq!(grants.account(r"HOST\john"), None);
        assert_eq!(
            Grants::default().account(r"HOST\jane"),
            None,
            "closed by default"
        );
    }

    #[test]
    fn what_a_caller_presented_holds_the_role_its_certificate_or_its_account_is_listed_with() {
        let authority = Authority::new();
        let (operators, developers) = (
            vec![r"HOST\jane".to_string()],
            vec!["localhost".to_string()],
        );
        let grants = Grants::listed([&[], &operators, &developers]);
        // Granted by the alternative name every fixture certificate carries.
        let issued = leaf(&authority, "alice");
        let alice = Presented::Certificate(issued.clone());
        assert_eq!(grants.of(&alice), Some(Role::Developer));
        assert_eq!(alice.certificate(), Some(issued.as_slice()));
        let jane = Presented::Account(r"HOST\jane".to_string());
        assert_eq!(grants.of(&jane), Some(Role::Operator));
        assert_eq!(jane.certificate(), None);
        assert_eq!(
            grants.of(&Presented::Account("localhost-not".to_string())),
            None
        );
    }

    #[test]
    fn an_alternative_name_names_a_certificate_and_the_least_entry_wins() {
        let authority = Authority::new();
        // Every fixture certificate carries localhost as a DNS name.
        let (observers, developers) = (vec!["localhost".to_string()], vec!["CN=alice".to_string()]);
        let grants = Grants::listed([&observers, &[], &developers]);
        assert_eq!(
            grants.certificate(&leaf(&authority, "alice")),
            Some(Role::Observer)
        );
        assert_eq!(
            grants.certificate(&leaf(&authority, "any")),
            Some(Role::Observer)
        );
    }
}
