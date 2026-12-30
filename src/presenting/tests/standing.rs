//! What a test of what a Location presents stands on: secrets it sets, a
//! presenter for each mechanism, a node's tree and its Send Ports.

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock, Mutex};

use configure::DesignedSendPort;
use identity::authenticate::AuthenticateError;
use identity::authenticate::present::{
    Channel, Exchange, Identity, Once, Presenter, Presenters, Said,
};
use transport::{Form, Frame, Presenting};
use xcore::lock::Locked;
use xcore::{
    Assurance, Failure, IdentityClass, Layer, Mechanism, Secret, SecretKind, SecretName, Secrets,
};

use crate::execution_tree::{ExecutionTree, build_execution_tree};
use crate::presenting::{Held, Linking, OwnCertificate, Presentation, resolved};

/// The secrets a test sets, by name: the Administration Database's part.
#[derive(Default)]
pub(super) struct Kept(Mutex<BTreeMap<String, Secret>>);

impl Kept {
    /// A value drawn for the test, never one written down.
    pub(super) fn drawn() -> String {
        let now = xcore::Clock::unix_timestamp_nanos(&xcore::SystemClock);
        format!("drawn-{now}")
    }

    pub(super) fn set(&self, name: &str, kind: SecretKind, value: &str) {
        let name = SecretName::new(name).expect("a name");
        let secret = Secret::new(name, kind, value.as_bytes().to_vec()).expect("of its kind");
        self.0.locked().insert(secret.name().to_string(), secret);
    }
}

impl Secrets for Kept {
    fn secret(&self, name: &SecretName) -> Result<Option<Secret>, Failure> {
        Ok(self.0.locked().get(name.as_str()).cloned())
    }
}

/// Where an sftp Location carries an identity, a key before a login.
pub(super) const SFTP: &[Frame] = &[Frame::Ssh, Frame::Login];
/// Where a technology presenting a login and a client certificate does.
pub(super) const TLS: &[Frame] = &[Frame::Login, Frame::Certificate];

/// A presenter standing in for a mechanism's module, which the runtime
/// never links (ADR-0068): the mechanism `.0`, presenting in `.1`.
struct Standing(&'static str, &'static [Form]);

impl Presenter for Standing {
    fn mechanism(&self) -> Mechanism {
        Mechanism::declare(
            env!("CARGO_PKG_NAME"),
            self.0,
            IdentityClass::SharedSecret,
            Layer::Transport,
            Assurance::Authenticates,
        )
    }

    fn forms(&self) -> &'static [Form] {
        self.1
    }

    fn present(
        &self,
        identity: Identity<'_>,
        _form: Form,
        _channel: &Channel,
    ) -> Result<Box<dyn Exchange>, AuthenticateError> {
        Ok(Once::saying(Said::from(identity.value.to_string())))
    }
}

/// The presenters a build links here, and the mechanisms they declare.
static LINKED: LazyLock<(Presenters, Vec<Mechanism>)> = LazyLock::new(|| {
    const CERTIFICATE: &[Form] = &[Form::new(Frame::Certificate, "")];
    const LOGIN: &[Form] = &[Form::new(Frame::Login, "")];
    const SSH: &[Form] = &[Form::new(Frame::Ssh, "")];
    const BEARER: &[Form] = &[Form::new(Frame::Authorization, "Bearer")];
    let presenters = Presenters::new(vec![
        Arc::new(Standing("mutual-tls", CERTIFICATE)),
        Arc::new(Standing("password", LOGIN)),
        Arc::new(Standing("ssh-key", SSH)),
        Arc::new(Standing("bearer", BEARER)),
    ]);
    let mechanisms = presenters.mechanisms();
    (presenters, mechanisms)
});

/// What a Location presents by, here.
pub(super) fn linking() -> Linking<'static> {
    (&LINKED.0, &LINKED.1)
}

/// A node whose Send Locations are `locations`, its Party `party-x`
/// holding a certificate, a password and a key for send, in that order.
pub(super) fn tree(locations: &str) -> ExecutionTree {
    let text = format!(
        "[service]\nname = \"n\"\ncluster_name = \"c\"\nnode_name = \"node-1\"\n\n\
         [[parties]]\nid = \"{}\"\nname = \"party-x\"\nidentities = [\n\
         {{ mechanism = \"mutual-tls\", purpose = \"send\", value = \"CN=xmip\", \
         secret = \"party-x.tls\" }},\n\
         {{ mechanism = \"password\", purpose = \"send\", value = \"xmip-out\", \
         secret = \"party-x.login\" }},\n\
         {{ mechanism = \"ssh-key\", purpose = \"send\", value = \"xmip\", \
         secret = \"party-x.sftp\" }},\n\
         {{ mechanism = \"mutual-tls\", purpose = \"receive\", value = \"CN=party-x\" }},\n]\n\n\
         {locations}",
        configure::party::mint()
    );
    let document = configure::parse_toml(&text).expect("parses");
    let (tree, _) =
        build_execution_tree(document, &[], &configure::Declarations::new()).expect("a tree");
    tree
}

/// The Send Port `name` leaving by `by`, naming `party` where given.
pub(super) fn port(name: &str, by: &str, party: Option<&str>) -> DesignedSendPort {
    DesignedSendPort {
        name: name.to_string(),
        contact: None,
        send_locations: vec![by.to_string()],
        retry: None,
        failover: None,
        correlation: None,
        prepare: Vec::new(),
        transform: None,
        promote: None,
        demote: None,
        debatch: None,
        requires: Vec::new(),
        allow_large_message: false,
        party: party.map(ToString::to_string),
        encoding: None,
    }
}

/// Where the secrets are read, and Xmip's own certificate where `own`.
pub(super) fn held(kept: &Arc<Kept>, own: Option<OwnCertificate>) -> Held {
    Held::new(Arc::clone(kept) as Arc<dyn Secrets>, own)
}

/// What the Send Location `name` of `tree` presents, carrying identities
/// in `frames`.
pub(super) fn send(
    tree: &ExecutionTree,
    name: &str,
    frames: &[Frame],
    held: &Held,
) -> Result<(Option<Presentation>, Option<Presenting>), String> {
    let location = tree
        .send_locations_to_start
        .iter()
        .find(|location| location.name == name)
        .expect("started");
    resolved(
        location,
        (tree, xcore::settings::Applies::Send),
        ("sftp", frames),
        (held, linking()),
    )
}
