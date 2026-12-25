use std::assert_matches;
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock, Mutex};

use authenticate::AuthenticateError;
use authenticate::present::{Channel, Exchange, Identity, Once, Presenter, Said};
use configure::{DesignedSendPort, SendPortGroup};
use xcore::lock::Locked;
use xcore::{Assurance, IdentityClass, Layer, Mechanism, SecretKind};

use super::*;
use crate::execution_tree::build_execution_tree;

/// The secrets a test sets, by name: the Administration Database's part.
#[derive(Default)]
struct Kept(Mutex<BTreeMap<String, Secret>>);

impl Kept {
    /// A value drawn for the test, never one written down.
    fn drawn() -> String {
        let now = xcore::Clock::unix_timestamp_nanos(&xcore::SystemClock);
        format!("drawn-{now}")
    }

    fn set(&self, name: &str, kind: SecretKind, value: &str) {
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
const SFTP: &[Frame] = &[Frame::Ssh, Frame::Login];
/// Where a technology presenting a login and a client certificate does.
const TLS: &[Frame] = &[Frame::Login, Frame::Certificate];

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
fn linking() -> Linking<'static> {
    (&LINKED.0, &LINKED.1)
}

/// A node whose Send Locations are `locations`, its Party `party-x`
/// holding a certificate, a password and a key for send, in that order.
fn tree(locations: &str) -> ExecutionTree {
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
fn port(name: &str, by: &str, party: Option<&str>) -> DesignedSendPort {
    DesignedSendPort {
        name: name.to_string(),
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
    }
}

/// Where the secrets are read, and Xmip's own certificate where `own`.
fn held(kept: &Arc<Kept>, own: Option<OwnCertificate>) -> Held {
    Held::new(Arc::clone(kept) as Arc<dyn Secrets>, own)
}

/// What the Send Location `name` of `tree` presents, carrying identities
/// in `frames`.
fn send(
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

#[test]
fn send_presents_shared_and_outgoing_secrets_but_never_incoming_ones() {
    let mut tree = tree(
        "[[send_locations]]\nname = \"Out\"\naddress = \"sftp://h/in\"\nparty = \"party-x\"\n",
    );
    let identities = &mut tree.parties[0].identities;
    identities[1].purpose = Purpose::Both;
    let incoming = configure::PartyIdentity::new("password", Purpose::Receive, "external")
        .presenting("incoming.only");
    identities.insert(0, incoming);
    let kept = Arc::new(Kept::default());
    let held = held(&kept, None);
    let (shown, handed) = send(&tree, "Out", SFTP, &held).expect("resolves");
    let shown = shown.expect("shown");
    let names: Vec<_> = shown
        .identities
        .iter()
        .map(|one| one.secret.as_str())
        .collect();
    assert_eq!(names, ["party-x.login", "party-x.sftp"]);
    kept.set("party-x.login", SecretKind::Password, &Kept::drawn());
    let handed = handed.expect("handed");
    let shared = handed.first().secured().secret().expect("shared login");
    assert_eq!(shared.name().as_str(), "party-x.login");
}

#[test]
fn a_party_named_on_the_location_hands_its_send_identities_its_technology_presents_in_order() {
    let tree = tree(
        "[[send_locations]]\nname = \"Out\"\naddress = \"sftp://h/in\"\nparty = \"party-x\"\n",
    );
    let kept = Arc::new(Kept::default());
    let held = held(&kept, None);

    let (shown, handed) = send(&tree, "Out", SFTP, &held).expect("resolves");
    let (shown, handed) = (shown.expect("shown"), handed.expect("handed"));
    assert_eq!(
        handed.whose(),
        &transport::Whose::Party("party-x".to_string())
    );
    let mechanisms: Vec<&str> = shown
        .identities
        .iter()
        .map(|one| one.mechanism.as_str())
        .collect();
    assert_eq!(
        mechanisms,
        ["password", "ssh-key"],
        "the Party's order, sftp's alone"
    );
    assert_eq!(shown.presents.level, SendLevel::Location);
    assert_eq!(
        shown.to_string(),
        "the Party 'party-x', named on the Send Location 'Out': password 'xmip-out' by the \
         secret 'party-x.login' and ssh-key 'xmip' by the secret 'party-x.sftp'"
    );

    let (_, both) = send(&tree, "Out", TLS, &held).expect("resolves");
    let both = both.expect("handed");
    assert_eq!(
        both.identities().len(),
        2,
        "a certificate and a login at once"
    );
    assert_matches!(both.certificate(), Some(_));
    assert_matches!(both.password(), Some(_));

    let refused = send(&tree, "Out", &[Frame::Authorization], &held).expect_err("none");
    assert!(
        refused.contains("names the Party 'party-x', which holds no send identity sftp presents"),
        "{refused}"
    );
}

#[test]
fn a_party_named_on_a_send_port_is_passed_over_where_the_technology_presents_none_of_it() {
    let mut tree = tree("[[send_locations]]\nname = \"Out\"\naddress = \"sftp://h/in\"\n");
    tree.designed_send_ports = vec![port("Billing", "Out", Some("party-x"))];
    let kept = Arc::new(Kept::default());
    let held = held(&kept, None);

    let (shown, handed) = send(&tree, "Out", SFTP, &held).expect("resolves");
    assert_eq!(shown.expect("shown").presents.level, SendLevel::Port);
    assert_matches!(handed, Some(_));

    let (shown, handed) = send(&tree, "Out", &[], &held).expect("passed over");
    let shown = shown.expect("shown");
    assert_matches!(handed, None);
    assert!(!shown.presented());
    assert_eq!(
        shown.to_string(),
        "nothing: the Party 'party-x', named on the Send Port 'Billing', which sftp does not \
         present"
    );

    tree.send_port_groups = vec![SendPortGroup {
        name: "Everyone".to_string(),
        send_ports: vec!["Billing".to_string()],
        correlation: None,
        party: Some("party-x".to_string()),
    }];
    tree.designed_send_ports = vec![port("Billing", "Out", None)];
    let (shown, _) = send(&tree, "Out", SFTP, &held).expect("resolves");
    assert_eq!(shown.expect("shown").presents.level, SendLevel::Group);
}

#[test]
fn xmips_own_certificate_is_presented_where_nothing_names_a_holder_and_read_as_it_connects() {
    let place = file::temporary::Folder::new("runtime-own-certificate");
    let tree = tree("[[send_locations]]\nname = \"Out\"\naddress = \"sftp://h/in\"\n");
    let kept = Arc::new(Kept::default());
    let operate = configure::OperateConfiguration {
        certificate: Some("node.pem".to_string()),
        key: Some("node.key".to_string()),
        ..configure::OperateConfiguration::default()
    };
    let own = OwnCertificate::configured(Some(&operate), &place);
    let with_own = held(&kept, own);

    let (shown, handed) = send(&tree, "Out", TLS, &with_own).expect("resolves");
    let (shown, handed) = (shown.expect("shown"), handed.expect("Xmip's own"));
    assert_eq!(handed.whose(), &transport::Whose::Xmip);
    assert_eq!(handed.first().value(), Some("node-1"));
    assert_eq!(
        shown.to_string(),
        "Xmip's own certificate, from the Xmip Sending Process: mutual-tls 'node-1' by the \
         secret 'operate.certificate'"
    );
    let unread = handed.first().secured().secret().expect_err("no file yet");
    assert!(unread.message.contains("node.pem"), "{unread}");

    let pem = "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n";
    let key = "-----BEGIN PRIVATE KEY-----\nAA==\n-----END PRIVATE KEY-----\n";
    std::fs::write(place.join("node.pem"), pem).expect("written");
    std::fs::write(place.join("node.key"), key).expect("written");
    let read = handed
        .first()
        .secured()
        .secret()
        .expect("read as it connects");
    assert_eq!(read.kind(), SecretKind::Certificate);

    let (shown, handed) = send(&tree, "Out", SFTP, &with_own).expect("resolves");
    assert_matches!(handed, None, "sftp presents no certificate");
    assert!(
        shown
            .expect("shown")
            .to_string()
            .contains("which sftp does not present")
    );

    let (shown, handed) = send(&tree, "Out", TLS, &held(&kept, None)).expect("resolves");
    assert_matches!(handed, None);
    assert!(
        shown
            .expect("shown")
            .to_string()
            .contains("its [operate] names no certificate"),
        "a node holding none says so"
    );
}

#[test]
fn a_locations_own_secret_comes_first_and_a_receive_presents_its_own_alone() {
    let tree = tree(
        "[[send_locations]]\nname = \"Out\"\naddress = \"sftp://h/in\"\nsecret = \"out.sftp\"\n\n\
         [[receive_locations]]\nname = \"In\"\naddress = \"sftp://h/out\"\nsecret = \"in.sftp\"\n",
    );
    let kept = Arc::new(Kept::default());
    let held = held(&kept, None);
    let drawn = Kept::drawn();
    kept.set("out.sftp", SecretKind::Password, &drawn);

    let (shown, handed) = send(&tree, "Out", SFTP, &held).expect("resolves");
    let (shown, handed) = (shown.expect("shown"), handed.expect("its own"));
    assert_eq!(handed.whose(), &transport::Whose::Location);
    assert_eq!(
        shown.to_string(),
        "its own secret 'out.sftp', named on the Send Location 'Out'"
    );
    assert!(
        !format!("{shown:?}{handed:?}").contains(&drawn),
        "never the secret"
    );

    let receive = &tree.receive_locations_to_start[0];
    let own = resolved(
        receive,
        (&tree, xcore::settings::Applies::Receive),
        ("sftp", SFTP),
        (&held, linking()),
    );
    let (shown, handed) = own.expect("its own");
    assert_eq!(shown.expect("shown").identities[0].secret, "in.sftp");
    assert_eq!(handed.expect("handed").whose(), &transport::Whose::Location);
}

#[test]
fn polling_uses_outgoing_or_both_and_never_accepted_credentials() {
    let mut tree = tree(
        "[[receive_locations]]\nname = \"In\"\naddress = \"sftp://h/out\"\nparty = \"party-x\"\n",
    );
    let identities = &mut tree.parties[0].identities;
    identities[1].purpose = Purpose::Both;
    identities.insert(
        0,
        configure::PartyIdentity::new("password", Purpose::Receive, "external")
            .presenting("incoming.only"),
    );
    let held = held(&Arc::new(Kept::default()), None);
    let read = |tree: &ExecutionTree| {
        resolved(
            &tree.receive_locations_to_start[0],
            (tree, xcore::settings::Applies::Receive),
            ("sftp", SFTP),
            (&held, linking()),
        )
    };
    let (shown, handed) = read(&tree).expect("outbound");
    let shown = shown.expect("shown");
    let names: Vec<_> = shown
        .identities
        .iter()
        .map(|one| one.secret.as_str())
        .collect();
    assert_eq!(names, ["party-x.login", "party-x.sftp"]);
    assert_eq!(
        handed.expect("handed").whose(),
        &transport::Whose::Party("party-x".into())
    );
    tree.parties[0].identities.truncate(1);
    assert!(read(&tree).is_err());
}

#[test]
fn the_connection_restricts_the_presenter_to_one_endpoint_and_identity() {
    let mut tree = tree(
        r#"
[[parties.connections]]
name = "Export"
direction = "outgoing"
transport = "sftp"
address = "sftp://host/out"
secret = "party-x.login"
[[parties.connections]]
name = "Archive"
direction = "outgoing"
transport = "sftp"
address = "sftp://archive/out"
secret = "party-x.sftp"
[[send_locations]]
name = "Out"
party = "party-x"
connection = "Export"
"#,
    );
    let held = held(&Arc::new(Kept::default()), None);
    let (shown, _) = send(&tree, "Out", SFTP, &held).expect("present");
    let shown = shown.expect("shown");
    assert_eq!(shown.identities.len(), 1);
    assert_eq!(shown.identities[0].secret, "party-x.login");
    tree.send_locations_to_start[0].address = "sftp://archive/out".into();
    assert!(send(&tree, "Out", SFTP, &held).is_err());
}
