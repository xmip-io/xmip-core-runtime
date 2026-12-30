//! Exercise installed mode in a new process so the service's environment is isolated.

use std::process::Command;
use std::sync::Arc;

use configure::operate::OperateConfiguration;
use file::temporary::Folder;
use xmip_core_runtime::fixture::Authority;
use xmip_core_runtime::plane::local::running_as;
use xmip_core_runtime::plane::{Board, Grants, Outcome, Role};

use super::{certified, endpoint};

#[test]
fn installed_access() {
    let cluster = configure::fixture::test_cluster();
    let (name, other) = (cluster.name.as_str(), cluster.other());
    let own = cluster.node_scope(0);
    let elsewhere = own.replacen(name, &other, 1);
    let account = running_as().expect("local identity");
    let policy = OperateConfiguration {
        operators: vec![account.clone(), "CN=human".into(), "*".into()],
        monitoring: vec!["CN=monitor".into()],
        ..OperateConfiguration::default()
    };
    let protected = Folder::new("authority");
    let anchor = protected.join("anchor");
    let folder = Folder::new("directory-test");
    let Ok(scenario) = std::env::var("XMIP_TEST_DIRECTORY_CASE") else {
        for case in ["missing", "installed"] {
            let mut child = Command::new(std::env::current_exe().expect("test program"));
            child
                .args(["--exact", "directory::installed_access"])
                .env_remove("XMIP_DIRECTORY_CHECKPOINT")
                .env_remove("XMIP_DIRECTORY_ID")
                .env_remove("XMIP_DIRECTORY_SNAPSHOT")
                .env("XMIP_HOSTED_CLUSTER", name)
                .env_remove("XMIP_INSTALLATION_MODE")
                .env("XMIP_TEST_DIRECTORY_CASE", case);
            if case == "installed" {
                let path = folder.join("members.toml");
                let text = format!(
                    r#"
directory_id = "one"
issued = 0
expires = 9223372036854775807
[[bindings]]
group_id = "id1"
scope = "Cluster"
cluster = "{name}"
role = "Administrator"
[[members]]
account = '{account}'
groups = ["id1"]
"#
                );
                std::fs::write(&path, text).expect("snapshot");
                configure::directory::distribution::initialize(&path, &anchor, "one")
                    .expect("initialize");
                child
                    .env("XMIP_DIRECTORY_CHECKPOINT", &anchor)
                    .env("XMIP_DIRECTORY_ID", "one")
                    .env("XMIP_DIRECTORY_SNAPSHOT", path);
            }
            assert!(child.status().expect("separate process").success());
        }
        return;
    };
    let grants = Grants::for_node(name, &policy).expect("node");
    assert_eq!(Grants::hosted(&policy).expect("hosted"), grants);
    assert_eq!(
        Grants::require_account(name, Role::Administrator).is_ok(),
        scenario == "installed"
    );
    assert!(Grants::require_account(&other, Role::Developer).is_err());
    let expected = (scenario == "installed").then_some(Role::Administrator);
    assert_eq!(grants.account(&account), expected);
    assert_eq!(grants.account("*"), None);
    assert_eq!(
        Grants::for_node(&other, &policy)
            .expect("other")
            .account(&account),
        None
    );

    let board = Arc::new(Board::default());
    board.post("source = \"here\"\n".into());
    let authority = Authority::new();
    let (listener, _) = certified::node(&authority, &board, grants.clone());
    let monitor = certified::remote_as(&authority, &listener, "monitor");
    assert!(monitor.publication().is_ok());
    assert!(monitor.audit(0, &[]).is_err());
    assert!(monitor.secrets(0, "").is_err());
    let human = certified::remote_as(&authority, &listener, "human");
    assert!(human.publication().is_err());

    let (_local, _, called) = endpoint::node(&board, grants, &folder);
    let local = endpoint::surface(&called);
    assert_eq!(local.publication().is_ok(), expected.is_some());
    let secret = ("partner", "password", "example");
    let (outcome, _) = local.set_secret(0, &elsewhere, secret).expect("answer");
    assert_eq!(outcome, Outcome::Denied);
    let (outcome, _) = local.set_secret(0, &own, secret).expect("answer");
    assert_eq!(
        outcome,
        if expected.is_some() {
            Outcome::Refused
        } else {
            Outcome::Denied
        }
    );

    if expected.is_some() {
        let path = std::env::var_os("XMIP_DIRECTORY_SNAPSHOT").expect("path");
        let first = std::fs::read_to_string(&path).expect("policy");
        let (pem, key, roots) = authority.pem("remote");
        let chain = identity::authenticate::x509::Chain::from_pem(&pem).expect("certificate");
        let digest = codec::hex::encode(&codec::digest::sha256(chain.leaf()));
        let identity = tls::Identity::from_pem(pem.as_bytes(), key.as_bytes(), roots.as_bytes())
            .expect("client");
        let remote = xmip_core_runtime::plane::Remote::retrying(
            &listener.address(),
            &identity,
            vec![],
            Arc::new(xcore::SystemClock),
        )
        .expect("session");
        let granted = first.replace("issued = 0", "issued = 1")
            + &format!("\n[[members]]\ncertificate_sha256 = '{digest}'\ngroups = ['id1']\n");
        std::fs::write(&path, &granted).expect("grant");
        assert!(remote.publication().is_ok());
        let set = |target: &str| remote.set_secret(0, target, secret).expect("reply").0;
        assert_eq!(set(&elsewhere), Outcome::Denied);
        assert_eq!(set(&own), Outcome::Refused);
        let observer = granted
            .replace("issued = 1", "issued = 2")
            .replace("Administrator", "Observer");
        std::fs::write(&path, &observer).expect("downgrade");
        assert!(local.publication().is_ok());
        assert!(Grants::require_account(name, Role::Developer).is_err());
        let (result, _) = local.set_secret(0, &own, secret).expect("answer");
        assert_eq!(result, Outcome::Denied);
        assert_eq!(set(&own), Outcome::Denied);
        assert!(remote.publication().is_ok());
        let revoked = observer
            .replace("issued = 2", "issued = 3")
            .replace(name, &other);
        std::fs::write(&path, revoked).expect("revoke");
        assert!(local.publication().is_err());
        assert!(remote.publication().is_err());
        let expired = granted
            .replace("issued = 1", "issued = 4")
            .replace("9223372036854775807", "5");
        std::fs::write(&path, expired).expect("expired");
        assert_eq!(set(&own), Outcome::Denied);
        assert!(monitor.publication().is_ok());
        std::fs::write(&path, first).expect("attempt rollback");
        assert!(local.publication().is_err());
    }
}
