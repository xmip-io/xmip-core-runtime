use super::*;

use proxy::{Kind, Settings};
use xcore::{Failure, Secret};

/// The node's secrets as a test keeps them: `held`, by its name.
struct Held(Vec<Secret>);

impl Secrets for Held {
    fn secret(&self, name: &SecretName) -> Result<Option<Secret>, Failure> {
        Ok(self.0.iter().find(|held| held.name() == name).cloned())
    }
}

/// The secret `proxy-login`, a value drawn for the test of `kind`.
fn held(kind: SecretKind) -> Arc<dyn Secrets> {
    let name = SecretName::new("proxy-login").expect("a name");
    let drawn = format!("drawn-{}", std::process::id());
    let value = match kind {
        SecretKind::Password => drawn,
        _ => format!("-----BEGIN PRIVATE KEY-----\n{drawn}\n-----END PRIVATE KEY-----\n"),
    };
    Arc::new(Held(vec![
        Secret::new(name, kind, value.into_bytes()).expect("a secret"),
    ]))
}

/// `[proxy]` naming the node's proxy, and its login where `login`.
fn configured(login: bool) -> ProxyConfiguration {
    ProxyConfiguration {
        reach: Some("http://node.example:3128".to_string()),
        user: login.then(|| "xmip".to_string()),
        secret: login.then(|| "proxy-login".to_string()),
        ..ProxyConfiguration::default()
    }
}

fn environment(name: &str) -> Option<String> {
    (name == "https_proxy").then(|| "http://environment.example:8080".to_string())
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "the platform's reading as the node asks it, which may fail elsewhere"
)]
fn platform() -> Result<Option<Settings>, NetError> {
    Ok(Some(Settings::through(
        Proxy::new(Kind::Socks5, "platform.example", 1080),
        proxy::Bypass::default(),
    )))
}

fn said_by(reaching: Option<Reaching>) -> Option<(Source, String)> {
    reaching.map(|reaching| {
        let proxy = reaching.settings().tunnel().map(ToString::to_string);
        (reaching.source(), proxy.unwrap_or_default())
    })
}

#[test]
fn the_first_source_naming_a_proxy_decides_the_nodes_reach() {
    let node = configured(false);
    let secrets = held(SecretKind::Password);
    let decided = reaching(Some(&node), environment, platform, Arc::clone(&secrets));
    assert_eq!(
        said_by(decided.expect("read")),
        Some((Source::Node, "http://node.example:3128".to_string()))
    );
    let decided = reaching(None, environment, platform, Arc::clone(&secrets));
    assert_eq!(
        said_by(decided.expect("read")),
        Some((
            Source::Environment,
            "http://environment.example:8080".to_string()
        ))
    );
    let decided = reaching(None, |_| None, platform, Arc::clone(&secrets));
    assert_eq!(
        said_by(decided.expect("read")),
        Some((
            Source::Platform,
            "socks5://platform.example:1080".to_string()
        ))
    );
    let direct = reaching(None, |_| None, || Ok(None), secrets).expect("read");
    assert!(
        direct.is_none(),
        "no source names a proxy: every crossing direct"
    );
}

#[test]
fn a_source_naming_no_proxy_it_can_reach_through_refuses_the_start() {
    let unread = reaching(
        None,
        |name: &str| (name == "http_proxy").then(|| "ftp://proxy:21".to_string()),
        platform,
        held(SecretKind::Password),
    );
    let problems = unread.expect_err("no proxy");
    assert!(problems[0].contains("http_proxy"), "{problems:?}");
}

#[test]
fn a_proxy_login_is_the_secret_it_names_read_as_each_tunnel_opens() {
    let node = configured(true);
    let proxy = Proxy::new(Kind::Http, "node.example", 3128);
    let stored = Stored {
        user: "xmip".to_string(),
        secret: SecretName::new("proxy-login").expect("a name"),
        secrets: held(SecretKind::Password),
    };
    let login = stored.login(&proxy).expect("read").expect("a login");
    assert_eq!(login.user(), "xmip");
    assert!(!format!("{login:?}").contains("drawn-"), "{login:?}");

    let unkept = Stored {
        secrets: Arc::new(Held(Vec::new())),
        ..stored
    };
    let missing = unkept.login(&proxy).expect_err("not kept");
    assert_eq!(
        missing.message,
        "the secret 'proxy-login' is not in Xmip's secrets"
    );
    let unlike = Stored {
        secrets: held(SecretKind::Key),
        ..unkept
    };
    let wrong = unlike.login(&proxy).expect_err("a key, not a password");
    assert!(!wrong.message.contains("drawn-"), "{wrong}");
    let reaching = reaching(
        Some(&node),
        |_| None,
        || Ok(None),
        held(SecretKind::Password),
    );
    assert!(format!("{reaching:?}").contains("logins: true"));
}
